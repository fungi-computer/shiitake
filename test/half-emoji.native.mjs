/**
 * Half an emoji in a chat's first message, in a reply and in a cut failure
 * reason must be saved on both runtimes, and every run must still end.
 * `node test/half-emoji.native.mjs` runs workerd, then the pinned celld.
 */
import { signalProcessGroup } from "../../../tooling/proof-runner/process-group.mjs";
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { log } from "node:console";
import process from "node:process";
import { unstable_dev } from "wrangler";
import {
  parseAccepted,
  parseSessionSnapshot,
} from "@fungi.computer/session-wire";
const { fetch, AbortSignal, setTimeout, clearTimeout } = globalThis;

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");
const main = resolve(
  root,
  "packages/shiitake/test/fixtures/half-emoji.worker.ts",
);
const half = "\ud83c";
const replaced = "\ufffd";
await mkdir(resolve(root, ".botanical"), { recursive: true });

async function project() {
  const folder = await mkdtemp(resolve(root, ".botanical/half-emoji-"));
  await writeFile(
    resolve(folder, "worker.ts"),
    `export { default, HalfEmojiAgent } from ${JSON.stringify(main)};\n`,
  );
  const config = resolve(folder, "wrangler.json");
  await writeFile(
    config,
    JSON.stringify({
      name: "half-emoji-proof",
      main: "worker.ts",
      compatibility_date: "2026-09-02",
      compatibility_flags: ["nodejs_compat"],
      durable_objects: {
        bindings: [{ name: "AGENTS", class_name: "HalfEmojiAgent" }],
      },
      migrations: [{ tag: "v1", new_sqlite_classes: ["HalfEmojiAgent"] }],
    }),
  );
  return { folder, config };
}

async function workerd({ folder, config }) {
  const worker = await unstable_dev(resolve(folder, "worker.ts"), {
    config,
    local: true,
    ip: "127.0.0.1",
    port: 0,
    logLevel: "none",
    persist: false,
    experimental: {
      disableExperimentalWarning: true,
      disableDevRegistry: true,
    },
  });
  return {
    origin: `http://${worker.address}:${String(worker.port)}`,
    output: () => "",
    stop: () => worker.stop(),
  };
}

async function celld({ folder }) {
  const binary = execFileSync(
    "bash",
    [resolve(root, "tooling/celld-platform/runtime/pinned-celld.sh")],
    { cwd: root, encoding: "utf8", env: { ...process.env, CELLD: "" } },
  ).trim();
  const reservation = createServer();
  await new Promise((yes) => reservation.listen(0, "127.0.0.1", yes));
  const { port } = reservation.address();
  await new Promise((yes) => reservation.close(yes));
  const environment = Object.fromEntries(
    ["PATH", "HOME", "USER", "TMPDIR", "LANG"]
      .filter((key) => process.env[key])
      .map((key) => [key, process.env[key]]),
  );
  const child = spawn(
    binary,
    ["dev", folder, "--port", String(port), "--no-watch", "--logs"],
    {
      cwd: folder,
      env: {
        ...environment,
        RUST_LOG: "warn",
        CELLD_ESBUILD: resolve(root, "node_modules/.bin/esbuild"),
        CELLD_READY_FLEET_GATE_MS: "0",
      },
      detached: true,
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  let output = "";
  for (const stream of [child.stdout, child.stderr])
    stream.on("data", (value) => {
      output += value;
    });
  const exited = new Promise((yes, no) => {
    child.once("exit", yes);
    child.once("error", no);
  });
  return {
    origin: `http://127.0.0.1:${String(port)}`,
    output: () => output,
    stop: async () => {
      child.kill("SIGTERM");
      const kill = setTimeout(() => {
        signalProcessGroup(child.pid, "SIGKILL");
      }, 5_000);
      await exited;
      clearTimeout(kill);
    },
  };
}

async function until(what, read, done) {
  const deadline = Date.now() + 60_000;
  let last;
  while (Date.now() < deadline) {
    last = await read();
    if (done(last)) return last;
    await delay(200);
  }
  throw new Error(`${what}: ${JSON.stringify(last)}`);
}

async function prove(runtime, server) {
  const get = async (path) => {
    const response = await fetch(server.origin + path, {
      signal: AbortSignal.timeout(10_000),
    });
    assert.equal(response.status, 200, `${runtime}: ${path}`);
    return response;
  };
  await until(
    `${runtime} did not start`,
    () =>
      get("/health").then(
        () => true,
        () => false,
      ),
    Boolean,
  );
  for (const name of ["reply", "even", "odd"]) {
    // A cut failure reason is proven apart from a cut first message.
    const first = name === "reply" ? `first ${half}` : "first";
    const response = await fetch(
      `${server.origin}/${name}/sessions/proof/command`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          command: {
            type: "prompt",
            requestId: name,
            delivery: "followUp",
            text: first,
          },
        }),
        signal: AbortSignal.timeout(10_000),
      },
    );
    const body = await response.text();
    assert.equal(response.status, 200, `${runtime} ${name}: ${body}`);
    const { commandId } = parseAccepted(body);
    const stored = await until(
      `${runtime} ${name}: the run never ended`,
      async () => (await get(`/${name}/__proof`)).json(),
      ({ jobs }) => jobs.length === 1 && jobs[0].state === "settled",
    );
    assert.deepEqual(stored.titles, [{ title: first.replace(half, replaced) }]);
    const outcome = name === "reply" ? "completed" : "failed";
    assert.equal(stored.jobs[0].outcome, outcome);
    if (name === "even")
      assert.match(stored.jobs[0].failure_reason, /^🍄{100}$/u);
    if (name === "odd")
      assert.match(stored.jobs[0].failure_reason, /^x🍄{99}\ufffd$/u);
    const snapshot = parseSessionSnapshot(
      await (await get(`/${name}/sessions/proof`)).text(),
    );
    assert.ok(
      snapshot.terminals.some(
        (terminal) =>
          terminal.commandId === commandId && terminal.outcome === outcome,
      ),
    );
    log(`PASS: ${runtime} ${name}: ${String(stored.jobs[0].failure_reason)}`);
  }
}

const wanted = process.argv.slice(2);
for (const [runtime, start] of Object.entries({ workerd, celld })) {
  if (wanted.length > 0 && !wanted.includes(runtime)) continue;
  const files = await project();
  const server = await start(files);
  let passed = false;
  try {
    await prove(runtime, server);
    passed = true;
  } finally {
    await server.stop();
    if (passed) await rm(files.folder, { recursive: true, force: true });
    else {
      await writeFile(resolve(files.folder, "output.log"), server.output());
      log(`${runtime} failed; its output is in ${files.folder}`);
    }
  }
}
