/**
 * A node killed after a message was answered and before its work settled must
 * leave the message answered once, without another model call.
 * `node test/celld-ending-restart.native.mjs` runs the pinned celld.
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
import {
  parseAccepted,
  parseSessionSnapshot,
} from "@fungi.computer/session-wire";
const { fetch, AbortSignal } = globalThis;

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");
const binary = execFileSync(
  "bash",
  [resolve(root, "tooling/celld-platform/runtime/pinned-celld.sh")],
  { cwd: root, encoding: "utf8", env: { ...process.env, CELLD: "" } },
).trim();
await mkdir(resolve(root, ".botanical"), { recursive: true });
const folder = await mkdtemp(resolve(root, ".botanical/ending-restart-"));
await writeFile(
  resolve(folder, "worker.ts"),
  `export { default, EndingAgent } from ${JSON.stringify(resolve(root, "packages/shiitake/test/fixtures/celld-ending-restart.worker.ts"))};\n`,
);
await writeFile(
  resolve(folder, "wrangler.json"),
  JSON.stringify({
    name: "ending-restart-proof",
    main: "worker.ts",
    compatibility_date: "2026-09-02",
    compatibility_flags: ["nodejs_compat"],
    durable_objects: {
      bindings: [{ name: "AGENTS", class_name: "EndingAgent" }],
    },
    migrations: [{ tag: "v1", new_sqlite_classes: ["EndingAgent"] }],
  }),
);
const reservation = createServer();
await new Promise((yes) => reservation.listen(0, "127.0.0.1", yes));
const { port } = reservation.address();
await new Promise((yes) => reservation.close(yes));
const origin = `http://127.0.0.1:${String(port)}`;
const environment = Object.fromEntries(
  ["PATH", "HOME", "USER", "TMPDIR", "LANG"]
    .filter((key) => process.env[key])
    .map((key) => [key, process.env[key]]),
);
let output = "";

/** Start the node on the same folder; `kill` ends it as a power cut would. */
function start() {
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
  for (const stream of [child.stdout, child.stderr])
    stream.on("data", (value) => {
      output += value;
    });
  const exited = new Promise((yes, no) => {
    child.once("exit", yes);
    child.once("error", no);
  });
  return async () => {
    if (child.exitCode === null && child.signalCode === null)
      signalProcessGroup(child.pid, "SIGKILL");
    await exited;
  };
}
const get = async (path) => {
  const response = await fetch(origin + path, {
    signal: AbortSignal.timeout(10_000),
  });
  assert.equal(response.status, 200, path);
  return response;
};
async function until(what, read, done) {
  const deadline = Date.now() + 90_000;
  let last;
  while (Date.now() < deadline) {
    last = await read().catch((error) => String(error));
    if (done(last)) return last;
    await delay(200);
  }
  throw new Error(`${what}: ${JSON.stringify(last)}`);
}
const proof = async () => (await get("/__proof")).json();
const ready = () =>
  until(
    "celld did not start",
    () => get("/health").then(() => true),
    (up) => up === true,
  );

let kill = start();
let passed = false;
try {
  await ready();
  const response = await fetch(`${origin}/sessions/proof/command`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      command: {
        type: "prompt",
        requestId: "ending",
        delivery: "followUp",
        text: "Answer at length",
      },
    }),
    signal: AbortSignal.timeout(10_000),
  });
  const body = await response.text();
  assert.equal(response.status, 200, body);
  const { commandId } = parseAccepted(body);
  const before = await until(
    "the summary never started",
    proof,
    ({ calls }) => calls?.includes("summary") === true,
  );
  assert.deepEqual(before.endings, ["completed"]);
  assert.deepEqual(before.jobs, [
    { state: "running", outcome: null, reason: null },
  ]);
  await kill();

  kill = start();
  await ready();
  const after = await until(
    "the work never settled",
    proof,
    ({ jobs }) => jobs?.every(({ state }) => state === "settled") === true,
  );
  assert.equal(after.jobs[0].reason, null);
  assert.deepEqual(after.calls, before.calls, "the restart asked for a model");
  assert.deepEqual(after.endings, ["completed"]);
  const snapshot = parseSessionSnapshot(
    await (await get("/sessions/proof")).text(),
  );
  assert.deepEqual(
    snapshot.terminals.map((ending) => [ending.commandId, ending.outcome]),
    [[commandId, "completed"]],
  );
  passed = true;
  log("PASS: celld keeps an answered message completed after a kill");
} finally {
  await kill();
  if (passed) await rm(folder, { recursive: true, force: true });
  else {
    await writeFile(resolve(folder, "output.log"), output);
    log(`celld failed; its output is in ${folder}`);
  }
}
