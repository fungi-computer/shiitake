import { signalProcessGroup } from "../../../tooling/proof-runner/process-group.mjs";
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import process from "node:process";
const { fetch, AbortSignal, setTimeout, clearTimeout } = globalThis;
import {
  parseAccepted,
  parseSessionSnapshot,
} from "@fungi.computer/session-wire";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");
await mkdir(resolve(root, ".botanical"), { recursive: true });
const work = await mkdtemp(resolve(root, ".botanical/shiitake-celld-lease-"));
const binary = execFileSync(
  "bash",
  [resolve(root, "tooling/celld-platform/runtime/pinned-celld.sh")],
  {
    cwd: root,
    encoding: "utf8",
    env: { ...process.env, CELLD: "" },
  },
).trim();
const pin = await readFile(
  resolve(root, "tooling/celld-platform/runtime/celld-pin.env"),
  "utf8",
);
const sha256 = createHash("sha256")
  .update(await readFile(binary))
  .digest("hex");
assert.ok(
  pin.includes(`CELLD_PIN_SHA256=${sha256}`),
  "rehearsal must use the pinned binary",
);
const reservation = createServer();
await new Promise((yes) => reservation.listen(0, "127.0.0.1", yes));
const port = reservation.address().port;
await new Promise((yes) => reservation.close(yes));
await writeFile(
  resolve(work, "worker.ts"),
  `export { default, LongTurnAgent } from ${JSON.stringify(resolve(root, "packages/shiitake/test/fixtures/celld-turn-lease.worker.ts"))};\n`,
);
await writeFile(
  resolve(work, "wrangler.json"),
  JSON.stringify({
    name: "shiitake-long-alarm-proof",
    main: "worker.ts",
    compatibility_date: "2026-09-02",
    compatibility_flags: ["nodejs_compat"],
    durable_objects: {
      bindings: [{ name: "AGENTS", class_name: "LongTurnAgent" }],
    },
    migrations: [{ tag: "v1", new_sqlite_classes: ["LongTurnAgent"] }],
  }),
);
const environment = Object.fromEntries(
  ["PATH", "HOME", "USER", "TMPDIR", "LANG"]
    .filter((key) => process.env[key])
    .map((key) => [key, process.env[key]]),
);
Object.assign(environment, {
  RUST_LOG: "warn",
  CELLD_ESBUILD: resolve(root, "node_modules/.bin/esbuild"),
  CELLD_READY_FLEET_GATE_MS: "0",
});
// No alarm budget override: qualify the shipping default, not a raised limit.
const child = spawn(
  binary,
  ["dev", work, "--port", String(port), "--no-watch", "--logs"],
  {
    cwd: work,
    env: environment,
    detached: true,
    stdio: ["ignore", "pipe", "pipe"],
  },
);
let log = "";
child.stdout.on("data", (value) => {
  log += value;
});
child.stderr.on("data", (value) => {
  log += value;
});
const exited = new Promise((yes, no) => {
  child.once("exit", yes);
  child.once("error", no);
});
const origin = `http://127.0.0.1:${port}`;
const receipt = {
  status: "running",
  binarySha256: sha256,
  alarmBudgetOverride: false,
  work,
  checks: [],
  samples: [],
};
const save = () =>
  writeFile(resolve(work, "receipt.json"), JSON.stringify(receipt, null, 2));
async function get(path) {
  const response = await fetch(origin + path, {
    signal: AbortSignal.timeout(10_000),
  });
  assert.equal(response.status, 200);
  return response;
}
try {
  const readyBy = Date.now() + 90_000;
  while (true) {
    assert.equal(child.exitCode, null, "celld exited during startup");
    try {
      await get("/health");
      break;
    } catch (error) {
      if (Date.now() >= readyBy) throw error;
      await delay(200);
    }
  }
  const commands = {};
  for (const name of ["short", "long"]) {
    const response = await fetch(`${origin}/${name}/sessions/proof/command`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        command: {
          type: "prompt",
          requestId: name,
          delivery: "followUp",
          text: name,
        },
      }),
      signal: AbortSignal.timeout(10_000),
    });
    assert.equal(response.status, 200);
    commands[name] = parseAccepted(await response.text());
  }
  const started = Date.now();
  const complete = new Set();
  while (complete.size !== 2) {
    assert.ok(Date.now() - started < 380_000, "long turn did not complete");
    for (const name of ["short", "long"]) {
      const sample = await (await get(`/${name}/__proof`)).json();
      const starts = sample.events.filter((event) => event.kind === "start");
      const finishes = sample.events.filter((event) => event.kind === "finish");
      if (starts.length === 0) continue;
      assert.equal(starts.length, 1, `${name}: inference must never run twice`);
      assert.equal(
        sample.events.filter((event) => event.kind === "abort").length,
        0,
        `${name}: live turn aborted`,
      );
      if (!finishes.length) {
        const lease = sample.leases.find((held) => held.slot === "agent");
        assert.ok(
          lease?.deadline > sample.now,
          `${name}: heartbeat must keep the lease live`,
        );
      } else {
        assert.equal(finishes.length, 1);
        assert.ok(
          finishes[0].at - starts[0].at >= (name === "long" ? 315_000 : 35_000),
        );
        complete.add(name);
      }
      if (name === "long") receipt.samples.push(sample);
    }
    await save();
    if (complete.size !== 2) await delay(5_000);
  }
  for (const name of ["short", "long"]) {
    const snapshot = parseSessionSnapshot(
      await (await get(`/${name}/sessions/proof`)).text(),
    );
    assert.ok(
      snapshot.terminals.some(
        (terminal) =>
          terminal.commandId === commands[name].commandId &&
          terminal.outcome === "completed",
      ),
    );
  }
  receipt.checks.push(
    "35s turn completes once beyond request background limit",
    "315s streaming inference completes once beyond the former alarm cycle",
    "lease remains renewed and no model signal is aborted",
  );
  receipt.status = "passed";
} catch (error) {
  receipt.status = "failed";
  receipt.failure = error instanceof Error ? error.message : "NonErrorThrown";
  process.exitCode = 1;
  throw error;
} finally {
  child.kill("SIGTERM");
  const kill = setTimeout(() => {
    signalProcessGroup(child.pid, "SIGKILL");
  }, 5_000);
  await exited;
  clearTimeout(kill);
  await save();
  await writeFile(resolve(work, "celld.log"), log);
  process.stdout.write(
    JSON.stringify({
      status: receipt.status,
      checks: receipt.checks,
      failure: receipt.failure,
      evidence: work,
    }) + "\n",
  );
}
