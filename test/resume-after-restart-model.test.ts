import { readFile } from "node:fs/promises";
import { DatabaseSync } from "node:sqlite";
import { expect, it } from "vitest";
import { heldCreditReason } from "@fungi.computer/session-wire";
import {
  killed,
  finished,
  withDatabase,
  expectOutcome,
} from "./fixtures/restart.fixture.js";

it("continues an accepted turn after the process is killed mid-model-call", () =>
  withDatabase(async (path) => {
    await killed(path, "crash-model", "model-started");
    const snapshot = await finished(path);
    expectOutcome(snapshot, "completed");
    expect(await readFile(path + ".settle", "utf8")).toContain(
      '"turnRecovery":"resumed_after_restart"',
    );
    expect(snapshot.messages.map(({ value }) => value.role)).toEqual([
      "user",
      "assistant",
    ]);
  }));

it("waits for the credit a stopped start's call holds, then goes on", () =>
  withDatabase(async (path) => {
    await killed(path, "crash-hold", "model-started");
    const snapshot = await finished(path, "finish-hold");
    expectOutcome(snapshot, "completed");
    expect(await readFile(path + ".waited", "utf8")).toBe("held-call\n");
    expect(
      snapshot.messages.flatMap(({ value }) =>
        value.role === "assistant" && value.stopReason === "error"
          ? [value.errorMessage]
          : [],
      ),
    ).toEqual([heldCreditReason]);
  }));

it("counts a start that died while the chat was loading", () =>
  withDatabase(async (path) => {
    for (let attempt = 0; attempt < 3; attempt += 1)
      await killed(path, "crash-load", "loading");
    const snapshot = await finished(path);
    expectOutcome(snapshot, "failed");
    expect(await readFile(path + ".settle", "utf8")).toContain(
      '"failure":"runtime_restarted"',
    );
    expect(snapshot.terminals[0]?.diagnostic).toContain("kept restarting");
  }));

it("does not count an orderly stop as a restart", () =>
  withDatabase(async (path) => {
    for (let stop = 0; stop < 3; stop += 1)
      await killed(path, "stop-model", "stopped");
    const snapshot = await finished(path);
    expectOutcome(snapshot, "completed");
    expect(await readFile(path + ".settle", "utf8")).toContain(
      '"turnRecovery":"resumed_after_restart"',
    );
  }));

it("says the same when restarts used up the model's own retries", () =>
  withDatabase(async (path) => {
    // Orderly stops are no restarts, but each one cuts off a model request.
    for (let stop = 0; stop < 4; stop += 1)
      await killed(path, "stop-model", "stopped");
    const snapshot = await finished(path);
    expect(snapshot.terminals.at(-1)).toMatchObject({
      outcome: "failed",
      diagnostic:
        "This run stopped because it kept restarting. Send your message again.",
    });
    expect(JSON.stringify(snapshot)).not.toContain("retry budget");
  }));

it("ends a run that restarted three times, in plain words", () =>
  withDatabase(async (path) => {
    for (let attempt = 0; attempt < 3; attempt += 1)
      await killed(path, "crash-model", "model-started");
    const snapshot = await finished(path);
    expect(snapshot.terminals).toHaveLength(1);
    expect(snapshot.terminals[0]).toMatchObject({
      outcome: "failed",
      diagnostic:
        "This run stopped because it kept restarting. Send your message again.",
    });
  }));

it("counts restarts over a whole run, however far apart they are", () =>
  withDatabase(async (path) => {
    for (let attempt = 0; attempt < 3; attempt += 1) {
      await killed(path, "crash-model", "model-started");
      passTwoMinutes(path);
    }
    const snapshot = await finished(path);
    expectOutcome(snapshot, "failed");
  }));

/** Age what the Watchdog remembers about when it last restarted a run. */
function passTwoMinutes(path: string): void {
  const database = new DatabaseSync(path);
  try {
    database.exec(
      "UPDATE watchdog_jobs SET recovery_window_started_at = recovery_window_started_at - 120000",
    );
  } finally {
    database.close();
  }
}

it("never resumes a cancelled turn after restart", () =>
  withDatabase(async (path) => {
    await killed(path, "crash-model", "model-started");
    for (const mode of ["cancel", "finish"])
      expectOutcome(await finished(path, mode), "cancelled");
  }));

it("reacquires host model permission on recovery", () =>
  withDatabase(async (path) => {
    await killed(path, "crash-model", "model-started");
    const snapshot = await finished(path, "paused");
    expectOutcome(snapshot, "failed");
    expect(snapshot.messages.map(({ value }) => value.role)).toEqual(["user"]);
  }));

it("retains a completed execution across a failed settlement and SIGKILL", () =>
  withDatabase(async (path) => {
    await killed(path, "crash-completion", "completion-held");
    const snapshot = await finished(path, "finish-completion");
    expectOutcome(snapshot, "completed");
    expect(await readFile(path + ".requests", "utf8")).toBe("request\n");
    expect(snapshot.messages.map(({ value }) => value.role)).toEqual([
      "user",
      "assistant",
    ]);
  }));
