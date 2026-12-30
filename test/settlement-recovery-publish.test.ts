import type { WatchdogSettledJob } from "@fungi.computer/watchdog";
import type { WatchdogRuntimeEffect } from "@fungi.computer/watchdog/effect";
import { makeRuntime } from "@fungi.computer/watchdog/effect";
import * as Effect from "effect/Effect";
import { DatabaseSync } from "node:sqlite";
import { fromNodeSqlite } from "@fungi.computer/watchdog/node-sqlite";
import { expect, it } from "vitest";

import type { SqliteOwner } from "../src/internal/contracts.js";
import type { ExtensionRuntime } from "../src/internal/extension-runtime.js";
import { openObservationKernel } from "../src/internal/observation-kernel.js";
import { reconcileRuntime } from "../src/internal/runtime-reconciliation.js";
import type {
  TurnObserver,
  TurnPhase,
} from "../src/internal/turn-observation.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";
import {
  advanceCursor,
  prepareExtensionStore,
} from "../src/internal/woodstock/extension-store.js";
import {
  prepareWorkSenders,
  recordWorkSender,
  readWorksSentBy,
} from "../src/internal/woodstock/work-senders.js";

// Work whose Session repair cannot run yet: this store has no Session tables,
// so every reconcile fails before Session controls are touched.
const unrepairable: WatchdogSettledJob = {
  jobId: "work-1",
  queue: "session-1",
  lane: "default",
  priority: 0,
  payload: { work: { sessionId: "session-1", commandFactId: "command-1" } },
  state: "settled",
  outcome: "failed",
  failureReason: "store:unavailable: private/path",
};

const unused = () => {
  throw new Error("No extension is rostered in this fixture");
};

// A host with no rostered extension: nothing consumes settled runs.
const noExtensions: ExtensionRuntime = {
  stage: unused,
  runParticipants: () => [],
  incompatibleMigrations: () => [],
  modulesForRun: () => Effect.succeed([]),
  filesForRun: () => Effect.succeed([]),
  promptSections: () => Effect.succeed([]),
  compactionHandoff: () => undefined,
  settledConsumers: () => [],
  deliverSettled: () => Effect.void,
  executeTimer: () => Effect.void,
  project: () => ({}),
  call: unused,
  list: () => [],
  resume: unused,
  close: Effect.void,
};

it("upgrades the real sender schema without changing rows and removes the maker-retention sort", async () => {
  const database = new DatabaseSync(":memory:");
  const owner = fromNodeSqlite(database);
  try {
    prepareWorkSenders(owner);
    owner.sql.exec("DROP INDEX idx_session_work_senders_agent_session");
    owner.sql.exec("DROP INDEX idx_session_work_senders_agent");
    owner.transactionSync(() => {
      for (let i = 0; i < 1_000; i++) {
        recordWorkSender(owner, "target-session", `maker-${String(i)}`, {
          agentId: "maker",
          sessionId: "sender-session",
          name: "Maker",
        });
        recordWorkSender(owner, "target-session", `other-${String(i)}`, {
          agentId: "other-maker",
          sessionId: "other-sender",
          name: "Other maker",
        });
        recordWorkSender(owner, "other-session", `elsewhere-${String(i)}`, {
          agentId: "maker",
          sessionId: "sender-session",
          name: "Maker",
        });
      }
    });
    const snapshot = () =>
      owner.sql
        .exec("SELECT rowid,* FROM session_work_senders ORDER BY rowid")
        .toArray();
    const before = snapshot();
    const query =
      "SELECT work_id FROM session_work_senders WHERE session_id=? AND agent_id=? ORDER BY rowid DESC LIMIT ?";
    expect(
      JSON.stringify(
        owner.sql
          .exec(`EXPLAIN QUERY PLAN ${query}`, "target-session", "maker", 16)
          .toArray(),
      ),
    ).toContain("TEMP B-TREE");
    prepareWorkSenders(owner);
    expect(snapshot()).toEqual(before);
    const after = JSON.stringify(
      owner.sql
        .exec(`EXPLAIN QUERY PLAN ${query}`, "target-session", "maker", 16)
        .toArray(),
    );
    expect(after).toContain("idx_session_work_senders_agent_session");
    expect(after).not.toContain("TEMP B-TREE");
    expect(readWorksSentBy(owner, "target-session", "maker", 16)).toEqual(
      Array.from({ length: 16 }, (_, i) => `maker-${String(999 - i)}`),
    );
    await Effect.runPromise(
      makeRuntime({
        owner,
        executor: {
          execute: () => Effect.succeed({ kind: "completed" as const }),
        },
        isAlive: () => Effect.succeed(false),
        wake: { recompute: () => Effect.void },
      }),
    );
    const correlated = JSON.stringify(
      owner.sql
        .exec(
          `EXPLAIN QUERY PLAN SELECT sequence FROM watchdog_jobs
      WHERE lane='default' AND state='settled' AND sequence<=?
      AND job_id NOT IN (SELECT work_id FROM session_work_senders
        WHERE session_id=watchdog_jobs.queue_name AND agent_id=? ORDER BY rowid DESC LIMIT ?)
      ORDER BY sequence LIMIT 500`,
          100,
          "maker",
          16,
        )
        .toArray(),
    );
    expect(correlated).toContain("idx_session_work_senders_agent_session");
    expect(correlated).not.toContain("TEMP B-TREE");
  } finally {
    database.close();
  }
});

it("keeps settlements until core, reports and every extension have durably consumed them", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    prepareExtensionStore(fixture.owner);
    // The cursor-only seam has no Session history; production prepares this
    // same empty refusal table before binding reconciliation.
    fixture.owner.sql.exec(
      "CREATE TABLE session_lineage_damage (session_id TEXT PRIMARY KEY)",
    );
    const runtime = await Effect.runPromise(
      makeRuntime({
        owner: fixture.owner,
        executor: {
          execute: () => Effect.succeed({ kind: "completed" as const }),
        },
        isAlive: () => Effect.succeed(false),
        wake: { recompute: () => Effect.void },
      }),
    );
    for (let i = 1; i <= 2; i++) {
      await Effect.runPromise(
        runtime.ingest({
          jobId: `cursor-retention-${String(i)}`,
          queue: `queue-${String(i)}`,
          lane: "default",
          priority: 0,
          payload: {},
          state: "queued",
        }),
      );
      await Effect.runPromise(runtime.tick());
    }
    let extensionCursor = 0;
    const extensions = {
      ...noExtensions,
      settledConsumers: () => [
        { id: "slow-extension", cursor: extensionCursor },
      ],
    };
    let readAfter = -1;
    const watchdog: Pick<WatchdogRuntimeEffect, "tick" | "readSettled"> = {
      // This test isolates retention from Session projection, which has its
      // own end-to-end coverage; the durable jobs and cursors are real SQLite.
      tick: () => Effect.succeed({ status: "no_ready" as const }),
      readSettled: (_limit, after) => {
        readAfter = after ?? 0;
        return Effect.succeed([]);
      },
    };
    const sweep = () =>
      Effect.runPromise(reconcileWith(fixture.owner, watchdog, extensions));
    advanceCursor(fixture.owner, "core", 1);
    extensionCursor = 1;
    await sweep();
    expect(readAfter).toBe(1);
    expect(
      await Effect.runPromise(runtime.read("cursor-retention-1")),
    ).toMatchObject({ status: "found" });
    advanceCursor(fixture.owner, "core-report", 1);
    advanceCursor(fixture.owner, "stopped-extension", 0);
    extensionCursor = 0;
    await sweep();
    expect(
      await Effect.runPromise(runtime.read("cursor-retention-1")),
    ).toMatchObject({ status: "found" });
    extensionCursor = 1;
    await sweep();
    expect(
      await Effect.runPromise(runtime.read("cursor-retention-1")),
    ).toMatchObject({ status: "found" });
    advanceCursor(fixture.owner, "stopped-extension", 1);
    await sweep();
    expect(await Effect.runPromise(runtime.read("cursor-retention-1"))).toEqual(
      { status: "missing" },
    );
    expect(
      await Effect.runPromise(runtime.read("cursor-retention-2")),
    ).toMatchObject({ status: "found" });
  } finally {
    fixture.close();
  }
});

function reconcileWith(
  store: SqliteOwner,
  watchdog: Pick<WatchdogRuntimeEffect, "tick" | "readSettled">,
  extensions = noExtensions,
  observeTurn?: TurnObserver,
) {
  return reconcileRuntime({
    // SAFETY: These failed jobs need only tick and readSettled from Watchdog.
    watchdog: watchdog as WatchdogRuntimeEffect,
    store,
    mailRoom: undefined,
    extensions,
    requestWake: Effect.void,
    observeTurn,
  });
}

async function publishedFor(
  run: (
    store: SqliteOwner,
    observeTurn: TurnObserver,
  ) => Effect.Effect<void, unknown>,
) {
  const fixture = createNativeSqliteOwnerFixture();
  prepareExtensionStore(fixture.owner);
  const kernel = openObservationKernel(fixture.owner);
  try {
    const watcher = await Effect.runPromise(kernel.register("session-1"));
    const phases: TurnPhase[] = [];
    const outcome = await Effect.runPromise(
      Effect.result(
        run(fixture.owner, (event) => {
          phases.push(event);
        }),
      ),
    );
    expect(outcome).toHaveProperty("failure.boundary", "runtime");
    expect(outcome).toHaveProperty(
      "failure.message",
      "Session lineage state is unavailable",
    );
    expect(outcome).toHaveProperty("failure.underlying", expect.any(Error));
    expect(phases).toEqual([
      {
        sessionId: "session-1",
        workId: "work-1",
        phase: "settle",
        outcome: "failed",
        reason: "retrying",
        attempt: 1,
        failure: "store_unavailable",
        failedPhase: "unknown",
      },
    ]);
    const signal = await Effect.runPromise(watcher.pollSignal);
    return { failed: outcome._tag === "Failure", signal };
  } finally {
    await Effect.runPromise(kernel.close);
    fixture.close();
  }
}

it("announces a fresh Watchdog settle even when its Session repair fails", async () => {
  const result = await publishedFor((store, observeTurn) =>
    reconcileWith(
      store,
      {
        tick: () => Effect.succeed({ status: "settled", job: unrepairable }),
        // Core settles the fresh record through Watchdog's settled page.
        readSettled: () => Effect.succeed([{ sequence: 1, job: unrepairable }]),
      },
      noExtensions,
      observeTurn,
    ),
  );
  expect(result).toEqual({ failed: true, signal: "durable" });
});

it("recovery announces a settle whose earlier reconcile never published", async () => {
  // The settle was committed by an earlier tick that stopped before its
  // publish; this reconcile only sees it through Watchdog's settled records.
  const result = await publishedFor((store, observeTurn) =>
    reconcileWith(
      store,
      {
        tick: () => Effect.succeed({ status: "no_ready" }),
        readSettled: () => Effect.succeed([{ sequence: 1, job: unrepairable }]),
      },
      noExtensions,
      observeTurn,
    ),
  );
  expect(result).toEqual({ failed: true, signal: "durable" });
});
