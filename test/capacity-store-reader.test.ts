import { copyFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import * as Schema from "effect/Schema";
import { expect, it, vi } from "vitest";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { fauxModel } from "@fungi.computer/mule/testing";
import { makeCloudflareShiitake } from "../src/cloudflare.js";
import { Shiitake } from "../src/index.js";
import { readWoodstockStoreProtocol } from "../src/effect.js";
import { cloudflareStorageFixture } from "./fixtures/cloudflare-storage.fixture.js";
import {
  compatibilityRunDependencies,
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
} from "./fixtures/native-sqlite-owner.fixture.js";

const integer = Schema.decodeUnknownSync(Schema.Int);
const jobs = Schema.decodeUnknownSync(
  Schema.Array(
    Schema.Struct({
      job_id: Schema.String,
      queue_name: Schema.String,
      sequence: Schema.Int,
      payload_json: Schema.String,
      not_before: Schema.Number,
      recovery_count: Schema.Int,
      wait_for_wake: Schema.Literals([0, 1]),
      state: Schema.String,
    }),
  ),
);

it.each([
  "marker-10-model-wait.agent.sqlite",
  "marker-10-model-wait-saved.agent.sqlite",
  "marker-10-compaction-wait.agent.sqlite",
  "marker-10-compaction-wait-saved.agent.sqlite",
])(
  "reads real Part 2 bytes without failing or losing accepted work: %s",
  async (name) => {
    const directory = mkdtempSync(join(tmpdir(), "capacity-reader-"));
    const path = join(directory, "agent.sqlite");
    copyFileSync(
      join(
        dirname(fileURLToPath(import.meta.url)),
        "fixtures",
        "historical-stores",
        name,
      ),
      path,
    );
    const fixture = createNativeSqliteOwnerFixture(path);
    const owner = fixture.owner;
    const entries = () =>
      owner.sql
        .exec("SELECT * FROM session_entries ORDER BY sequence")
        .toArray();
    const pending = () =>
      jobs(
        owner.sql
          .exec(
            "SELECT * FROM watchdog_jobs WHERE lane='default' ORDER BY sequence",
          )
          .toArray(),
      );
    const before = entries();
    const accepted = pending();
    let acquisitions = 0;
    try {
      expect(readWoodstockStoreProtocol(owner)).toBe("v0");
      expect(accepted).toHaveLength(1);
      expect(accepted[0]?.wait_for_wake).toBe(1);
      const agent = await makeCloudflareShiitake(
        {
          storage: cloudflareStorageFixture(owner),
          waitUntil: () => undefined,
        },
        {
          ...compatibilityRunDependencies(),
          model: {
            acquire: () => {
              acquisitions++;
              return Promise.reject(
                new Error("A reader must preserve parked work"),
              );
            },
          },
        },
      );
      try {
        // Exercise the real fail-running startup and wake reader, not just JSON decoding.
        await agent.alarm();
        await agent.alarm();
        for (const work of accepted) {
          const session = agent.session(work.queue_name);
          expect(
            (await session.read()).terminals.filter(
              (terminal) => terminal.commandId === work.job_id,
            ),
          ).toEqual([]);
          expect(await session.readSettlement(work.job_id)).toBeUndefined();
        }
        expect(acquisitions).toBe(0);
        expect(entries()).toEqual(before);
        expect(pending()).toEqual(
          accepted.map((work) => ({ ...work, state: "queued" })),
        );
        expect(
          integer(
            owner.sql.exec("SELECT version FROM woodstock_schema").one()
              .version,
          ),
        ).toBe(10);
      } finally {
        await agent.close();
      }
    } finally {
      fixture.close();
      rmSync(directory, { recursive: true, force: true });
    }
  },
);

it("does not write marker 10, wait facts, or parked state for ordinary work", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const faux = fauxModel([fauxAssistantMessage("Done.")]);
  const agent = await Shiitake.make({
    ...compatibilityRunDependencies(),
    store: fixture.owner,
    runtime: runtime.runtime,
    model: {
      acquire: () =>
        Promise.resolve({
          model: faux.model,
          stream: faux.stream,
          retryable: () => false,
          release: () => Promise.resolve(),
        }),
    },
  });
  try {
    const session = agent.session("reader-writes-old-format");
    const accepted = await session.command({
      type: "prompt",
      requestId: "ordinary",
      delivery: "followUp",
      text: "Reply.",
    });
    for (
      let turn = 0;
      turn < 16 && runtime.snapshot().state === "pending";
      turn++
    )
      await runtime.runNext();
    expect(runtime.snapshot().state).toBe("idle");
    expect((await session.read()).terminals).toEqual([
      expect.objectContaining({
        commandId: accepted.commandId,
        outcome: "completed",
      }),
    ]);
    expect(
      integer(
        fixture.owner.sql.exec("SELECT version FROM woodstock_schema").one()
          .version,
      ),
    ).toBe(8);
    expect(
      integer(
        fixture.owner.sql
          .exec(
            "SELECT COUNT(*) AS count FROM session_entries WHERE type IN ('model_wait','compaction_wait')",
          )
          .one().count,
      ),
    ).toBe(0);
    expect(
      integer(
        fixture.owner.sql
          .exec(
            "SELECT COUNT(*) AS count FROM watchdog_jobs WHERE wait_for_wake=1",
          )
          .one().count,
      ),
    ).toBe(0);
  } finally {
    await agent.close();
    fixture.close();
  }
});

it("logs an unexpected replay read failure and charges ordinary recovery without a tick defect", async () => {
  const directory = mkdtempSync(join(tmpdir(), "capacity-reader-io-"));
  const path = join(directory, "agent.sqlite");
  copyFileSync(
    join(
      dirname(fileURLToPath(import.meta.url)),
      "fixtures",
      "historical-stores",
      "marker-10-model-wait-saved.agent.sqlite",
    ),
    path,
  );
  const fixture = createNativeSqliteOwnerFixture(path);
  const runtime = createCompatibilityRuntimeHost();
  const accepted = jobs(
    fixture.owner.sql
      .exec("SELECT * FROM watchdog_jobs WHERE lane='default'")
      .toArray(),
  );
  const work = accepted[0];
  if (work === undefined) throw new Error("Missing original accepted work");
  let failJournalRead = false;
  let failures = 0;
  let acquisitions = 0;
  const owner = {
    ...fixture.owner,
    sql: {
      ...fixture.owner.sql,
      exec: (...args: Parameters<typeof fixture.owner.sql.exec>) => {
        const [text, ...bindings] = args;
        // A native SQLite read can fail independently of the stored JSON.
        // Fault the work-journal read at the live disappeared-claim boundary.
        if (
          failJournalRead &&
          text.includes("FROM session_entries") &&
          text.includes("work_id = ?")
        ) {
          failJournalRead = false;
          failures++;
          throw new Error("reader journal I/O unavailable");
        }
        return fixture.owner.sql.exec(text, ...bindings);
      },
    },
  };
  const logs = vi.spyOn(console, "log").mockImplementation(() => undefined);
  const agent = await Shiitake.make({
    ...compatibilityRunDependencies(),
    store: owner,
    runtime: runtime.runtime,
    model: {
      acquire: () => {
        acquisitions++;
        return Promise.reject(
          new Error("Unreadable recovery must not acquire a supplier"),
        );
      },
    },
  });
  try {
    expect(work.state).toBe("running");
    failJournalRead = true;
    for (
      let turn = 0;
      turn < 16 && runtime.snapshot().state === "pending";
      turn++
    )
      await runtime.runNext();
    expect(failures).toBe(1);
    expect(runtime.snapshot().state).toBe("idle");
    expect(acquisitions).toBe(0);
    // False, rather than a blanket replay exemption: ordinary disappeared-claim
    // recovery spends one recovery, while preserving the original parked job.
    expect(
      jobs(
        fixture.owner.sql
          .exec("SELECT * FROM watchdog_jobs WHERE lane='default'")
          .toArray(),
      ),
    ).toEqual(
      accepted.map((job) => ({ ...job, state: "queued", recovery_count: 1 })),
    );
    expect((await agent.session(work.queue_name).read()).terminals).toEqual([]);
    expect(logs.mock.calls).toContainEqual([
      expect.any(String),
      "recorded_replay_unreadable",
      expect.objectContaining({
        kind: "error",
        name: "Error",
      }),
    ]);
  } finally {
    try {
      await agent.close();
    } finally {
      logs.mockRestore();
      fixture.close();
      rmSync(directory, { recursive: true, force: true });
    }
  }
});
