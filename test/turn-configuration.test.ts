import { fauxModel } from "@fungi.computer/mule/testing";
import {
  fauxAssistantMessage,
  fauxToolCall,
} from "@earendil-works/pi-ai/providers/faux";
import { Knapsack, type FilesPort } from "@fungi.computer/knapsack";
import { rejectingSandbox } from "@fungi.computer/mycelium/testing";
import { expect, it, vi } from "vitest";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import {
  defineCollection,
  defineExtension,
  ExtensionActivationError,
  type RosteredExtensionV0,
} from "../src/extensions.js";
import { ExtensionId } from "@fungi.computer/session-wire/extension-contract";
import { Shiitake, type TurnPhase, type DocumentSpecV0 } from "../src/index.js";
import {
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
  compatibilityRunDependencies,
} from "./fixtures/native-sqlite-owner.fixture.js";

it("diffs lifecycle members and refuses failed additions and same-ID replacements atomically", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const started: string[] = [];
  const closed: string[] = [];
  const fired: string[] = [];
  const member = (id: string, version = "1.0.0", fail = false) =>
    defineExtension({ id: ExtensionId.make(id), version }).define({
      hooks: {
        start: () =>
          Effect.gen(function* () {
            yield* Effect.acquireRelease(
              Effect.sync(() => {
                started.push(id);
              }),
              () =>
                Effect.sync(() => {
                  closed.push(id);
                }),
            );
            if (fail)
              yield* Effect.fail(
                new ExtensionActivationError({
                  message: "probe startup failed",
                }),
              );
          }),
        onTimer: () => {
          fired.push(id);
        },
      },
      commands: {
        specs: {
          arm: {
            scope: "session",
            input: Schema.Struct({}),
            output: Schema.Null,
          },
          ping: {
            scope: "session",
            input: Schema.Struct({}),
            output: Schema.String,
          },
        },
        handlers: (context) => ({
          arm: () =>
            context.timers
              .set("probe", Date.now() + 60_000)
              .pipe(Effect.as(null)),
          ping: () => Effect.succeed(id),
        }),
      },
    });
  const unchanged = member("unchanged");
  const removed = member("removed");
  const roster = (entries: readonly RosteredExtensionV0[]) => ({
    extensions: {
      roster: entries,
      grants: entries.map((entry) => ({
        id: entry.manifest.id,
        capabilities: entry.manifest.requests,
      })),
    },
  });
  const agent = await Shiitake.make({
    ...compatibilityRunDependencies(),
    store: fixture.owner,
    runtime: runtime.runtime,
    ...roster([unchanged, removed]),
  });
  try {
    const session = agent.session("lifecycle");
    await session.extension("removed").call("arm", {});
    const handoff = (id: string) =>
      defineExtension({
        id: ExtensionId.make(id),
        version: "1.0.0",
      }).define({
        compaction: () => ({
          consume: (): Effect.Effect<{ type: "discarded_by_policy" }> =>
            Effect.succeed({ type: "discarded_by_policy" }),
        }),
      });
    await expect(
      agent.prepareConfiguration(
        roster([unchanged, handoff("handoff-a"), handoff("handoff-b")]),
      ),
    ).rejects.toThrow("Compaction handoff slot is already owned");
    expect([...started].sort()).toEqual(["removed", "unchanged"]);
    await expect(
      agent.prepareConfiguration(
        roster([member("unchanged", "2.0.0"), removed]),
      ),
    ).rejects.toMatchObject({
      message:
        "Extensions unchanged: this change needs a restart: run fungi stop, then reopen fungi",
    });
    await expect(
      agent.prepareConfiguration(
        roster([unchanged, member("failed", "1.0.0", true)]),
      ),
    ).rejects.toThrow(/probe startup failed/u);
    expect(await session.extension("removed").call("ping", {})).toBe("removed");
    expect(closed).toEqual(["failed"]);
    const prepared = await agent.prepareConfiguration(
      roster([unchanged, member("added")]),
    );
    prepared.commit();
    expect(await session.extension("removed").call("ping", {})).toBe("removed");
    await session.send("Apply the next turn.", { requestId: "next" });
    await runtime.runNext();
    await expect(
      session.extension("removed").call("ping", {}),
    ).rejects.toThrow();
    expect(await session.extension("added").call("ping", {})).toBe("added");
    expect(started.filter((id) => id === "unchanged")).toHaveLength(1);
    expect(closed).toEqual(["failed", "removed"]);
    expect(fired).toEqual([]);
    const clock = vi.spyOn(Date, "now").mockReturnValue(Date.now() + 120_000);
    try {
      const readded = await agent.prepareConfiguration(
        roster([unchanged, removed]),
      );
      readded.commit();
      await session.send("A later turn.", { requestId: "later" });
      await runtime.runNext();
      // Removing the holder releases its stored timer too: reenabling it
      // must not resurrect a timer that belonged to the disposed instance.
      expect(fired).toEqual([]);
      expect(started.filter((id) => id === "unchanged")).toHaveLength(1);
    } finally {
      clock.mockRestore();
    }
    // A second configuration before any turn replaces the waiting one.
    (
      await agent.prepareConfiguration(
        roster([unchanged, member("superseded")]),
      )
    ).commit();
    (
      await agent.prepareConfiguration(roster([unchanged, member("latest")]))
    ).commit();
    await session.send("The newest one.", { requestId: "newest" });
    await runtime.runNext();
    expect(closed).toContain("superseded");
    expect(await session.extension("latest").call("ping", {})).toBe("latest");
    await expect(
      session.extension("superseded").call("ping", {}),
    ).rejects.toThrow();

    // A replacement that fails, or that is discarded, loses nothing.
    const accepted = [unchanged, member("latest"), member("accepted")];
    (await agent.prepareConfiguration(roster(accepted))).commit();
    await expect(
      agent.prepareConfiguration(
        roster([unchanged, member("broken", "1.0.0", true)]),
      ),
    ).rejects.toThrow(/probe startup failed/u);
    await (
      await agent.prepareConfiguration(roster([unchanged, member("abandoned")]))
    ).discard();
    expect(closed).toContain("abandoned");
    await session.send("The accepted one.", { requestId: "accepted" });
    await runtime.runNext();
    expect(await session.extension("accepted").call("ping", {})).toBe(
      "accepted",
    );
    expect(started.filter((id) => id === "accepted")).toHaveLength(1);
  } finally {
    await agent.close();
    fixture.close();
  }
});

it("rolls back core preparation when a document declaration fails after migration", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const id = ExtensionId.make("core-preparation");
  const row = Schema.Struct({ key: Schema.String, value: Schema.Number });
  const collections = {
    values: defineCollection(row, { key: (value) => value.key }),
  };
  const document = (value: number): DocumentSpecV0<number> => ({
    schema: Schema.Number,
    initial: value,
    fork: "current",
    maxBytes: 64,
  });
  const old = defineExtension({ id, version: "1.0.0" })
    .state({ version: 1, collections, migrations: {} })
    .documents({ first: document(1), second: document(1) })
    .define({
      hooks: { onSettled: () => Effect.void },
      commands: {
        specs: {
          seed: {
            scope: "agent",
            input: Schema.Struct({}),
            output: Schema.Null,
          },
        },
        handlers: (context) => ({
          seed: () =>
            context.state.values
              .put({ key: "saved", value: 1 })
              .pipe(Effect.as(null)),
        }),
      },
    });
  const candidate = defineExtension({ id, version: "2.0.0" })
    .state({
      version: 2,
      collections,
      migrations: {
        1: (stored) => [
          {
            ...stored,
            value: { key: stored.key, value: 2 },
          },
        ],
      },
    })
    .documents({ first: document(2), second: document(2) })
    .define({ hooks: { onSettled: () => Effect.void } });
  let failDeclaration = false;
  let declarationFailures = 0;
  const agent = await Shiitake.make({
    ...compatibilityRunDependencies(),
    runtime: runtime.runtime,
    store: {
      transactionSync: fixture.owner.transactionSync,
      sql: {
        exec: (statement, ...bindings) => {
          if (
            failDeclaration &&
            statement.includes("INSERT INTO session_document_specs") &&
            bindings[0] === id &&
            bindings[1] === "second"
          ) {
            declarationFailures += 1;
            throw new Error("fixture document declaration unavailable");
          }
          return fixture.owner.sql.exec(statement, ...bindings);
        },
      },
    },
    extensions: {
      roster: [old],
      grants: [{ id, capabilities: old.manifest.requests }],
    },
  });
  try {
    await agent.extensions.call(id, "seed", {});
    const removed = await agent.prepareConfiguration({
      extensions: { roster: [], grants: [] },
    });
    removed.commit();
    const session = agent.session("core-preparation");
    await session.send("Remove the live extension.", { requestId: "remove" });
    await runtime.runNext();
    expect(
      (await session.read()).terminals.map(({ outcome }) => outcome),
    ).toEqual(["completed"]);
    expect(await agent.extensions.list()).toEqual([]);
    const snapshot = () => ({
      cursor: fixture.owner.sql
        .exec("SELECT * FROM shiitake_settled_cursors WHERE consumer = ?", id)
        .toArray(),
      ledger: fixture.owner.sql
        .exec(
          "SELECT * FROM shiitake_extension_state WHERE extension_id = ?",
          id,
        )
        .toArray(),
      records: fixture.owner.sql
        .exec(
          "SELECT * FROM shiitake_extension_records WHERE extension_id = ? ORDER BY collection, key",
          id,
        )
        .toArray(),
      declarations: fixture.owner.sql
        .exec(
          "SELECT * FROM session_document_specs WHERE extension_id = ? ORDER BY name",
          id,
        )
        .toArray(),
    });
    const before = snapshot();
    expect(before.cursor).toHaveLength(1);
    expect(before.ledger).toMatchObject([{ state_version: 1 }]);
    expect(before.records).toHaveLength(1);
    expect(before.declarations).toHaveLength(2);
    failDeclaration = true;
    await expect(
      agent.prepareConfiguration({
        extensions: {
          roster: [candidate],
          grants: [{ id, capabilities: candidate.manifest.requests }],
        },
      }),
    ).rejects.toThrow("fixture document declaration unavailable");
    expect(declarationFailures).toBe(1);
    expect(snapshot()).toEqual(before);
    expect(
      fixture.owner.sql
        .exec(
          "SELECT status FROM shiitake_extension_status WHERE extension_id = ?",
          id,
        )
        .toArray(),
    ).toEqual([{ status: "stopped" }]);
  } finally {
    failDeclaration = false;
    await agent.close();
    fixture.close();
  }
});

it("clears a new extension’s cursor and stopped status after failed core preparation", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const id = ExtensionId.make("new-document-preparation");
  let failDeclaration = true;
  let started = false;
  const extension = defineExtension({ id, version: "1.0.0" })
    .documents({
      counter: {
        schema: Schema.Number,
        initial: 0,
        fork: "current",
        maxBytes: 64,
      },
    })
    .define({
      hooks: {
        onSettled: () => Effect.void,
        start: () =>
          Effect.sync(() => {
            started = true;
          }),
      },
    });
  const extensions = {
    roster: [extension],
    grants: [{ id, capabilities: extension.manifest.requests }],
  };
  const agent = await Shiitake.make({
    ...compatibilityRunDependencies(),
    runtime: createCompatibilityRuntimeHost().runtime,
    store: {
      transactionSync: fixture.owner.transactionSync,
      sql: {
        exec: (statement, ...bindings) => {
          if (
            failDeclaration &&
            statement.includes("INSERT INTO session_document_specs") &&
            bindings[0] === id
          )
            throw new Error("fixture document declaration unavailable");
          return fixture.owner.sql.exec(statement, ...bindings);
        },
      },
    },
  });
  try {
    await expect(agent.prepareConfiguration({ extensions })).rejects.toThrow(
      "fixture document declaration unavailable",
    );
    expect(started).toBe(false);
    expect(await agent.extensions.list()).toEqual([]);
    // Failed declarations roll back their ledger; the rejected candidate must
    // also forget metadata written outside that preparation transaction.
    expect({
      cursor: fixture.owner.sql
        .exec("SELECT * FROM shiitake_settled_cursors WHERE consumer = ?", id)
        .toArray(),
      status: fixture.owner.sql
        .exec(
          "SELECT * FROM shiitake_extension_status WHERE extension_id = ?",
          id,
        )
        .toArray(),
      ledger: fixture.owner.sql
        .exec(
          "SELECT * FROM shiitake_extension_state WHERE extension_id = ?",
          id,
        )
        .toArray(),
    }).toEqual({ cursor: [], status: [], ledger: [] });
    // The identical revision must be retryable after the store recovers.
    failDeclaration = false;
    const candidate = await agent.prepareConfiguration({ extensions });
    expect(started).toBe(true);
    await candidate.discard();
  } finally {
    failDeclaration = false;
    await agent.close();
    fixture.close();
  }
});

it("keeps the old live roster and timers when publication storage fails", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const closed: string[] = [];
  let failAttention = false;
  const old = defineExtension({
    id: ExtensionId.make("publication-old"),
    version: "1.0.0",
  }).define({
    attention: true,
    hooks: {
      start: () =>
        Effect.acquireRelease(Effect.void, () =>
          Effect.sync(() => {
            closed.push("publication-old");
          }),
        ),
      onTimer: () => undefined,
    },
    commands: {
      specs: {
        arm: {
          scope: "session",
          input: Schema.Struct({}),
          output: Schema.Null,
        },
      },
      handlers: (context) => ({
        arm: () =>
          context.timers
            .set("retained", Date.now() + 60_000)
            .pipe(Effect.as(null)),
      }),
    },
  });
  const phases: TurnPhase[] = [];
  const agent = await Shiitake.make({
    observeTurn: (event) => phases.push(event),
    ...compatibilityRunDependencies(),
    runtime: runtime.runtime,
    store: {
      transactionSync: fixture.owner.transactionSync,
      sql: {
        exec: (statement, ...bindings) => {
          if (
            failAttention &&
            statement.includes("session_attention_grants") &&
            !statement.trimStart().startsWith("SELECT")
          )
            throw new Error("fixture attention write unavailable");
          return fixture.owner.sql.exec(statement, ...bindings);
        },
      },
    },
    extensions: {
      roster: [old],
      grants: [{ id: old.manifest.id, capabilities: old.manifest.requests }],
    },
  });
  try {
    const session = agent.session("publication");
    await session.extension(old.manifest.id).call("arm", {});
    const timers = () =>
      fixture.owner.sql
        .exec("SELECT * FROM shiitake_extension_timers")
        .toArray();
    const before = timers();
    expect(before).toHaveLength(1);
    const prepared = await agent.prepareConfiguration({
      extensions: { roster: [], grants: [] },
    });
    prepared.commit();
    failAttention = true;
    await session.send("Apply the prepared roster.", {
      requestId: "publication",
    });
    await runtime.runNext();
    expect(
      (await session.read()).terminals.map(({ outcome }) => outcome),
    ).toEqual(["failed"]);
    expect(phases.at(-1)).toMatchObject({
      outcome: "failed",
      failure: "configuration",
    });
    expect(closed).toEqual([]);
    expect(timers()).toEqual(before);
    expect((await agent.extensions.list()).map(({ id }) => id)).toEqual([
      old.manifest.id,
    ]);
  } finally {
    failAttention = false;
    await agent.close();
    fixture.close();
  }
});

it("captures a reloaded roster at the next turn, never during an in-flight turn", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const faux = fauxModel([]);
  const reads: string[] = [];
  const configuration = (name: string) => {
    const port: FilesPort = {
      read: ({ path }) => {
        reads.push(name);
        return Promise.resolve({
          path,
          content: name,
          offset: 0,
          nextOffset: null,
          truncated: false,
        });
      },
      list: ({ path }) =>
        Promise.resolve({ path, results: [], truncated: null }),
      glob: ({ path }) =>
        Promise.resolve({ path, results: [], truncated: null }),
      grep: ({ path }) =>
        Promise.resolve({ path, results: [], truncated: null }),
      replace: ({ path }) => Promise.resolve({ path, bytes: 0 }),
    };
    const member = defineExtension({
      id: ExtensionId.make(`files-${name}`),
      version: "1.0.0",
    }).define({ files: () => Knapsack.files({ port }).tools });
    return {
      extensions: {
        roster: [member],
        grants: [
          {
            id: member.manifest.id,
            capabilities: member.manifest.requests,
          },
        ],
      },
      tools: { sandbox: rejectingSandbox("Unexpected sandbox use") },
    };
  };
  let current = configuration("old");
  const read = () =>
    fauxAssistantMessage(fauxToolCall("read", { path: "/test" }), {
      stopReason: "toolUse",
    });
  faux.setResponses([
    read(),
    async () => {
      current = configuration("new");
      const prepared = await agent.prepareConfiguration(current);
      prepared.commit();
      return read();
    },
    fauxAssistantMessage("first complete"),
    read(),
    fauxAssistantMessage("second complete"),
  ]);
  const options = {
    store: fixture.owner,
    runtime: runtime.runtime,
    ...current,
    instructions: {
      load: () => Promise.resolve({ revision: "1", text: "Read the file." }),
    },
    model: {
      acquire: () =>
        Promise.resolve({
          model: faux.model,
          retryable: () => false,
          stream: faux.stream,
          release: () => Promise.resolve(),
        }),
    },
  };
  const agent = await Shiitake.make(options);
  try {
    const session = agent.session("reload");
    const conflicting = configuration("conflict");
    await expect(
      agent.prepareConfiguration({
        extensions: {
          roster: [
            ...current.extensions.roster,
            ...conflicting.extensions.roster,
          ],
          grants: [
            ...current.extensions.grants,
            ...conflicting.extensions.grants,
          ],
        },
      }),
    ).rejects.toThrow(/Files/u);
    await session.send("Read twice.", { requestId: "first" });
    await runtime.runNext();
    expect(reads).toEqual(["old", "old"]);
    await session.send("Read once.", { requestId: "second" });
    await runtime.runNext();
    expect(reads).toEqual(["old", "old", "new"]);
    expect(
      (await session.read()).terminals.map(({ outcome }) => outcome),
    ).toEqual(["completed", "completed"]);
  } finally {
    await agent.close();
    fixture.close();
  }
});

it("does not retain authored startup state after rejecting a candidate", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const row = Schema.Struct({ key: Schema.String, value: Schema.Number });
  const candidate = defineExtension({
    id: ExtensionId.make("rejected-startup"),
    version: "1.0.0",
  })
    .state({
      version: 1,
      collections: {
        values: defineCollection(row, { key: (value) => value.key }),
      },
      migrations: {},
    })
    .define({
      hooks: {
        start: (context) => {
          context.state.update((state) => {
            state.values.put({ key: "startup", value: 1 });
          });
          return Effect.fail(
            new ExtensionActivationError({ message: "startup refused" }),
          );
        },
      },
    });
  const agent = await Shiitake.make({
    ...compatibilityRunDependencies(),
    store: fixture.owner,
    runtime: runtime.runtime,
  });
  try {
    await expect(
      agent.prepareConfiguration({
        extensions: {
          roster: [candidate],
          grants: [
            {
              id: candidate.manifest.id,
              capabilities: candidate.manifest.requests,
            },
          ],
        },
      }),
    ).rejects.toThrow("startup refused");
    expect(
      fixture.owner.sql
        .exec(
          "SELECT * FROM shiitake_extension_records WHERE extension_id = ?",
          candidate.manifest.id,
        )
        .toArray(),
    ).toEqual([]);
  } finally {
    await agent.close();
    fixture.close();
  }
});

it("rolls back rejected async startup without erasing an old member's concurrent write", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  let resolveEntered: () => void = () => undefined;
  let resolveRelease: () => void = () => undefined;
  const entered = new Promise<void>((resolve) => {
    resolveEntered = resolve;
  });
  const release = new Promise<void>((resolve) => {
    resolveRelease = resolve;
  });
  const row = Schema.Struct({ key: Schema.String, value: Schema.Number });
  const state = {
    version: 1,
    collections: {
      values: defineCollection(row, { key: (value) => value.key }),
    },
    migrations: {},
  };
  const old = defineExtension({
    id: ExtensionId.make("still-live"),
    version: "1.0.0",
  })
    .state(state)
    .define({
      commands: {
        specs: {
          write: {
            scope: "agent",
            input: Schema.Struct({}),
            output: Schema.Null,
          },
        },
        handlers: (context) => ({
          write: () =>
            context.state.values
              .put({ key: "live", value: 2 })
              .pipe(Effect.as(null)),
        }),
      },
    });
  const candidate = defineExtension({
    id: ExtensionId.make("async-candidate"),
    version: "1.0.0",
  })
    .state(state)
    .define({
      hooks: {
        start: (context) =>
          Effect.gen(function* () {
            context.state.update((tx) => {
              tx.values.put({ key: "candidate", value: 1 });
            });
            resolveEntered();
            yield* Effect.promise(() => release);
            return yield* Effect.fail(
              new ExtensionActivationError({
                message: "async startup refused",
              }),
            );
          }),
      },
    });
  const roster = [old, candidate];
  const agent = await Shiitake.make({
    ...compatibilityRunDependencies(),
    store: fixture.owner,
    runtime: runtime.runtime,
    extensions: {
      roster: [old],
      grants: [{ id: old.manifest.id, capabilities: old.manifest.requests }],
    },
  });
  try {
    const rejected = expect(
      agent.prepareConfiguration({
        extensions: {
          roster,
          grants: roster.map((entry) => ({
            id: entry.manifest.id,
            capabilities: entry.manifest.requests,
          })),
        },
      }),
    ).rejects.toThrow("async startup refused");
    await entered;
    await agent.extensions.call(old.manifest.id, "write", {});
    resolveRelease();
    await rejected;
    // A whole-owner snapshot/rollback would incorrectly lose this committed
    // write by the still-live roster while the candidate awaited its resource.
    expect(
      fixture.owner.sql
        .exec(
          "SELECT extension_id, key, value_json FROM shiitake_extension_records ORDER BY extension_id, key",
        )
        .toArray(),
    ).toEqual([
      {
        extension_id: old.manifest.id,
        key: "live",
        value_json: JSON.stringify({ key: "live", value: 2 }),
      },
    ]);
  } finally {
    resolveRelease();
    await agent.close();
    fixture.close();
  }
});

it.each(["rejected", "discarded"])(
  "preserves a re-added extension’s earlier records and timers when a candidate is %s",
  async (outcome) => {
    const fixture = createNativeSqliteOwnerFixture();
    const runtime = createCompatibilityRuntimeHost();
    const closed: string[] = [];
    const fired: string[] = [];
    let rejectSecond = false;
    const row = Schema.Struct({ key: Schema.String, value: Schema.Number });
    const addition = (id: string) =>
      defineExtension({ id: ExtensionId.make(id), version: "1.0.0" })
        .state({
          version: 1,
          collections: {
            values: defineCollection(row, { key: (value) => value.key }),
          },
          migrations: {},
        })
        .define({
          hooks: {
            start: (context) =>
              Effect.gen(function* () {
                yield* Effect.acquireRelease(Effect.void, () =>
                  Effect.sync(() => {
                    context.state.update((state) => {
                      state.values.put({ key: "finalizer", value: 2 });
                    });
                    closed.push(id);
                  }),
                );
                context.state.update((state) => {
                  state.values.put({ key: "startup", value: 1 });
                });
                if (rejectSecond && id === "second-added")
                  return yield* Effect.fail(
                    new ExtensionActivationError({
                      message: "candidate refused",
                    }),
                  );
              }),
            onTimer: () => {
              fired.push(id);
            },
          },
          commands: {
            specs: {
              arm: {
                scope: "agent",
                input: Schema.Struct({}),
                output: Schema.Null,
              },
            },
            handlers: (context) => ({
              arm: () =>
                context.state.values
                  .put({ key: "saved", value: 42 })
                  .pipe(
                    Effect.andThen(
                      context.timers.set("retained", Date.now() + 60_000),
                    ),
                    Effect.as(null),
                  ),
            }),
          },
        });
    const roster = [addition("first-added"), addition("second-added")];
    const extensions = {
      roster,
      grants: roster.map((entry) => ({
        id: entry.manifest.id,
        capabilities: entry.manifest.requests,
      })),
    };
    // A prior Agent left valid timer registrations for these now-absent IDs.
    // Use their real command handlers to create the Watchdog-backed timers.
    const previous = await Shiitake.make({
      ...compatibilityRunDependencies(),
      store: fixture.owner,
      runtime: createCompatibilityRuntimeHost().runtime,
      extensions,
    });
    try {
      for (const entry of roster)
        await previous.extensions.call(entry.manifest.id, "arm", {});
    } finally {
      await previous.close();
    }
    const records = () =>
      fixture.owner.sql
        .exec(
          "SELECT * FROM shiitake_extension_records ORDER BY extension_id, collection, key",
        )
        .toArray();
    const timers = () =>
      fixture.owner.sql
        .exec(
          "SELECT * FROM shiitake_extension_timers ORDER BY extension_id, key",
        )
        .toArray();
    const earlierRecords = records();
    const earlierTimers = timers();
    expect(earlierRecords.filter((row) => row.key === "saved")).toHaveLength(2);
    expect(earlierTimers).toHaveLength(2);
    closed.length = 0;
    rejectSecond = outcome === "rejected";
    const agent = await Shiitake.make({
      ...compatibilityRunDependencies(),
      store: fixture.owner,
      runtime: runtime.runtime,
    });
    try {
      const prepare = agent.prepareConfiguration({ extensions });
      if (outcome === "rejected")
        await expect(prepare).rejects.toThrow("candidate refused");
      else {
        const candidate = await prepare;
        await candidate.discard();
        await candidate.discard();
      }
      expect(closed.sort()).toEqual(["first-added", "second-added"]);
      expect(records()).toEqual(earlierRecords);
      expect(timers()).toEqual(earlierTimers);
      expect(await agent.extensions.list()).toEqual([]);
      expect(fired).toEqual([]);
    } finally {
      await agent.close();
      fixture.close();
    }
  },
);

it.each(["rejected", "discarded"])(
  "clears a truly new namespace after startup finalizers when a candidate is %s",
  async (outcome) => {
    const fixture = createNativeSqliteOwnerFixture();
    const closed: string[] = [];
    const row = Schema.Struct({ key: Schema.String, value: Schema.Number });
    const addition = (id: string, refuse = false) =>
      defineExtension({ id: ExtensionId.make(id), version: "1.0.0" })
        .state({
          version: 1,
          collections: {
            values: defineCollection(row, { key: (value) => value.key }),
          },
          migrations: {},
        })
        .define({
          hooks: {
            start: (context) =>
              Effect.gen(function* () {
                yield* Effect.acquireRelease(Effect.void, () =>
                  Effect.sync(() => {
                    context.state.update((state) => {
                      state.values.put({ key: "finalizer", value: 2 });
                    });
                    closed.push(id);
                  }),
                );
                context.state.update((state) => {
                  state.values.put({ key: "startup", value: 1 });
                });
                if (refuse)
                  return yield* Effect.fail(
                    new ExtensionActivationError({
                      message: "candidate refused",
                    }),
                  );
              }),
          },
        });
    const roster = [
      addition("new-first"),
      addition("new-second", outcome === "rejected"),
    ];
    const agent = await Shiitake.make({
      ...compatibilityRunDependencies(),
      store: fixture.owner,
      runtime: createCompatibilityRuntimeHost().runtime,
    });
    try {
      const prepare = agent.prepareConfiguration({
        extensions: {
          roster,
          grants: roster.map((entry) => ({
            id: entry.manifest.id,
            capabilities: entry.manifest.requests,
          })),
        },
      });
      if (outcome === "rejected")
        await expect(prepare).rejects.toThrow("candidate refused");
      else {
        const candidate = await prepare;
        await candidate.discard();
        await candidate.discard();
      }
      expect(closed.sort()).toEqual(["new-first", "new-second"]);
      expect(
        fixture.owner.sql
          .exec("SELECT * FROM shiitake_extension_records")
          .toArray(),
      ).toEqual([]);
      expect(
        fixture.owner.sql
          .exec("SELECT * FROM shiitake_extension_timers")
          .toArray(),
      ).toEqual([]);
      expect(
        fixture.owner.sql
          .exec("SELECT * FROM shiitake_extension_state")
          .toArray(),
      ).toEqual([]);
      expect(
        fixture.owner.sql
          .exec("SELECT * FROM shiitake_extension_status")
          .toArray(),
      ).toEqual([]);
    } finally {
      await agent.close();
      fixture.close();
    }
  },
);

it.each(["rejected", "discarded"])(
  "keeps a retained ledger-only namespace and its migration when a candidate is %s",
  async (outcome) => {
    const fixture = createNativeSqliteOwnerFixture();
    const id = ExtensionId.make("retained-ledger");
    const row = Schema.Struct({ key: Schema.String, value: Schema.Number });
    const collections = {
      values: defineCollection(row, { key: (value) => value.key }),
    };
    const old = defineExtension({ id, version: "1.0.0" })
      .state({ version: 1, collections, migrations: {} })
      .define({});
    const previous = await Shiitake.make({
      ...compatibilityRunDependencies(),
      store: fixture.owner,
      runtime: createCompatibilityRuntimeHost().runtime,
      extensions: {
        roster: [old],
        grants: [{ id, capabilities: old.manifest.requests }],
      },
    });
    await previous.close();
    expect(
      fixture.owner.sql
        .exec("SELECT * FROM shiitake_extension_records")
        .toArray(),
    ).toEqual([]);
    expect(
      fixture.owner.sql
        .exec("SELECT * FROM shiitake_extension_timers")
        .toArray(),
    ).toEqual([]);
    const candidate = defineExtension({ id, version: "2.0.0" })
      .state({
        version: 2,
        collections,
        migrations: { 1: (stored) => [stored] },
      })
      .define({
        hooks: {
          start: (context) => {
            context.state.update((state) => {
              state.values.put({ key: "startup", value: 2 });
            });
            return outcome === "rejected"
              ? Effect.fail(
                  new ExtensionActivationError({
                    message: "candidate refused",
                  }),
                )
              : Effect.void;
          },
        },
      });
    const agent = await Shiitake.make({
      ...compatibilityRunDependencies(),
      store: fixture.owner,
      runtime: createCompatibilityRuntimeHost().runtime,
    });
    try {
      const prepare = agent.prepareConfiguration({
        extensions: {
          roster: [candidate],
          grants: [{ id, capabilities: candidate.manifest.requests }],
        },
      });
      if (outcome === "rejected")
        await expect(prepare).rejects.toThrow("candidate refused");
      else await (await prepare).discard();
      // A retained namespace is preserved, not rewound: migration and authored
      // startup writes remain, even if it originally held only the ledger.
      expect(
        fixture.owner.sql
          .exec(
            "SELECT state_version FROM shiitake_extension_state WHERE extension_id = ?",
            id,
          )
          .toArray(),
      ).toEqual([{ state_version: 2 }]);
      expect(
        fixture.owner.sql
          .exec(
            "SELECT key, value_json FROM shiitake_extension_records WHERE extension_id = ?",
            id,
          )
          .toArray(),
      ).toEqual([
        {
          key: "startup",
          value_json: JSON.stringify({ key: "startup", value: 2 }),
        },
      ]);
    } finally {
      await agent.close();
      fixture.close();
    }
  },
);
