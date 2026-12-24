import * as Effect from "effect/Effect";
import { expect, it } from "vitest";

import type { MuleEvent } from "@fungi.computer/mule";

import type { SqliteOwner } from "../src/internal/contracts.js";
import {
  loadAcceptedRun,
  openMuleRecorder,
  prepareWoodstockSchema,
} from "../src/internal/woodstock/index.js";
import {
  readSelectedPath,
  readSessionEntriesForWork,
} from "../src/internal/woodstock/session-store.js";
import { admitStoredCommand } from "./fixtures/admission-door.fixture.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";

const body = "x".repeat(4_000);
const run = { kind: "run", value: "run" } as const;

/** One step of a long turn: a tool call, its outcome and its result message. */
function step(index: number, text = body): readonly MuleEvent[] {
  const name = String(index);
  const turn = { kind: "turn", value: `turn-${name}`, parent: run } as const;
  const toolCall = {
    kind: "tool_call",
    value: `tool-${name}`,
    parent: turn,
  } as const;
  const message = {
    kind: "tool_result",
    value: `result-${name}`,
    parent: toolCall,
  } as const;
  const call = {
    type: "toolCall",
    id: `call-${name}`,
    name: "read",
    arguments: {},
  } as const;
  const content = [{ type: "text" as const, text }];
  const value = {
    role: "toolResult",
    toolCallId: call.id,
    toolName: call.name,
    content,
    isError: false,
    timestamp: 1,
  } as const;
  const result = { content, isError: false };
  return [
    { type: "turn_start", run, turn },
    {
      type: "tool_execution_start",
      run,
      turn,
      toolCall,
      call,
      replay: "unsafe",
    },
    { type: "tool_execution_end", run, turn, toolCall, call, result },
    { type: "message_start", run, turn, message, value },
    { type: "message_end", run, turn, message, value },
  ];
}

/** Count the stored text a reader pulls out of the database. */
function counted(owner: SqliteOwner) {
  const read = { rows: 0, characters: 0 };
  return {
    read,
    owner: {
      ...owner,
      transactionSync: owner.transactionSync.bind(owner),
      sql: {
        exec: (
          query: string,
          ...values: Parameters<SqliteOwner["sql"]["exec"]>[1][]
        ) => {
          const rows = owner.sql.exec(query, ...values).toArray();
          for (const row of rows) {
            read.rows += 1;
            read.characters += JSON.stringify(row).length;
          }
          return {
            toArray: () => rows,
            one: () => {
              const [row] = rows;
              if (row === undefined || rows.length !== 1)
                throw new Error("Expected exactly one row");
              return row;
            },
          };
        },
      },
    },
  };
}

function longTurn(
  use: (turn: {
    owner: SqliteOwner;
    read: { rows: number; characters: number };
    sessionId: string;
    commandId: string;
    record: (events: readonly MuleEvent[]) => void;
  }) => void,
) {
  const fixture = createNativeSqliteOwnerFixture();
  const { owner, read } = counted(fixture.owner);
  const sessionId = "long-turn";
  const contract = { core: "a".repeat(64), extensions: [] };
  try {
    Effect.runSync(prepareWoodstockSchema(owner));
    const accepted = admitStoredCommand(
      owner,
      sessionId,
      {
        requestId: "long",
        delivery: "followUp",
        type: "prompt",
        text: "Review everything",
      },
      { contract, enqueue: () => undefined },
    ).accepted;
    const { commandId } = accepted;
    Effect.runSync(
      loadAcceptedRun(owner, { sessionId, commandFactId: commandId }),
    );
    const record = (events: readonly MuleEvent[]) => {
      Effect.runSync(
        Effect.scoped(
          Effect.gen(function* () {
            // A new recorder each time: what a restart would open.
            const recorder = yield* openMuleRecorder(
              owner,
              accepted,
              contract,
              {
                provider: "faux",
                id: "long-turn",
              },
            );
            for (const event of events) yield* recorder(event);
          }),
        ),
      );
    };
    record([{ type: "run_start", run }]);
    use({ owner, read, sessionId, commandId, record });
  } finally {
    fixture.close();
  }
}

it("reads no more to record a step as the turn grows", () => {
  longTurn(({ read, record }) => {
    const costs = new Map<number, typeof read>();
    for (let index = 1; index <= 500; index += 1) {
      const before = { ...read };
      record(step(index));
      if (index === 20 || index === 100 || index === 500)
        costs.set(index, {
          rows: read.rows - before.rows,
          characters: read.characters - before.characters,
        });
    }
    const [at20, at100, at500] = [20, 100, 500].map((at) => costs.get(at));
    if (at20 === undefined || at100 === undefined || at500 === undefined)
      throw new Error("Missing a measured step");
    expect(at100.rows).toBe(at20.rows);
    expect(at500.rows).toBe(at20.rows);
    // Identities and sequences are a digit or two longer, nothing more.
    expect(at500.characters - at20.characters).toBeLessThan(200);
  });
});

it("records a repeated step once and refuses a changed one, early or late in the turn", () => {
  longTurn(({ owner, sessionId, commandId, record }) => {
    for (let index = 1; index <= 30; index += 1) record(step(index));
    const stored = () => readSessionEntriesForWork(owner, sessionId, commandId);
    const once = stored();
    for (const index of [1, 15, 30]) record(step(index));
    expect(stored()).toEqual(once);
    expect(readSelectedPath(owner, { sessionId }).length).toBe(once.length);
    for (const index of [1, 15, 30])
      expect(() => {
        record(step(index, "changed"));
      }).toThrow("could not record");
    expect(stored()).toEqual(once);
  });
});
