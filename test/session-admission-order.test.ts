import { expect, it } from "vitest";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";

import type { SqliteOwner } from "../src/internal/contracts.js";
import { prepareSessionStore } from "../src/internal/woodstock/index.js";
import { admitStoredCommand } from "./fixtures/admission-door.fixture.js";
import { writeLargeSession } from "./fixtures/large-session.fixture.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";

it.each([
  { turns: 0, expected: [1, 2, 3] },
  { turns: 2, expected: [5, 6, 7] },
])(
  "preserves command acceptance order after $turns completed turns and across retries",
  ({ turns, expected }) => {
    const fixture = createNativeSqliteOwnerFixture();
    try {
      prepareSessionStore(fixture.owner);
      // Retained triples put commands at positions 1 and 4, followed by
      // non-command facts. Acceptance must not use the last fact's position.
      if (turns > 0)
        writeLargeSession(fixture.owner, { sessionId: "main", turns });
      writeLargeSession(fixture.owner, {
        sessionId: "other",
        turns: 3,
      });

      const admit = (requestId: string) =>
        admitStoredCommand(fixture.owner, "main", {
          type: "prompt",
          requestId,
          text: requestId,
          delivery: "followUp",
        });
      const first = admit("first");
      const second = admit("second");
      const replay = admit("first");
      const third = admit("third");

      expect([
        first.command.sequence,
        second.command.sequence,
        third.command.sequence,
      ]).toEqual(expected);
      expect(replay.delivery).toBe("replay");
      expect(replay.accepted).toEqual(first.accepted);
      expect(replay.command.sequence).toBe(first.command.sequence);
    } finally {
      fixture.close();
    }
  },
);

it("seeks the newest command and stops instead of scanning Session history", () => {
  const directory = mkdtempSync(join(tmpdir(), "session-admission-"));
  const path = join(directory, "session.sqlite");
  const fixture = createNativeSqliteOwnerFixture(path);
  const database = new DatabaseSync(path);
  try {
    prepareSessionStore(fixture.owner);
    writeLargeSession(fixture.owner, { sessionId: "main", turns: 1000 });
    let admissionQuery = "";
    const owner: SqliteOwner = {
      ...fixture.owner,
      sql: {
        exec: (statement, ...bindings) => {
          if (
            statement.includes("next_sequence") &&
            statement.includes("UNION ALL")
          )
            admissionQuery = statement;
          return fixture.owner.sql.exec(statement, ...bindings);
        },
      },
    };
    const admitted = admitStoredCommand(owner, "main", {
      type: "prompt",
      requestId: "next",
      text: "next",
      delivery: "followUp",
    });
    expect(admitted.command.sequence).toBe(2999);
    expect(admissionQuery).not.toBe("");

    // Both the old scan and the optimized query say SEARCH in QUERY PLAN.
    // SQLite's bytecode distinguishes a reverse maximum seek that exits after
    // its first matching command from a forward scan of every retained entry.
    const program = database
      .prepare(`EXPLAIN ${admissionQuery}`)
      .all("main", "main");
    const root = database
      .prepare("SELECT rootpage FROM sqlite_schema WHERE name = ?")
      .get("idx_session_entries_session");
    expect(root).toBeDefined();
    const index = program.find(
      (row) => row.opcode === "OpenRead" && row.p2 === root?.rootpage,
    );
    expect(index).toBeDefined();
    const seek = program.findIndex(
      (row) => row.opcode === "SeekLE" && row.p1 === index?.p1,
    );
    expect(seek).toBeGreaterThan(-1);
    const aggregate = program
      .slice(seek)
      .findIndex((row) => row.opcode === "AggStep" && row.p4 === "max(1)");
    expect(aggregate).toBeGreaterThan(-1);
    const exit = program[seek + aggregate + 1];
    expect(exit?.opcode).toBe("Goto");
    expect(program.find((row) => row.addr === exit?.p2)?.opcode).toBe(
      "AggFinal",
    );
  } finally {
    database.close();
    fixture.close();
    rmSync(directory, { recursive: true, force: true });
  }
});
