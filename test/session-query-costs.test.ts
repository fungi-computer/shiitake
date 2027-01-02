import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { expect, it } from "vitest";
import * as Schema from "effect/Schema";
import type { Json } from "@fungi.computer/session-wire/extensions";

import type { SqliteOwner, SqliteValue } from "../src/internal/contracts.js";
import { prepareSessionStore } from "../src/internal/woodstock/index.js";
import {
  appendSessionEntry,
  readLineageWorkFacts,
  readSelectedPath,
  readSessionContextPath,
  readSessionLineage,
  readSessionEntryById,
  selectSessionBranch,
} from "../src/internal/woodstock/session-store.js";
import { sessionIds } from "../src/internal/woodstock/identities.js";
import { retainedOutput } from "../src/internal/redaction.js";
import type { StoredSessionEntry } from "../src/internal/woodstock/session-entry.js";
import { writeLargeSession } from "./fixtures/large-session.fixture.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";

const decodePlan = Schema.decodeUnknownSync(
  Schema.Array(Schema.Struct({ detail: Schema.String })),
);

function withCapturedStore(
  run: (
    owner: SqliteOwner,
    database: DatabaseSync,
    queries: { statement: string; bindings: readonly SqliteValue[] }[],
  ) => void,
): void {
  const directory = mkdtempSync(join(tmpdir(), "session-query-"));
  const path = join(directory, "session.sqlite");
  const fixture = createNativeSqliteOwnerFixture(path);
  const database = new DatabaseSync(path);
  const queries: { statement: string; bindings: readonly SqliteValue[] }[] = [];
  const owner: SqliteOwner = {
    ...fixture.owner,
    sql: {
      exec: (statement, ...bindings) => {
        queries.push({ statement, bindings });
        return fixture.owner.sql.exec(statement, ...bindings);
      },
    },
  };
  try {
    prepareSessionStore(owner);
    run(owner, database, queries);
  } finally {
    database.close();
    fixture.close();
    rmSync(directory, { recursive: true, force: true });
  }
}

it("measures only exact context positions across a large abandoned sibling branch", () => {
  withCapturedStore((owner, database, queries) => {
    const root = writeLargeSession(owner, { sessionId: "main", turns: 2 });
    const tip = root.turns.at(-1)?.terminalId;
    if (tip === undefined) throw new Error("Missing branch point");
    writeLargeSession(owner, { sessionId: "main", turns: 300 });
    selectSessionBranch(owner, { sessionId: "main", entryId: tip });
    const kept = writeLargeSession(owner, {
      sessionId: "main",
      turns: 20,
      compactEvery: 10,
      keepTurns: 4,
    });
    writeLargeSession(owner, { sessionId: "other", turns: 40 });
    const boundary = kept.compactions.at(-1);
    const head = root.turns[0]?.commandId;
    const compaction =
      boundary === undefined
        ? undefined
        : readSessionEntryById(owner, boundary.id)?.entry;
    if (head === undefined || compaction?.kind !== "compaction")
      throw new Error("Missing compaction fixture");
    // Keep across the sibling's sequence gap, not just the suffix after it.
    appendSessionEntry(owner, {
      sessionId: "main",
      id: sessionIds.fact.generate(),
      entry: retainedOutput({ ...compaction, head }),
    });
    const full = readSelectedPath(owner, { sessionId: "main" });
    const context = readSessionContextPath(owner, { sessionId: "main" });
    expect(context).toEqual(
      full.slice(full.findIndex(({ id }) => id === head)),
    );
    const measurements = queries.filter(({ statement }) =>
      statement.includes("AS picture"),
    );
    expect(measurements.length).toBeGreaterThan(0);
    for (const { statement, bindings } of measurements) {
      const plan = decodePlan(
        database
          .prepare(`EXPLAIN QUERY PLAN ${statement}`)
          .all(
            ...bindings.map((value) =>
              value instanceof ArrayBuffer ? new Uint8Array(value) : value,
            ),
          ),
      );
      expect(
        plan.some(
          ({ detail }) =>
            detail.includes(
              "SEARCH session_entries USING INDEX idx_session_entries_session",
            ) && detail.includes("session_id=? AND sequence=?"),
        ),
      ).toBe(true);
    }
  });
});

it("seeks each requested work's extrema instead of scanning its retained rows", () => {
  withCapturedStore((owner, database, queries) => {
    const history = writeLargeSession(owner, { sessionId: "main", turns: 300 });
    const turn = history.turns.at(-1);
    if (turn === undefined) throw new Error("Missing recent work");
    const lineage = readSessionLineage(owner, { sessionId: "main" });
    if (lineage === undefined) throw new Error("Missing lineage");
    expect(readLineageWorkFacts(owner, lineage, new Set())).toEqual({
      commands: new Set(),
      diagnostics: new Map(),
      cancellations: new Map(),
    });
    const facts = readLineageWorkFacts(
      owner,
      lineage,
      new Set([turn.workId, "absent"]),
    );
    expect(facts.commands).toEqual(new Set([turn.workId]));
    expect(facts.diagnostics).toEqual(new Map());
    expect(facts.cancellations).toEqual(new Map());
    const bounds = queries.find(({ statement }) =>
      statement.includes("MIN(oldest) AS oldest"),
    );
    if (bounds === undefined) throw new Error("Missing work bounds query");
    const program = database
      .prepare(`EXPLAIN ${bounds.statement}`)
      .all(
        ...bounds.bindings.map((value) =>
          value instanceof ArrayBuffer ? new Uint8Array(value) : value,
        ),
      );
    const index = database
      .prepare("SELECT rootpage FROM sqlite_schema WHERE name = ?")
      .get("idx_session_entries_work");
    const cursors = new Set(
      program
        .filter(
          (row) => row.opcode === "OpenRead" && row.p2 === index?.rootpage,
        )
        .map((row) => row.p1),
    );
    expect(cursors.size).toBeGreaterThan(0);
    const seek = program.findIndex(
      (row) => row.opcode === "SeekLE" && cursors.has(row.p1),
    );
    expect(seek).toBeGreaterThan(-1);
    const maximum = program
      .slice(seek)
      .findIndex((row) => row.opcode === "AggStep" && row.p4 === "max(1)");
    expect(maximum).toBeGreaterThan(-1);
    const exit = program[seek + maximum + 1];
    expect(exit?.opcode).toBe("Goto");
    expect(program.find((row) => row.addr === exit?.p2)?.opcode).toBe(
      "AggFinal",
    );
  });
});

it("keeps work facts exact across missing works, shared work IDs, sibling branches and cancellation-only targets", () => {
  withCapturedStore((owner) => {
    const history = writeLargeSession(owner, { sessionId: "main", turns: 2 });
    const root = history.turns[0];
    const latest = history.turns[1];
    if (root === undefined || latest === undefined)
      throw new Error("Missing work fixture");
    const terminal = readSessionEntryById(owner, latest.terminalId)?.entry;
    const command = readSessionEntryById(owner, latest.commandId)?.entry;
    if (terminal?.kind !== "run_terminal" || command?.kind !== "command")
      throw new Error("Missing retained entries");
    const append = (sessionId: string, entry: StoredSessionEntry) =>
      appendSessionEntry(owner, {
        sessionId,
        id: sessionIds.fact.generate(),
        entry: retainedOutput(entry),
      });
    // Hundreds of facts in one work, including a newest terminal with no
    // diagnostic: it must not erase the newest diagnostic that does exist.
    for (let n = 0; n < 300; n++)
      append(
        "main",
        n === 299
          ? terminal
          : { ...terminal, diagnostic: `diagnostic-${String(n)}` },
      );
    const cancellation = (
      targetWorkId: string,
      reason: string,
    ): StoredSessionEntry => ({
      kind: "cancellation",
      workId: "canceller",
      requestId: `cancel-${sessionIds.fact.generate()}`,
      receiptId: sessionIds.receipt.generate(),
      targetWorkId,
      meta: { reason },
    });
    append("main", cancellation(latest.workId, "old"));
    append("main", cancellation("no-command", "cancel-only"));
    // Same work ID in another Session must not affect either bound.
    append("other", command);
    append("other", { ...terminal, diagnostic: "foreign-session" });
    const assertFacts = () => {
      const path = readSelectedPath(owner, { sessionId: "main" });
      const lineage = readSessionLineage(owner, { sessionId: "main" });
      if (lineage === undefined) throw new Error("Missing selected lineage");
      for (const workIds of [
        new Set<string>(),
        new Set(["absent"]),
        new Set(["no-command"]),
        new Set([root.workId]),
        new Set([latest.workId]),
        new Set([root.workId, latest.workId, "no-command", "absent"]),
      ]) {
        const facts = readLineageWorkFacts(owner, lineage, workIds);
        const commands = new Set<string>();
        const diagnostics = new Map<string, string>();
        const cancellations = new Map<string, Json>();
        for (const { entry } of path) {
          if (entry.kind === "command" && workIds.has(entry.workId))
            commands.add(entry.workId);
          if (
            (entry.kind === "run_terminal" || entry.kind === "work_terminal") &&
            workIds.has(entry.workId) &&
            entry.diagnostic !== undefined
          )
            diagnostics.set(entry.workId, entry.diagnostic);
          if (
            entry.kind === "cancellation" &&
            workIds.has(entry.targetWorkId) &&
            entry.meta !== undefined
          )
            cancellations.set(entry.targetWorkId, entry.meta);
        }
        expect(facts).toEqual({ commands, diagnostics, cancellations });
      }
    };
    assertFacts();
    selectSessionBranch(owner, { sessionId: "main", entryId: root.terminalId });
    append("main", cancellation(latest.workId, "selected-sibling"));
    append("main", { ...terminal, diagnostic: "selected-sibling" });
    assertFacts();
  });
});
