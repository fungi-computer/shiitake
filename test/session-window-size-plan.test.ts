import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { expect, it } from "vitest";
import * as Schema from "effect/Schema";

import type { SqliteOwner, SqliteValue } from "../src/internal/contracts.js";
import { readClientSnapshot } from "../src/internal/woodstock/client-projection.js";
import { prepareSessionStore } from "../src/internal/woodstock/index.js";
import { withSessionRead } from "../src/internal/woodstock/session-store.js";
import { idleActivity } from "./fixtures/client.fixture.js";
import { writeLargeSession } from "./fixtures/large-session.fixture.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";

const decodePlan = Schema.decodeUnknownSync(
  Schema.Array(Schema.Struct({ detail: Schema.String })),
);

it.each([false, true])(
  "sizes a newest page by its exact Session positions (shared read: %s)",
  (shared) => {
    const directory = mkdtempSync(join(tmpdir(), "session-window-"));
    const path = join(directory, "session.sqlite");
    const fixture = createNativeSqliteOwnerFixture(path);
    const database = new DatabaseSync(path);
    try {
      prepareSessionStore(fixture.owner);
      const history = writeLargeSession(fixture.owner, {
        sessionId: "main",
        turns: 300,
        compactEvery: 100,
        keepTurns: 4,
      });
      writeLargeSession(fixture.owner, { sessionId: "other", turns: 10 });
      const queries: {
        statement: string;
        bindings: readonly SqliteValue[];
      }[] = [];
      const owner: SqliteOwner = {
        ...fixture.owner,
        sql: {
          exec: (statement, ...bindings) => {
            if (statement.includes("AS sizes"))
              queries.push({ statement, bindings });
            return fixture.owner.sql.exec(statement, ...bindings);
          },
        },
      };
      const read = () =>
        readClientSnapshot(
          owner,
          "main",
          { limit: 20 },
          { facts: idleActivity, toolOutput: [], readProgress: () => null },
        );
      const page = shared ? withSessionRead(owner, "main", read) : read();
      expect(page.messages).toHaveLength(20);
      expect(page.messages.at(-1)?.id).toBe(history.turns.at(-1)?.assistantId);
      expect(page.hasMore).toBe(true);
      expect(queries.length).toBeGreaterThan(0);
      for (const { statement, bindings } of queries) {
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
    } finally {
      database.close();
      fixture.close();
      rmSync(directory, { recursive: true, force: true });
    }
  },
);
