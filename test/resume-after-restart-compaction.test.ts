import { expect, it } from "vitest";
import {
  killed,
  finished,
  withDatabase,
  expectOutcome,
  expectVerifiedAnswer,
} from "./fixtures/restart.fixture.js";
import { readFile } from "node:fs/promises";
import * as Schema from "effect/Schema";
import * as woodstock from "../src/internal/woodstock/session-store.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";

const decodeSessionRow = Schema.decodeUnknownSync(
  Schema.Struct({ id: Schema.String }),
);

it(
  "passes pre-restart assistant and recovered tool result into real compaction and rebuilds context from its stored model message",
  () =>
    withDatabase(async (path) => {
      await killed(path, "crash-tool", "tool-started");
      expectOutcome(await finished(path, "compact-recovered"), "completed");
      expect(await readFile(path + ".summary", "utf8")).toBe("paired\n");
      const fixture = createNativeSqliteOwnerFixture(path);
      try {
        const { id } = decodeSessionRow(
          fixture.owner.sql.exec("SELECT id FROM sessions").one(),
        );
        const rows = woodstock.readSelectedPath(fixture.owner, {
          sessionId: id,
        });
        const compaction = rows.find(
          ({ entry }) => entry.kind === "compaction",
        );
        if (compaction?.entry.kind !== "compaction")
          throw new Error("expected a compaction");
        expect(JSON.stringify(compaction.entry.model[0])).toContain(
          "<summary>",
        );
        expect(woodstock.buildSessionContext(rows)[0]).toBe(
          compaction.entry.model[0],
        );
      } finally {
        fixture.close();
      }
    }),
  30_000,
);

for (const boundary of ["abnormal", "retry-abnormal"]) {
  it(
    `settles a known ${boundary} failure without reopening inference`,
    () =>
      withDatabase(async (path) => {
        await killed(path, `crash-${boundary}`, "terminal-saved");
        const snapshot = await finished(path);
        expectOutcome(snapshot, "failed");
        expect(snapshot.messages.map(({ value }) => value.role)).toEqual(
          boundary === "abnormal" ? ["user"] : ["user", "assistant"],
        );
      }),
    30_000,
  );
}

it(
  "records exhaustion after an earlier compaction attempt terminal",
  () =>
    withDatabase(async (path) => {
      await killed(path, "crash-summary", "model-started");
      for (let recovery = 0; recovery < 2; recovery += 1)
        await killed(path, "crash-summary-resume", "model-started");
      const requests = (await readFile(path + ".summary-requests", "utf8"))
        .trim()
        .split("\n");
      expect(requests).toHaveLength(3);
      expect(new Set(requests).size).toBe(1);
      const snapshot = await finished(path);
      expect(snapshot.terminals.at(-1)).toMatchObject({
        outcome: "interrupted",
        diagnostic: "Restart recovery budget exhausted (2 recoveries)",
      });
    }),
  60_000,
);

it(
  "places a summary pinned before a crash without paying for a second one",
  () =>
    withDatabase(async (path) => {
      await killed(path, "crash-pinned", "summary-pinned");
      const snapshot = await finished(path, "finish-pinned");
      expectVerifiedAnswer(snapshot);
      // One request after the restart: the answer. A second summary call
      // would have been a second request.
      expect(await readFile(path + ".requests", "utf8")).toBe("request\n");
      const fixture = createNativeSqliteOwnerFixture(path);
      try {
        const { id } = decodeSessionRow(
          fixture.owner.sql.exec("SELECT id FROM sessions").one(),
        );
        const kinds = woodstock
          .readSelectedPath(fixture.owner, { sessionId: id })
          .map(({ entry }) => entry.kind);
        expect(
          kinds.filter((kind) => kind === "compaction_checkpoint"),
        ).toHaveLength(1);
        expect(kinds.filter((kind) => kind === "compaction")).toHaveLength(1);
        expect(kinds.indexOf("compaction")).toBeGreaterThan(
          kinds.indexOf("compaction_checkpoint"),
        );
      } finally {
        fixture.close();
      }
    }),
  60_000,
);

it(
  "repeats the pinned summary range and model after a crash despite changed budgets",
  () =>
    withDatabase(async (path) => {
      await killed(path, "crash-summary", "model-started");
      const fixture = createNativeSqliteOwnerFixture(path);
      try {
        const rows = woodstock.readSelectedPath(fixture.owner, {
          sessionId: "restart",
        });
        expect(
          rows.filter(({ entry }) => entry.kind === "compaction_selection"),
        ).toHaveLength(1);
        expect(
          rows.some(({ entry }) => entry.kind === "compaction_checkpoint"),
        ).toBe(false);
      } finally {
        fixture.close();
      }
      expectVerifiedAnswer(await finished(path, "finish-summary"));
      const requests = (await readFile(path + ".summary-requests", "utf8"))
        .trim()
        .split("\n");
      expect(requests).toHaveLength(2);
      expect(requests[1]).toBe(requests[0]);
    }),
  60_000,
);

it(
  "settles an unavailable pinned model once and reselects compaction with the current model",
  () =>
    withDatabase(async (path) => {
      await killed(path, "crash-summary", "model-started");
      expectVerifiedAnswer(await finished(path, "unavailable-summary"));
      const acquisitions = (await readFile(path + ".acquisitions", "utf8"))
        .trim()
        .split("\n");
      expect(acquisitions).toHaveLength(2);
      expect(acquisitions[0]).toContain('"modelId":"faux-1"');
      expect(acquisitions[1]).toBe("null");
      const fixture = createNativeSqliteOwnerFixture(path);
      try {
        const rows = woodstock.readSelectedPath(fixture.owner, {
          sessionId: "restart",
        });
        const notices = rows.filter(
          ({ entry }) => entry.kind === "compaction_notice",
        );
        expect(notices.map(({ entry }) => entry)).toEqual([
          expect.objectContaining({
            result: "failed",
            diagnostic:
              "Pinned model no longer exists; the next compaction will select again",
          }),
        ]);
        const selections = rows.filter(
          ({ entry }) => entry.kind === "compaction_selection",
        );
        expect(selections.map(({ entry }) => entry)).toMatchObject([
          { model: { modelId: "faux-1" } },
          { model: { modelId: "replacement" } },
        ]);
        expect(woodstock.unsettledCompactionCheckpoint(rows)).toBeUndefined();
        expect(rows.some(({ entry }) => entry.kind === "compaction")).toBe(
          true,
        );
      } finally {
        fixture.close();
      }
      await finished(path, "unavailable-summary");
      expect(
        (await readFile(path + ".acquisitions", "utf8")).trim().split("\n"),
      ).toHaveLength(2);
    }),
  60_000,
);

it(
  "preserves the credential cause when pinned and current model acquisition fail",
  () =>
    withDatabase(async (path) => {
      await killed(path, "crash-summary", "model-started");
      const snapshot = await finished(path, "credentials-summary");
      expectOutcome(snapshot, "failed");
      expect(snapshot.terminals.at(-1)).toMatchObject({
        diagnostic: "model:rejected: Could not read your saved sign-in",
      });
      const fixture = createNativeSqliteOwnerFixture(path);
      try {
        const rows = woodstock.readSelectedPath(fixture.owner, {
          sessionId: "restart",
        });
        const notices = rows.filter(
          ({ entry }) => entry.kind === "compaction_notice",
        );
        expect(notices.map(({ entry }) => entry)).toEqual([
          expect.objectContaining({
            result: "failed",
            diagnostic:
              "Could not read your saved sign-in; the next compaction will select again",
          }),
        ]);
        expect(woodstock.unsettledCompactionCheckpoint(rows)).toBeUndefined();
      } finally {
        fixture.close();
      }
      expect(
        (await readFile(path + ".acquisitions", "utf8")).trim().split("\n"),
      ).toHaveLength(2);
    }),
  60_000,
);
