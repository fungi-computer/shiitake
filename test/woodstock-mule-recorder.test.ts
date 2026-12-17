import { idleActivity, runningActivity } from "./fixtures/client.fixture.js";
import type { AssistantMessage, MuleEvent } from "@fungi.computer/mule/effect";
import * as Effect from "effect/Effect";
import { expect, it } from "vitest";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";

import { readClientSnapshot } from "../src/internal/woodstock/client-projection.js";
import {
  openMuleRecorder,
  loadAcceptedRun,
  prepareWoodstockSchema,
  recordLiveRetryEvent,
  toLiveRetryEvent,
} from "../src/internal/woodstock/index.js";
import { readProcessProgress } from "../src/internal/woodstock/progress.js";
import { readSelectedPath } from "../src/internal/woodstock/session-store.js";
import { admitStoredCommand } from "./fixtures/admission-door.fixture.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";

const model = { provider: "anthropic", id: "requested-alias" };

const digest = "a".repeat(64);
const contract = {
  core: digest,
  extensions: [],
} as const;
const run = { kind: "run", value: "recorder-run", parent: undefined } as const;
const turn = { kind: "turn", value: "recorder-turn", parent: run } as const;
const message = {
  kind: "message",
  value: "recorder-message",
  parent: turn,
} as const;

it("retains the store rejection behind a failed Mule recording", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    Effect.runSync(prepareWoodstockSchema(fixture.owner));
    const accepted = admitStoredCommand(
      fixture.owner,
      "recorder-failed",
      {
        requestId: "recorder-failed-request",
        delivery: "followUp",
        type: "prompt",
        text: "private session content",
      },
      { contract, enqueue: () => undefined },
    ).accepted;
    const nativeFailure = new Error("SQLITE_BUSY");
    const owner = {
      ...fixture.owner,
      transactionSync: <A>(operation: () => A): A => {
        void operation;
        throw nativeFailure;
      },
    };
    const result = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const record = yield* openMuleRecorder(
            owner,
            accepted,
            contract,
            model,
          );
          return yield* Effect.match(record({ type: "run_start", run }), {
            onFailure: (error) => error,
            onSuccess: () => undefined,
          });
        }),
      ),
    );
    expect(result).toMatchObject({
      _tag: "MuleError",
      phase: "listener",
      cause: { boundary: "store", cause: "rejected" },
    });
    if (!(result?.cause instanceof ShiitakeError))
      throw new Error("Expected the store failure as the Mule cause");
    expect(result.cause.underlying).toBe(nativeFailure);
  } finally {
    fixture.close();
  }
});

function assistant(text: string, stopReason: "pending" | "stop") {
  return {
    role: "assistant",
    content: [{ type: "text", text, textSignature: "signed-text" }],
    api: "anthropic-messages",
    provider: "anthropic",
    model: "claude-test",
    responseId: "response-recorder",
    usage: {
      input: 4,
      output: 2,
      cacheRead: 1,
      cacheWrite: 0,
      totalTokens: 7,
      cost: {
        input: 0.01,
        output: 0.02,
        cacheRead: 0.001,
        cacheWrite: 0,
        total: 0.031,
        // Pi 1.5.2 calculateCost stamps this on every response.
        totalFromProvider: false,
      },
    },
    stopReason,
    timestamp: 2,
  } satisfies AssistantMessage;
}

it("records one Mule run as exact durable messages plus bounded live progress", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    Effect.runSync(prepareWoodstockSchema(fixture.owner));
    const sessionId = "retained-mule-recorder";
    const accepted = admitStoredCommand(
      fixture.owner,
      sessionId,
      {
        requestId: "recorder-request",
        delivery: "followUp",

        type: "prompt",
        text: "first question",
      },
      {
        contract,
        enqueue: () => undefined,
      },
    ).accepted;
    const partial = assistant("partial answer", "pending");
    const completed = assistant("first answer", "stop");

    await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          yield* loadAcceptedRun(fixture.owner, {
            sessionId,
            commandFactId: accepted.commandId,
          });
          const record = yield* openMuleRecorder(
            fixture.owner,
            accepted,
            contract,
            model,
          );
          const events: readonly MuleEvent[] = [
            { type: "run_start", run },
            { type: "turn_start", run, turn },
            {
              type: "message_start",
              run,
              turn,
              message,
              value: partial,
            },
            {
              type: "message_update",
              run,
              turn,
              message,
              value: partial,
              event: {
                type: "text_delta",
                contentIndex: 0,
                delta: "partial answer",
                partial,
              },
            },
          ];
          yield* Effect.forEach(events, (event) => record(event), {
            discard: true,
          });

          expect(readProcessProgress(fixture.owner, sessionId)?.text).toBe(
            "partial answer",
          );
          const liveProgress = readProcessProgress(fixture.owner, sessionId);
          expect(
            readClientSnapshot(
              fixture.owner,
              sessionId,
              { limit: 200 },
              {
                facts: runningActivity,
                toolOutput: [],
                readProgress: () => liveProgress,
              },
            ),
          ).toMatchObject({
            messages: [{ value: { role: "user", content: "first question" } }],
            activity: { queue: { state: "running" } },
          });

          yield* record({
            type: "message_end",
            run,
            turn,
            message,
            value: completed,
          });
          yield* record({
            type: "run_end",
            run,
            terminal: {
              kind: "terminal",
              value: "recorder-terminal",
              parent: run,
            },
            outcome: "completed",
          });

          const snapshot = readClientSnapshot(
            fixture.owner,
            sessionId,
            { limit: 200 },
            { facts: idleActivity, toolOutput: [], readProgress: () => null },
          );
          expect(snapshot.progress).toBeNull();
          expect(snapshot.activity.queue.state).toBe("idle");
          const messages = snapshot.messages.map(({ value }) => value);
          expect(messages).toHaveLength(2);
          expect(messages[0]).toMatchObject({
            role: "user",
            content: "first question",
          });
          expect(messages[0]?.timestamp).toEqual(expect.any(Number));
          expect(messages[1]).toEqual(completed);
          expect(
            readSelectedPath(fixture.owner, { sessionId }).map(
              ({ entry }) => entry.kind,
            ),
          ).toEqual([
            "command",
            "run_started",
            "turn_started",
            "message",
            "run_terminal",
          ]);
        }),
      ),
    );
  } finally {
    fixture.close();
  }
});

it.each(["retry_scheduled", "retry_finished"] as const)(
  "commits the failed assistant and %s together or neither",
  async (type) => {
    const fixture = createNativeSqliteOwnerFixture();
    try {
      Effect.runSync(prepareWoodstockSchema(fixture.owner));
      const sessionId = "atomic-retry";
      const accepted = admitStoredCommand(
        fixture.owner,
        sessionId,
        {
          requestId: "atomic-retry-command",
          delivery: "followUp",
          type: "prompt",
          text: "retry",
        },
        { contract, enqueue: () => undefined },
      ).accepted;
      const value: AssistantMessage = {
        ...assistant("failed", "stop"),
        stopReason: "error",
        errorMessage: "private provider error",
      };
      const retry =
        type === "retry_scheduled"
          ? {
              type,
              run,
              turn,
              attempt: 1,
              maxAttempts: 2,
              delayMs: 100,
              dueAt: 1234,
              errorMessage: "private provider error",
            }
          : {
              type,
              run,
              turn,
              attempt: 0,
              success: false,
              finalError: "private provider error",
            };
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            yield* loadAcceptedRun(fixture.owner, {
              sessionId,
              commandFactId: accepted.commandId,
            });
            const record = yield* openMuleRecorder(
              fixture.owner,
              accepted,
              contract,
              model,
            );
            yield* record({ type: "run_start", run });
            yield* record({ type: "turn_start", run, turn });
            yield* record({ type: "message_start", run, turn, message, value });
            fixture.owner.sql
              .exec(`CREATE TRIGGER refuse_retry BEFORE INSERT ON session_entries
          WHEN NEW.type = 'live_retry' BEGIN SELECT RAISE(ABORT, 'retry refused'); END`);
            const completed: MuleEvent = {
              type: "message_end",
              run,
              turn,
              message,
              value,
              retry,
            };
            const result = yield* Effect.result(record(completed));
            expect(result._tag).toBe("Failure");
            expect(
              readSelectedPath(fixture.owner, { sessionId }).map(
                ({ entry }) => entry.kind,
              ),
            ).toEqual(["command", "run_started", "turn_started"]);
            fixture.owner.sql.exec("DROP TRIGGER refuse_retry");
            yield* record(completed);
            yield* record(completed);
            yield* recordLiveRetryEvent(
              fixture.owner,
              accepted,
              toLiveRetryEvent(retry, model),
              turn,
            );
            const path = readSelectedPath(fixture.owner, { sessionId });
            expect(path.map(({ entry }) => entry.kind)).toEqual([
              "command",
              "run_started",
              "turn_started",
              "message",
              "live_retry",
            ]);
            expect(path.at(-2)?.entry).toMatchObject({
              kind: "message",
              value,
            });
            expect(path.at(-1)?.entry).toMatchObject({
              kind: "live_retry",
              event:
                type === "retry_scheduled"
                  ? {
                      type: "auto_retry_start",
                      attempt: 1,
                      maxAttempts: 2,
                      dueAt: 1234,
                    }
                  : { type: "auto_retry_end", attempt: 0, success: false },
            });
          }),
        ),
      );
    } finally {
      fixture.close();
    }
  },
);

it("records a retry's known supplier cause in plain words", () => {
  const scheduled = {
    type: "retry_scheduled" as const,
    run,
    turn,
    attempt: 1,
    maxAttempts: 3,
    delayMs: 100,
    dueAt: 1234,
    errorMessage: "private provider error",
  };
  const known = { kind: "upstream_error", status: 503 } as const;
  expect(toLiveRetryEvent({ ...scheduled, cause: known }, model)).toMatchObject(
    {
      errorMessage: "The model provider had an internal error (503).",
    },
  );
  // Without a typed cause the record keeps the run's identity, never prose.
  expect(toLiveRetryEvent(scheduled, model)).toMatchObject({
    errorMessage:
      "reason_unavailable: run=recorder-run; provider=anthropic; model=requested-alias",
  });
});
