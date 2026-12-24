import {
  contentText,
  createAssistantMessageEventStream,
} from "@earendil-works/pi-ai";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import type { MuleStreamFunction } from "@fungi.computer/mule/effect";
import { fauxModel } from "@fungi.computer/mule/testing";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import { afterEach, expect, it } from "vitest";
import { Shiitake } from "../src/index.js";
import { compactSession } from "../src/internal/compaction/session-compaction.js";
import { DEFAULT_COMPACTION_SETTINGS } from "../src/internal/compaction/utils.js";
import {
  bindSessionRedaction,
  loadSessionRedaction,
} from "../src/internal/redaction.js";
import {
  buildSessionContext,
  readSelectedPath,
} from "../src/internal/woodstock/session-store.js";
import { requestMessages } from "./fixtures/model-context.js";
import {
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
} from "./fixtures/native-sqlite-owner.fixture.js";

const sessionId = "parts";
const limitBytes = 60_000;
const fixtures: ReturnType<typeof createNativeSqliteOwnerFixture>[] = [];
afterEach(() => {
  for (const fixture of fixtures.splice(0)) fixture.close();
});

/** A stored chat of these prompts, each named so a request shows what it holds. */
async function chat(prompts: readonly string[]) {
  const fixture = createNativeSqliteOwnerFixture();
  fixtures.push(fixture);
  const runtime = createCompatibilityRuntimeHost();
  // The chat itself never needs shortening while it is being written.
  const faux = fauxModel(
    prompts.map(() => fauxAssistantMessage("ok")),
    { models: [{ id: "faux-1", contextWindow: 10_000_000 }] },
  );
  const agent = await Shiitake.make({
    store: fixture.owner,
    runtime: runtime.runtime,
    extensions: { roster: [], grants: [] },
    instructions: {
      load: () => Promise.resolve({ revision: "parts-v1", text: "Answer." }),
    },
    model: {
      acquire: () =>
        Promise.resolve({
          model: faux.model,
          retryable: () => false,
          stream: (model, context, options) =>
            faux.stream(model, context, options),
          release: () => Promise.resolve(),
        }),
    },
  });
  for (const [index, text] of prompts.entries()) {
    await agent.session(sessionId).command({
      type: "prompt",
      requestId: `prompt-${String(index)}`,
      delivery: "followUp",
      text: `message-${String.fromCharCode(97 + index)} ${text}`,
    });
    await runtime.runNext();
  }
  await agent.close();
  const read = () => readSelectedPath(fixture.owner, { sessionId });

  /** What each request the model accepted held; a longer one is refused free. */
  const paid: string[] = [];
  const shorten = async (
    workId: string,
    answer: (names: string) => "answer" | "hang" | "fail",
  ) => {
    let hang: () => void = () => undefined;
    const hung = new Promise<void>((resolve) => {
      hang = resolve;
    });
    const stream: MuleStreamFunction = (_model, context) => {
      const events = createAssistantMessageEventStream();
      const prompt = contentText(
        requestMessages(context)[0]?.content ?? "",
        "",
      );
      const error = (errorMessage: string) => {
        events.push({
          type: "error",
          reason: "error",
          error: fauxAssistantMessage("", {
            stopReason: "error",
            errorMessage,
          }),
        });
      };
      if (JSON.stringify(context).length > limitBytes) {
        error("This chat exceeds the context window of this model.");
        return events;
      }
      const names = [...prompt.matchAll(/message-([a-z])/gu)]
        .map(([, name]) => name)
        .join("");
      paid.push(names);
      const outcome = answer(names);
      if (outcome === "hang") hang();
      else if (outcome === "fail") error("refused for good");
      else {
        const answered = fauxAssistantMessage(`summary through ${names}`);
        events.push({
          type: "done",
          reason: "stop",
          message: {
            ...answered,
            usage: { ...answered.usage, output: 10, totalTokens: 10 },
          },
        });
      }
      return events;
    };
    const fiber = Effect.runFork(
      compactSession({
        store: fixture.owner,
        sessionId,
        workId,
        model: { ...faux.model, contextWindow: 200_000 },
        stream,
        settings: { ...DEFAULT_COMPACTION_SETTINGS, keepRecentTokens: 3 },
        path: read(),
      }),
    );
    const ended = await Promise.race([
      Effect.runPromise(Fiber.await(fiber)).then((exit) => exit._tag),
      // The pass ends here, as an alarm's end or a restart would end it.
      hung.then(() => "cut" as const),
    ]);
    if (ended === "cut") await Effect.runPromise(Fiber.interrupt(fiber));
    return ended;
  };
  return { owner: fixture.owner, read, paid, shorten };
}

const long = "x".repeat(25_000);

it("goes on from its finished parts when the pass keeps ending", async () => {
  const { read, paid, shorten } = await chat([
    ...Array.from({ length: 8 }, () => long),
    "recent",
  ]);
  // The first two parts are each cut off once before they are answered.
  const cut = [0, 2];
  const cutOnce = () => (cut.includes(paid.length - 1) ? "hang" : "answer");
  let passes = 0;
  while ((await shorten("work", cutOnce)) === "cut") passes += 1;

  // Only the cut requests repeat: an answered part is never asked again.
  const parts = paid.filter((_, index) => !cut.includes(index));
  expect(parts.join("")).toBe("abcdefgh");
  expect(paid.slice(0, 4)).toEqual([parts[0], parts[0], parts[1], parts[1]]);
  expect(passes).toBe(cut.length);
  const compaction = read().find(({ entry }) => entry.kind === "compaction");
  // The fixture reports ten output tokens for each answered part.
  expect(compaction?.entry).toMatchObject({
    data: { usage: { output: 10 * parts.length } },
  });
  const context = buildSessionContext(read());
  expect(JSON.stringify(context[0])).toContain(
    `summary through ${String(parts.at(-1))}`,
  );
});

it("stops for good after a fixed number of requests, however often it restarts", async () => {
  const { read, paid, shorten } = await chat([long, "recent"]);
  let passes = 0;
  while ((await shorten("work", () => "hang")) === "cut") {
    passes += 1;
    if (passes > 40) throw new Error("shortening has no end");
  }
  expect(paid).toHaveLength(3);
  const notice = read().at(-1)?.entry;
  expect(notice).toMatchObject({ kind: "compaction_notice", result: "failed" });
  expect(JSON.stringify(notice)).toContain("could not be shortened in 3 tries");
});

it("ends a retried request as its recorded result did", async () => {
  const { read, paid, shorten } = await chat([long, "recent"]);
  expect(await shorten("work", () => "fail")).toBe("Failure");
  const requests = paid.length;
  expect(read().at(-1)?.entry).toMatchObject({
    kind: "compaction_notice",
    result: "failed",
  });

  // The process ended before the work settled, so the same work runs again.
  expect(await shorten("work", () => "answer")).toBe("Failure");
  expect(paid).toHaveLength(requests);

  expect(await shorten("later", () => "answer")).toBe("Success");
  expect(await shorten("later", () => "fail")).toBe("Success");
});

it("cuts one message that is too long for the summary and keeps it whole in the chat", async () => {
  // Each quote mark takes two bytes in a request, so this is over the limit alone.
  const quotes = '"'.repeat(40_000);
  const { read, paid, shorten } = await chat([long, long, quotes, "recent"]);
  expect(await shorten("work", () => "answer")).toBe("Success");
  expect(paid.join("")).toBe("abc");
  expect(JSON.stringify(read())).toContain(JSON.stringify(quotes).slice(1, -1));
});

it("does not pay again for the parts of a shortening that failed", async () => {
  const { paid, shorten } = await chat([long, long, long, long, "recent"]);
  await shorten("first", (names) => (names === "cd" ? "fail" : "answer"));
  expect(paid).toEqual(["ab", "cd"]);
  expect(await shorten("second", () => "answer")).toBe("Success");
  expect(paid).toEqual(["ab", "cd", "cd"]);
});

it("counts only requests that came to nothing, not finished parts", async () => {
  // Twenty prompts, one to a request, all in one shortening.
  const { paid, shorten } = await chat([
    ...Array.from({ length: 20 }, () => "x".repeat(50_000)),
    "recent",
  ]);
  expect(await shorten("work", () => "answer")).toBe("Success");
  expect(paid.join("")).toBe("abcdefghijklmnopqrst");
});

it("stores a finished part only after the Vault matcher has redacted it", async () => {
  const { owner, read, paid, shorten } = await chat([
    ...Array.from({ length: 4 }, () => long),
    "recent",
  ]);
  // The faux model names the messages it read, so this stands for a secret.
  const redact = (text: string) =>
    Promise.resolve({
      status: "redacted" as const,
      text: text.replaceAll("summary through ab", "***"),
    });
  bindSessionRedaction(
    owner,
    Effect.succeed({
      contains: (text) => Promise.resolve(text.includes("summary through ab")),
      redact,
      stream: () => ({
        write: redact,
        finish: () => redact(""),
      }),
    }),
  );
  await Effect.runPromise(loadSessionRedaction(owner));
  expect(
    await shorten("work", () => (paid.length === 1 ? "answer" : "hang")),
  ).toBe("cut");

  const stored = JSON.stringify(
    read().filter(({ entry }) => entry.kind === "compaction_selection"),
  );
  expect(stored).toContain('"summary":"***"');
  expect(stored).not.toContain("summary through ab");
});
