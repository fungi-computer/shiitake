import {
  contentText,
  getSystemMessageText,
  type Context,
} from "@earendil-works/pi-ai";
import {
  fauxAssistantMessage,
  fauxToolCall,
} from "@earendil-works/pi-ai/providers/faux";
import { estimateContextTokens } from "@earendil-works/pi-ai/utils/estimate";
import { normalizeContext } from "@earendil-works/pi-ai/utils/transcript";
import { fauxModel } from "@fungi.computer/mule/testing";
import { directSandbox } from "@fungi.computer/mycelium/testing";
import { afterEach, expect, it } from "vitest";

import { Shiitake } from "../src/index.js";
import { SUMMARIZATION_SYSTEM_PROMPT } from "../src/internal/compaction/utils.js";
import { readSelectedPath } from "../src/internal/woodstock/session-store.js";
import {
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
  noExtensions,
} from "./fixtures/native-sqlite-owner.fixture.js";

// Every call reads and stores a long chat.

const fixtures: ReturnType<typeof createNativeSqliteOwnerFixture>[] = [];
afterEach(() => {
  for (const fixture of fixtures.splice(0)) fixture.close();
});

/** The Agent's window and the Hub's input limit, as the Hub's catalog has them. */
const luna = { window: 272_000, limit: 1_050_000 }; // and Sol
const kimi = { window: 316_000, limit: 316_000 };

/** What the Hub measures before it sends. */
const tokens = (context: Context) =>
  estimateContextTokens(normalizeContext(context)).tokens;

const isSummary = ({ messages: [first] }: Context) =>
  first?.role === "system" &&
  getSystemMessageText(first) === SUMMARIZATION_SYSTEM_PROMPT;

const task = "Move every invoice to the new ledger (task 7391).";
/** Findable at both ends, so a cut result is not taken for a whole one. */
const numbered = (step: number, characters: number) =>
  `result ${String(step)} starts ${"y".repeat(characters)} result ${String(step)} ends`;

/** The thinking of one step, as OpenAI returns it: a signed, opaque item. */
const thinking = (step: number) => ({
  type: "thinking" as const,
  thinking: `thought ${String(step)}`,
  thinkingSignature: `signed ${String(step)}`,
});
/** The steps whose thinking a request sends back, whole and beside its call. */
const thinkingSteps = ({ messages }: Context) =>
  messages.flatMap((message) => {
    if (message.role !== "assistant") return [];
    const [thought, call] = message.content;
    const step = Number(
      thought?.type === "thinking" && thought.thinking.split(" ")[1],
    );
    expect(thought).toEqual(thinking(step));
    expect(call).toMatchObject({ type: "toolCall" });
    return [step];
  });

/**
 * What a summary keeps of its request: the task and the results it can really
 * read there. What never reached the summariser is lost for the job.
 */
function summaryOf(request: string): string {
  const results = new Set(request.match(/result \d+ starts/gu));
  return [request.includes(task) ? task : "(no task)", ...results].join("\n");
}

/** One message whose model calls a tool `steps` times, behind a refusing host. */
async function longJob(options: {
  window: number;
  steps: number;
  characters: number;
  refuses: (context: Context, answers: number) => boolean;
  /** Each summary breaks off at the model's output limit. */
  cutOff?: boolean;
  /** The summary that comes back without text, after a normal stop. */
  empty?: number;
  /** Summaries break off and come back longer than the chat, in turns. */
  useless?: boolean;
  /**
   * What the Team's credit covers beside nothing else: `one` call at a time,
   * or no summary at all.
   */
  credit?: "one" | "no summary";
}) {
  const fixture = createNativeSqliteOwnerFixture();
  fixtures.push(fixture);
  const runtime = createCompatibilityRuntimeHost();
  const seen = { answers: 0, refusals: 0, summaries: 0, notSent: 0 };
  /** A summary that holds the credit, until a call was refused for it. */
  let holding: (() => void) | undefined;
  const refuse = (errorMessage: "credit_on_hold" | "credit_short") => {
    seen.notSent += 1;
    return fauxAssistantMessage("", { stopReason: "error", errorMessage });
  };
  /** What the model could no longer know when it was asked for a step. */
  const lost: string[] = [];
  /** The steps whose thinking the latest request sent back. */
  let thought: number[] = [];
  /** The output limit each summary was asked for with. */
  const summaryLimits: (number | undefined)[] = [];
  let lastSummary: string | undefined;
  const faux = fauxModel([], {
    models: [
      { id: "faux-1", contextWindow: options.window, maxTokens: 128_000 },
    ],
  });
  faux.setResponses(
    Array.from({ length: 1_000 }, () => async (context: Context) => {
      const request = context.messages
        .flatMap((message) =>
          message.role === "user" || message.role === "toolResult"
            ? [contentText(message.content)]
            : [],
        )
        .join("\n");
      if (isSummary(context)) {
        if (options.credit === "no summary") return refuse("credit_short");
        if (options.credit === "one")
          await new Promise<void>((resolve) => {
            holding = resolve;
            // A summary that blocks the job has no call beside it.
            setTimeout(resolve, 200);
          });
        holding = undefined;
        seen.summaries += 1;
        expect(request).not.toContain("thought");
        if (
          options.cutOff !== true &&
          options.useless !== true &&
          lastSummary !== undefined &&
          !request.includes(lastSummary)
        )
          lost.push(`summary ${String(seen.summaries - 1)}`);
        if (seen.summaries === options.empty)
          return fauxAssistantMessage([
            { type: "thinking", thinking: "nothing to add" },
            { type: "text", text: " \n" },
          ]);
        lastSummary = summaryOf(request);
        if (options.useless === true && seen.summaries % 2 === 0)
          return fauxAssistantMessage(
            `${lastSummary}\n${"z".repeat(6 * options.window)}`,
          );
        return options.cutOff === true || options.useless === true
          ? fauxAssistantMessage("half a sum", { stopReason: "length" })
          : fauxAssistantMessage(lastSummary);
      }
      if (holding !== undefined) {
        // It ends a little after the refusal, as a real one does.
        setTimeout(holding, 5);
        return refuse("credit_on_hold");
      }
      if (options.refuses(context, seen.answers)) {
        seen.refusals += 1;
        return fauxAssistantMessage("", {
          stopReason: "error",
          errorMessage: "This chat exceeds the context window of this model.",
        });
      }
      if (request.includes("half a sum")) lost.push("a whole summary");
      thought = thinkingSteps(context);
      // From the first step that was kept to the last one, without a gap.
      expect(thought).toEqual(
        Array.from(
          { length: thought.length },
          (_, index) => seen.answers - thought.length + index,
        ),
      );
      if (!request.includes(task)) lost.push(`task at ${String(seen.answers)}`);
      for (let step = 0; step < seen.answers; step += 1)
        if (!request.includes(`result ${String(step)} starts`))
          lost.push(`result ${String(step)} at ${String(seen.answers)}`);
      const last = seen.answers - 1;
      if (last >= 0 && !request.includes(numbered(last, options.characters)))
        lost.push(`whole last result at ${String(seen.answers)}`);
      seen.answers += 1;
      return seen.answers > options.steps
        ? fauxAssistantMessage("final answer")
        : fauxAssistantMessage(
            [
              thinking(seen.answers - 1),
              fauxToolCall("execute", { code: "big()" }),
            ],
            { stopReason: "toolUse" },
          );
    }),
  );
  let step = 0;
  const agent = await Shiitake.make({
    store: fixture.owner,
    runtime: runtime.runtime,
    extensions: noExtensions,
    instructions: {
      load: () => Promise.resolve({ revision: "long-job-v1", text: "Answer." }),
    },
    model: {
      acquire: () =>
        Promise.resolve({
          model: faux.model,
          retryable: () => false,
          notSent: ({ errorMessage }) =>
            errorMessage === "credit_on_hold" || errorMessage === "credit_short"
              ? errorMessage
              : undefined,
          stream: (model, context, streamOptions) => {
            if (isSummary(context))
              summaryLimits.push(streamOptions?.maxTokens);
            return faux.stream(model, context, streamOptions);
          },
          release: () => Promise.resolve(),
        }),
    },
    tools: {
      sandbox: directSandbox(() =>
        Promise.resolve(numbered(step++, options.characters)),
      ),
    },
  });
  const session = agent.session("long-job");
  await session.command({
    type: "prompt",
    requestId: "job",
    text: task,
    delivery: "followUp",
  });
  while (runtime.snapshot().state === "pending") await runtime.runNext();
  const ended = (await session.read()).terminals.at(-1);
  const notices = readSelectedPath(fixture.owner, { sessionId: "long-job" })
    .map(({ entry }) => entry)
    .filter((entry) => entry.kind === "compaction_notice");
  await agent.close();
  return {
    ...seen,
    thought,
    lost,
    notices,
    said: notices.map((notice) =>
      "diagnostic" in notice ? notice.diagnostic : notice.result,
    ),
    summaryLimits: [...new Set(summaryLimits)],
    outcome: ended?.outcome,
    diagnostic: ended?.diagnostic,
  };
}

it.each([
  { name: "Luna and Sol", ...luna },
  { name: "Kimi K3", ...kimi },
])(
  "finishes a job of 30 tool calls on $name and never loses its task or results",
  async ({ window, limit }) => {
    const job = await longJob({
      window,
      steps: 30,
      characters: 130_000,
      refuses: (context) => tokens(context) > limit,
    });
    expect(job).toMatchObject({ outcome: "completed", answers: 31 });
    expect(job.lost).toEqual([]);
    // Pi shortens in time: the host never has to refuse.
    expect(job.refusals).toBe(0);
    expect(job.summaries).toBeGreaterThanOrEqual(2);
    // The model's own limit, as Pi asks for: thinking counts as output too.
    expect(job.summaryLimits).toEqual([128_000]);
  },
);

// Pi replays thinking with the messages it keeps (transform-messages.ts:127-138)
// and leaves it out of what it summarises (compaction/utils.ts:115).
it("sends thinking back whole until a shortening drops its step", async () => {
  const options = {
    ...luna,
    characters: 40_000,
    refuses: (context: Context) => tokens(context) > luna.limit,
  };
  const short = await longJob({ ...options, steps: 5 });
  expect(short).toMatchObject({ summaries: 0, thought: [0, 1, 2, 3, 4] });
  const long = await longJob({ ...options, steps: 40 });
  expect(long.summaries).toBeGreaterThan(0);
  expect(long.thought.at(-1)).toBe(39);
  expect(long.thought[0]).toBeGreaterThan(0);
});

/** Windows of every size, each with results that fill it a few at a time. */
const sizes = [
  { window: 32_000, characters: 8_000, steps: 30, fewest: 10 },
  { window: 40_000, characters: 12_000, steps: 30, fewest: 4 },
  { window: 100_000, characters: 60_000, steps: 30, fewest: 4 },
  { window: luna.window, characters: 250_000, steps: 18, fewest: 4 },
];

it.each(sizes)(
  "shortens one message as often as it needs, not three times in all, in a window of $window",
  async ({ window, characters, steps, fewest }) => {
    const job = await longJob({
      window,
      steps,
      characters,
      refuses: (context) => tokens(context) > window,
    });
    expect(job).toMatchObject({ outcome: "completed", answers: steps + 1 });
    // A useful shortening resets this message's failed-attempt count.
    expect(job.summaries).toBeGreaterThanOrEqual(fewest);
    expect(job.lost).toEqual([]);
    expect(job.said).toEqual([]);
  },
);

it("waits for its own summary when the credit covers one call at a time", async () => {
  const job = await longJob({
    ...luna,
    steps: 25,
    characters: 60_000,
    refuses: (context) => tokens(context) > luna.limit,
    credit: "one",
  });
  expect(job).toMatchObject({ outcome: "completed", answers: 26 });
  expect(job.lost).toEqual([]);
  // Refused beside a summary, and only once for each.
  expect(job.notSent).toBeGreaterThan(0);
  expect(job.notSent).toBeLessThanOrEqual(job.summaries);
});

it("goes on, and says how, when the credit does not cover a summary", async () => {
  const job = await longJob({
    ...luna,
    steps: 20,
    characters: 90_000,
    refuses: (context) => tokens(context) > luna.limit,
    credit: "no summary",
  });
  expect(job).toMatchObject({ outcome: "completed", answers: 21 });
  // Nothing was sent, so this does not use up the message's three.
  expect(job.notSent).toBeGreaterThan(3);
  expect(job.notices.at(-1)).toMatchObject({
    result: "failed",
    diagnostic:
      "The credit that is left does not cover shortening this chat. Nothing was charged for it. Add credit, switch to a cheaper model, or start a new chat.",
  });
});

const cutOffNotice: unknown = expect.stringContaining(
  "the summary is incomplete",
);
const goesOn =
  "This chat could not be shortened in 3 tries. The Agent goes on, but answers cost more as the chat grows. Send a message to try again, or start a new chat.";

it("never goes on from a summary that was cut off", async () => {
  const job = await longJob({
    ...luna,
    steps: 12,
    characters: 90_000,
    refuses: (context) => tokens(context) > luna.limit,
    cutOff: true,
  });
  expect(job).toMatchObject({ outcome: "completed", answers: 13 });
  // Each was paid for, so the message stops asking after the third.
  expect(job.summaries).toBe(3);
  expect(job.lost).toEqual([]);
  expect(job.said).toEqual([cutOffNotice, cutOffNotice, cutOffNotice, goesOn]);
});

it("never replaces an earlier summary with an empty one", async () => {
  const job = await longJob({
    ...luna,
    steps: 20,
    characters: 130_000,
    refuses: (context) => tokens(context) > luna.limit,
    empty: 2,
  });
  expect(job).toMatchObject({ outcome: "completed", answers: 21, lost: [] });
  expect(job.summaries).toBeGreaterThan(2);
  expect(job.notices).toMatchObject([{ result: "failed" }]);
  expect(job.said[0]).toContain("no text");
});

it.each(sizes)(
  "does not take a summary that made the chat no shorter for a good one, in a window of $window",
  async ({ window, characters }) => {
    const job = await longJob({
      window,
      steps: 20,
      characters,
      refuses: () => false,
      useless: true,
    });
    // Broken off, longer than the chat, broken off: each was paid for nothing.
    // A new shortening inherits this same message's earlier failed attempts.
    expect(job.summaries).toBe(3);
    expect(job).toMatchObject({ outcome: "completed", answers: 21 });
    expect(job.said).toEqual([cutOffNotice, cutOffNotice, goesOn]);
  },
);

it("gives up on a model that refuses every request, after one shortening", async () => {
  const job = await longJob({
    ...luna,
    // Words alone shorten only a chat near the window the catalogue states.
    window: 180_000,
    steps: 100,
    characters: 40_000,
    refuses: (_context, answers) => answers >= 10,
  });
  expect(job).toMatchObject({ outcome: "failed", refusals: 2, summaries: 1 });
  expect(job.diagnostic).toContain("shortening it was not enough");
});

// The model answers after each shortening, but refuses again right after, with
// a chat that is already as short as it gets.
it("stops when every answer is followed by a refusal and shortening no longer helps", async () => {
  let refused = false;
  const job = await longJob({
    ...luna,
    steps: 30,
    characters: 40_000,
    refuses: (_context, answers) => {
      refused = answers >= 10 && !refused;
      return refused;
    },
  });
  expect(job.outcome).toBe("failed");
  expect(job.summaries).toBeLessThanOrEqual(6);
  // It does not go on, and its own failure says why.
  expect(job.said).not.toContain(goesOn);
});

it.each([
  { name: "Luna", ...luna },
  { name: "Kimi K3", ...kimi },
])(
  "goes on with results as large as a tool may return on $name",
  async ({ window, limit }) => {
    const job = await longJob({
      window,
      steps: 12,
      // A tool call may return 256 KiB; four of these fill the window.
      characters: 250_000,
      refuses: (context) => tokens(context) > limit,
    });
    expect(job).toMatchObject({ outcome: "completed", answers: 13 });
    expect(job.lost).toEqual([]);
    expect(job.summaries).toBeGreaterThanOrEqual(2);
  },
);
