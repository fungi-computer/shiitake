import { contentText } from "@earendil-works/pi-ai";
import { directSandbox } from "@fungi.computer/mycelium/testing";
import {
  fauxAssistantMessage,
  fauxToolCall,
} from "@earendil-works/pi-ai/providers/faux";
import { fauxModel } from "@fungi.computer/mule/testing";
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { makeCloudflareShiitake } from "../src/cloudflare.js";
import { readSelectedPath } from "../src/internal/woodstock/session-store.js";
import { turnLeases } from "../src/internal/woodstock/index.js";
import { cloudflareStorageFixture } from "./fixtures/cloudflare-storage.fixture.js";
import { requestMessages } from "./fixtures/model-context.js";
import {
  createNativeSqliteOwnerFixture,
  noExtensions,
} from "./fixtures/native-sqlite-owner.fixture.js";

const fixtures: ReturnType<typeof createNativeSqliteOwnerFixture>[] = [];
// A shortening counts its request, loads this module and only then sends. Fake
// time does not wait for a real load: on a full machine the first pass ended
// before it sent, and the test saw two requests instead of three.
beforeAll(() => import("@earendil-works/pi-ai/api/simple-options"));
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  for (const fixture of fixtures.splice(0)) fixture.close();
});

const sessionId = "automatic";
const stopped = "could not be shortened in 3 tries";

type Reply = ReturnType<typeof fauxAssistantMessage>;
/** Real admitted work, with catalogue changes and provider checkpoints under test control. */
async function outgrownChat(
  script: {
    summaryReply?: (paid: number) => Reply | Promise<Reply>;
    answerReply?: () => Reply | Promise<Reply>;
    toolReply?: () => string | Promise<string>;
  } = {},
) {
  const fixture = createNativeSqliteOwnerFixture();
  fixtures.push(fixture);
  vi.spyOn(console, "log").mockImplementation(() => undefined);
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  const state = {
    limitBytes: Infinity,
    contextWindow: 1_050_000,
    summaries: "hang",
    paid: 0,
  };
  const faux = fauxModel([], {
    models: [{ id: "faux-1", contextWindow: 1_050_000, maxTokens: 128_000 }],
  });
  faux.setResponses(
    Array.from({ length: 400 }, () => async (context) => {
      const prompt = contentText(
        requestMessages(context)[0]?.content ?? "",
        "",
      );
      if (JSON.stringify(context.messages).length > state.limitBytes)
        return fauxAssistantMessage("", {
          stopReason: "error",
          errorMessage: "This chat exceeds the context window of this model.",
        });
      if (!prompt.startsWith("<conversation>"))
        return script.answerReply?.() ?? fauxAssistantMessage("ok");
      state.paid += 1;
      if (script.summaryReply !== undefined)
        return script.summaryReply(state.paid);
      if (state.summaries === "hang") await new Promise(() => undefined);
      return fauxAssistantMessage("summary");
    }),
  );
  const options = {
    extensions: noExtensions,
    model: {
      acquire: () =>
        Promise.resolve({
          model: { ...faux.model, contextWindow: state.contextWindow },
          retryable: () => false,
          stream: faux.stream,
          release: () => Promise.resolve(),
        }),
    },
    instructions: {
      load: () => Promise.resolve({ revision: "limit-v1", text: "Reply." }),
    },
  };
  const configured =
    script.answerReply === undefined
      ? options
      : {
          ...options,
          tools: {
            sandbox: directSandbox(async () => script.toolReply?.() ?? "ok"),
          },
        };
  const agent = await makeCloudflareShiitake(
    {
      storage: cloudflareStorageFixture(fixture.owner),
      waitUntil: () => undefined,
    },
    configured,
  );
  const session = agent.session(sessionId);
  const say = (requestId: string, text: string) =>
    session.send(text, { requestId, delivery: "followUp" });
  /** Alarms until nothing new happens. */
  const wake = async () => {
    for (let second = 0; second < 6; second += 1) {
      void agent.alarm();
      await vi.advanceTimersByTimeAsync(1_000);
    }
  };
  /** The pass ends without a word, as a crash or an alarm's end would end it. */
  const restart = async () => {
    const deadline = turnLeases(fixture.owner).read("agent")?.deadline ?? 0;
    vi.clearAllTimers();
    vi.setSystemTime(Math.max(deadline + 1, Date.now() + 15 * 60_000));
    await wake();
  };
  for (let index = 0; index < 6; index += 1) {
    await say(`old-${String(index)}`, "word ".repeat(40_000));
    await wake();
  }
  const rows = () => readSelectedPath(fixture.owner, { sessionId });
  return {
    state,
    say,
    wake,
    restart,
    rows,
    read: () => session.read(),
    close: () => agent.close(),
  };
}

it.each([
  { why: "the provider typed an outage", cause: { code: "overloaded" } },
  { why: "the chat is far below the window", cause: undefined },
])("does not shorten on overflow words when $why", async ({ cause }) => {
  let down = false;
  const chat = await outgrownChat({
    answerReply: () => {
      if (!down) return fauxAssistantMessage("ok");
      const reply = fauxAssistantMessage("", {
        stopReason: "error",
        errorMessage: "529 Overloaded: too many tokens",
      });
      if (cause !== undefined)
        Object.assign(reply, { modelFailure: { provider: "faux", cause } });
      return reply;
    },
  });
  chat.state.summaries = "reply";
  down = true;
  await chat.say("outage", "Carry on.");
  await chat.wake();
  expect(chat.state.paid).toBe(0);
  await chat.close();
});

it("stops automatic shortening for one message, whatever wakes it", async () => {
  const chat = await outgrownChat();
  chat.state.limitBytes = 700_000;
  // Words alone shorten only a chat near the window the catalogue states.
  chat.state.contextWindow = 500_000;
  await chat.say("first", "next");
  await chat.wake();
  for (let pass = 0; pass < 40; pass += 1) await chat.restart();

  expect(chat.state.paid).toBe(3);
  const notices = chat
    .rows()
    .filter(({ entry }) => entry.kind === "compaction_notice");
  expect(notices).toHaveLength(1);
  expect(JSON.stringify(notices)).toContain(stopped);
  // The message itself says the same.
  const ended = (await chat.read()).terminals.at(-1);
  expect(ended).toMatchObject({ outcome: "failed" });
  expect(ended?.diagnostic).toContain(stopped);

  // Only a new message of the person starts again, with its own tries.
  chat.state.summaries = "answer";
  await chat.say("second", "again");
  await chat.wake();
  expect((await chat.read()).terminals.at(-1)).toMatchObject({
    outcome: "completed",
  });
  expect(chat.state.paid).toBeGreaterThan(3);
});

// Either way the model still takes the chat, so the message is answered. Once
// it is, a restart settles it and leaves the shortening to the next message.
it.each([
  { when: "before the answer", contextWindow: 300_000, paid: 3 },
  { when: "beside the answer", contextWindow: 325_000, paid: 1 },
])("stops shortening that starts $when", async ({ contextWindow, paid }) => {
  const chat = await outgrownChat();
  chat.state.contextWindow = contextWindow;
  await chat.say("first", "next");
  await chat.wake();
  for (let pass = 0; pass < 40; pass += 1) await chat.restart();
  expect(chat.state.paid).toBe(paid);
  expect((await chat.read()).terminals.at(-1)).toMatchObject({
    outcome: "completed",
  });

  chat.state.summaries = "answer";
  const next = await chat.say("second", "again");
  await chat.wake();
  expect(chat.state.paid).toBeGreaterThan(paid);
  expect(
    chat.rows().filter(({ entry }) => entry.kind === "compaction"),
  ).not.toHaveLength(0);
  expect((await chat.read()).terminals.at(-1)).toMatchObject({
    commandId: next.commandId,
    outcome: "completed",
  });
});

it("uses the freshly recorded limit when a resumed summary spends its last failed try", async () => {
  let release: (() => void) | undefined;
  const held = new Promise<Reply>((resolve) => {
    release = () => {
      resolve(fauxAssistantMessage("late old summary"));
    };
  });
  const chat = await outgrownChat({
    summaryReply: (paid) =>
      paid < 3
        ? held
        : fauxAssistantMessage("unfinished summary", { stopReason: "length" }),
  });
  try {
    chat.state.contextWindow = 300_000;
    const admitted = await chat.say("first", "next");
    await chat.wake();
    expect(chat.state.paid).toBe(1);
    await chat.restart();
    expect(chat.state.paid).toBe(2);
    // No answer call has begun. Recovery spends the last try and fails, so
    // pre-run must reread the newly stored count before it considers starting again.
    await chat.restart();
    expect(chat.state.paid).toBe(3);
    expect((await chat.read()).terminals.at(-1)).toMatchObject({
      commandId: admitted.commandId,
      outcome: "completed",
    });
    expect(
      JSON.stringify(
        chat.rows().filter(({ entry }) => entry.kind === "compaction_notice"),
      ),
    ).toContain(stopped);
    await chat.wake();
    expect(chat.state.paid).toBe(3);
  } finally {
    const closing = chat.close();
    release?.();
    await closing;
  }
});

it("does not start a background shortening after the same message spent its three failed tries", async () => {
  let releaseAnswer: (() => void) | undefined;
  const heldAnswer = new Promise<Reply>((resolve) => {
    releaseAnswer = () => {
      resolve(fauxAssistantMessage("late old answer"));
    };
  });
  let releaseTool: (() => void) | undefined;
  const heldTool = new Promise<string>((resolve) => {
    releaseTool = () => {
      resolve("ok");
    };
  });
  let active = false;
  let resumed = false;
  let paid = 0;
  const checkpoint = { answer: false, tool: false };
  let initialAnswers = 0;
  let resumedAnswers = 0;
  let resumedTools = 0;
  const toolTurn = () =>
    fauxAssistantMessage(fauxToolCall("execute", { code: "noop()" }), {
      stopReason: "toolUse",
    });
  const chat = await outgrownChat({
    summaryReply: (call) => {
      paid = call;
      return fauxAssistantMessage("unfinished summary", {
        stopReason: "length",
      });
    },
    answerReply: () => {
      if (!active) return fauxAssistantMessage("seeded");
      if (!resumed && ++initialAnswers > 6)
        return fauxAssistantMessage("fixture stopped");
      if (!resumed && paid === 3) {
        checkpoint.answer = true;
        return heldAnswer;
      }
      if (resumed && ++resumedAnswers > 2) return fauxAssistantMessage("done");
      return toolTurn();
    },
    toolReply: () => {
      if (resumed && ++resumedTools === 2) {
        checkpoint.tool = true;
        return heldTool;
      }
      return "ok";
    },
  });
  try {
    chat.state.contextWindow = 300_000;
    active = true;
    const admitted = await chat.say("first", "next");
    for (let delivery = 0; delivery < 4 && !checkpoint.answer; delivery += 1)
      await chat.wake();
    expect(chat.state.paid).toBe(3);
    expect(checkpoint.answer).toBe(true);
    // A catalogue update between acquisitions moves the same chat into the
    // background band. It is still the same admitted message and spent budget.
    chat.state.contextWindow = 325_000;
    resumed = true;
    await chat.restart();
    for (let delivery = 0; delivery < 4 && !checkpoint.tool; delivery += 1)
      await chat.wake();
    expect(checkpoint.tool).toBe(true);
    // Keep the main run alive in its real tool call while any ready summary runs.
    await chat.wake();
    expect(chat.state.paid).toBe(3);
    releaseTool?.();
    await chat.wake();
    expect((await chat.read()).terminals.at(-1)).toMatchObject({
      commandId: admitted.commandId,
      outcome: "completed",
    });
    expect(chat.state.paid).toBe(3);
  } finally {
    const closing = chat.close();
    releaseAnswer?.();
    releaseTool?.();
    // Drain the owned close grace while the fixture clock is still fake.
    await vi.advanceTimersByTimeAsync(1_000);
    await closing;
  }
});
