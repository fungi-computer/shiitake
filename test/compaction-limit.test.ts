import { contentText } from "@earendil-works/pi-ai";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { fauxModel } from "@fungi.computer/mule/testing";
import { afterEach, expect, it, vi } from "vitest";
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
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  for (const fixture of fixtures.splice(0)) fixture.close();
});

const sessionId = "automatic";
const stopped = "could not be shortened in 16 tries";

/** A real Agent whose chat has outgrown the size its host accepts. */
async function outgrownChat() {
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
        return fauxAssistantMessage("ok");
      state.paid += 1;
      if (state.summaries === "hang") await new Promise(() => undefined);
      return fauxAssistantMessage("summary");
    }),
  );
  const agent = await makeCloudflareShiitake(
    {
      storage: cloudflareStorageFixture(fixture.owner),
      waitUntil: () => undefined,
    },
    {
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
    },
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
  return { state, say, wake, restart, rows, read: () => session.read() };
}

it("stops automatic shortening for one message, whatever wakes it", async () => {
  const chat = await outgrownChat();
  chat.state.limitBytes = 700_000;
  await chat.say("first", "next");
  await chat.wake();
  for (let pass = 0; pass < 40; pass += 1) await chat.restart();

  expect(chat.state.paid).toBe(16);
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
  expect(chat.state.paid).toBeGreaterThan(16);
});

// Either way the model still takes the chat, so the message is answered.
it.each([
  { when: "before the answer", contextWindow: 300_000 },
  { when: "beside the answer", contextWindow: 325_000 },
])("stops shortening that starts $when", async ({ contextWindow }) => {
  const chat = await outgrownChat();
  chat.state.contextWindow = contextWindow;
  await chat.say("first", "next");
  await chat.wake();
  for (let pass = 0; pass < 40; pass += 1) await chat.restart();
  expect(chat.state.paid).toBe(16);
  expect((await chat.read()).terminals.at(-1)).toMatchObject({
    outcome: "completed",
  });
});
