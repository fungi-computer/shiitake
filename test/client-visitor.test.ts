import { authorMeta } from "@fungi.computer/agar/agents";
import { textMarks } from "@fungi.computer/mule/assistant-text";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { expect, it, vi } from "vitest";

import {
  parseSessionSnapshot,
  participantSnapshot,
  visitorSnapshot,
  visitorView,
  type SessionSnapshot,
  type SessionWatch,
} from "@fungi.computer/session-wire";
import { visitorStream } from "../src/server-visitor-stream.js";

function snapshot(): SessionSnapshot {
  return parseSessionSnapshot(
    JSON.stringify({
      sessionId: "private-session",
      cursor: "private-cursor",
      hasMore: false,
      messages: [
        {
          id: "message-from-visitor",
          sequence: 1,
          commandId: "own-command",
          meta: {
            ...authorMeta({
              kind: "channel",
              channel: "visitor",
              id: "public-visitor",
              name: "Visitor",
            }),
            sourceRequestId: "original-request",
          },
          value: {
            role: "user",
            content: "Visible question",
            timestamp: 1,
          },
        },
        {
          id: "unreleased-reply",
          sequence: 2,
          commandId: "own-command",
          value: fauxAssistantMessage("Private reply"),
        },
      ],
      terminals: [],
      pending: { total: 0, prompts: [], hasMore: false },
      activity: {
        queue: { state: "running", commandId: "own-command" },
        cancellationRequested: false,
        activeTool: "private-tool",
        retry: null,
        lastModelChoiceSequence: 2,
        compaction: null,
      },
      toolOutput: [],
      progress: null,
      extensions: {},
      attention: [],
    }),
  );
}

it("projects only the authorized visitor's own work through the host's reply policy", () => {
  const owner = {
    turnIsCurrent: () => false,
    deliverAgentReply: () => false,
  };
  const visible = visitorSnapshot(
    participantSnapshot(snapshot(), owner),
    "public-visitor",
  );
  const encoded = JSON.stringify(visible);
  expect(visible.sessionId).toBe("public-visitor");
  expect(visible.messages).toHaveLength(1);
  expect(encoded).toContain("Visible question");
  expect(encoded).not.toContain("Private reply");
  expect(encoded).not.toContain("private-session");
  expect(encoded).not.toContain("private-tool");
  expect(visible.activity.queue.state).toBe("idle");
});

it("re-authorizes every 30-second heartbeat and closes a revoked visitor's watch exactly once", async () => {
  vi.useFakeTimers();
  const baseline = snapshot();
  let finishChanges: () => void = () => undefined;
  const changesDone = new Promise<void>((resolve) => {
    finishChanges = resolve;
  });
  const watch: SessionWatch = {
    snapshot: baseline,
    changes: {
      [Symbol.asyncIterator]: () => ({
        next: async () => {
          await changesDone;
          return { done: true as const, value: undefined };
        },
      }),
    },
    close: vi.fn(() => {
      finishChanges();
      return Promise.resolve();
    }),
  };
  const release = vi.fn();
  let admitted = true;
  const canRead = vi.fn(() => Promise.resolve(admitted));
  const reader = visitorStream({
    watch,
    visitorId: "public-visitor",
    filter: (value) =>
      participantSnapshot(value, {
        turnIsCurrent: () => false,
        deliverAgentReply: () => false,
      }),
    expiresAt: Date.now() + 90_000,
    now: Date.now,
    release,
    canRead,
    read: () => Promise.resolve(baseline),
    onError: (event, cause) => {
      throw new Error(event, { cause });
    },
  }).getReader();
  try {
    const first = new TextDecoder().decode((await reader.read()).value);
    expect(first).toContain("event: session");
    expect(first).not.toContain("Private reply");
    expect(canRead).toHaveBeenCalledTimes(1);
    admitted = false;
    await vi.advanceTimersByTimeAsync(30_000);
    expect(canRead).toHaveBeenCalledTimes(2);
    expect(release).toHaveBeenCalledTimes(1);
    expect(watch.close).toHaveBeenCalledTimes(1);
    expect((await reader.read()).done).toBe(true);
  } finally {
    await reader.cancel();
    vi.useRealTimers();
  }
});

type Reply = Extract<
  SessionSnapshot["messages"][number]["value"],
  { role: "assistant" }
>;

const neutralLine = "The Agent could not answer this. Please try again later.";
const disputeText =
  "A card payment for your Team is disputed. See https://hub.example/teams/team_private/billing";

function failed(
  text: string | undefined,
  errorMessage: string,
  more: Partial<Reply> = {},
): Reply {
  return {
    ...fauxAssistantMessage(text ?? "", { stopReason: "error", errorMessage }),
    content: text === undefined ? [] : [{ type: "text", text }],
    ...more,
  };
}

/** The visitor's question followed by these stored replies of the same run. */
function answered(
  replies: readonly Reply[],
  queue: SessionSnapshot["activity"]["queue"] = { state: "idle" },
): SessionSnapshot {
  const base = snapshot();
  const [question] = base.messages;
  if (question === undefined) throw new Error("Missing visitor question");
  return {
    ...base,
    messages: [
      question,
      ...replies.map((value, index) => ({
        id: `reply-${String(index)}`,
        sequence: index + 2,
        commandId: "own-command",
        value,
      })),
    ],
    activity: { ...base.activity, queue },
  };
}

/** What both visitor views say for the Agent, as a page would show it. */
function agentTexts(value: SessionSnapshot): readonly string[] {
  const lines = visitorView(value, "public-visitor")
    .lines.filter(({ from }) => from === "agent")
    .map(({ text }) => text);
  const messages = visitorSnapshot(value, "public-visitor").messages.flatMap(
    (message) =>
      message.value.role === "assistant"
        ? [
            message.value.content
              .map((part) => (part.type === "text" ? part.text : ""))
              .join("")
              .trim(),
          ]
        : [],
  );
  expect(messages).toEqual(lines);
  return lines;
}

it.each([
  ["a disputed payment", failed(disputeText, "credit_disputed")],
  ["no credit", failed("Add credit to go on.", "insufficient_balance")],
  [
    "a missing key",
    failed("Private key text", "key_not_connected: Private key text"),
  ],
  ["a refusal without a reason", failed("Private text", "denied")],
  [
    "a provider error",
    failed(undefined, "503 private-upstream.example: overloaded", {
      providerError: "private provider body",
    }),
  ],
])("tells a visitor only that %s left no answer", (_name, reply) => {
  const value = answered([reply]);
  expect(agentTexts(value)).toEqual([neutralLine]);
  const encoded = JSON.stringify([
    visitorSnapshot(value, "public-visitor"),
    visitorView(value, "public-visitor"),
  ]);
  expect(encoded).not.toMatch(
    /disputed|credit|Private|_key_|upstream|provider body/u,
  );
});

it.each([
  "",
  "Credit_Out",
  "http_402",
  "usage-limit-reached",
  "billing.denied",
  "denied : x",
  " denied",
  "denied\n",
  "503 upstream.example: overloaded",
])("hides unmarked text whose writer the error %j does not tell", (error) => {
  expect(agentTexts(answered([failed(disputeText, error)]))).toEqual([
    neutralLine,
  ]);
});

const modelLimit =
  "The model went silent, so this request was stopped. Model timed out";
const marked = (type: string) => ({ diagnostics: [{ type, timestamp: 1 }] });

it.each(["error", "aborted", "length", "stop", "toolUse"] as const)(
  "never shows a host's words, even in a reply that ended with %s",
  (stopReason) => {
    const reply = failed(disputeText, modelLimit, {
      ...marked(textMarks.host),
      stopReason,
    });
    expect(agentTexts(answered([reply]))).toEqual([neutralLine]);
    expect(
      JSON.stringify(visitorSnapshot(answered([reply]), "public-visitor")),
    ).not.toContain(textMarks.host);
  },
);

it.each([
  ["marked as the model's", "503 upstream.example", marked(textMarks.model)],
  ["stopped by Mule before marks existed", modelLimit, {}],
])("keeps an unfinished answer %s", (_name, errorMessage, marks) => {
  const value = answered([failed("The first half", errorMessage, marks)]);
  expect(agentTexts(value)).toEqual([`The first half\n\n${neutralLine}`]);
  expect(
    JSON.stringify(visitorSnapshot(value, "public-visitor")),
  ).not.toContain(errorMessage);
});

it("keeps earlier replies of a run whose last model call was refused", () => {
  expect(
    agentTexts(
      answered([
        fauxAssistantMessage("Let me look that up."),
        failed(disputeText, "credit_disputed"),
      ]),
    ),
  ).toEqual(["Let me look that up.", neutralLine]);
});

it("does not call a run failed while it retries or after it recovered", () => {
  const attempt = failed(undefined, "overloaded");
  expect(
    agentTexts(
      answered([attempt], { state: "running", commandId: "own-command" }),
    ),
  ).toEqual([]);
  expect(
    agentTexts(answered([attempt, fauxAssistantMessage("The answer")])),
  ).toEqual(["The answer"]);
});

it("calls a run in an unknown state failed only once it has an ending", () => {
  const open = answered([failed(undefined, "overloaded")], {
    state: "unknown",
  });
  expect(agentTexts(open)).toEqual([]);
  const ended: SessionSnapshot = {
    ...open,
    terminals: [
      {
        commandId: "own-command",
        outcome: "failed",
        sequence: 3,
        diagnostic: null,
      },
    ],
  };
  expect(agentTexts(ended)).toEqual([neutralLine]);
});

it("leaves an operator's words and a cancelled answer as they are", () => {
  expect(
    visitorView(
      answered([
        failed("A person wrote this", "note", { provider: "operator" }),
        {
          ...fauxAssistantMessage("Half an answer"),
          stopReason: "aborted",
        },
      ]),
      "public-visitor",
    ).lines.slice(1),
  ).toMatchObject([
    { from: "operator", text: "A person wrote this" },
    { from: "agent", text: "Half an answer" },
  ]);
});

it("never tells a visitor that shortening the chat failed, or why", () => {
  const read: SessionSnapshot = {
    ...answered([fauxAssistantMessage("The answer")]),
    compactionNotices: [
      {
        id: "notice",
        sequence: 9,
        at: 1,
        trigger: "threshold",
        result: "failed",
        diagnostic:
          "The credit that is left does not cover shortening this chat.",
      },
    ],
  };
  expect(visitorSnapshot(read, "public-visitor")).not.toHaveProperty(
    "compactionNotices",
  );
  expect(
    JSON.stringify([
      visitorSnapshot(read, "public-visitor"),
      visitorView(read, "public-visitor"),
    ]),
  ).not.toMatch(/credit|shortening/u);
});

it("never streams a failed reply's stored text to a watching visitor", async () => {
  const running = { state: "running", commandId: "own-command" } as const;
  const after = answered([failed(disputeText, "credit_disputed")]);
  const watch: SessionWatch = {
    snapshot: answered([], running),
    changes: (async function* () {
      yield {
        kind: "reset" as const,
        reason: "history_unavailable" as const,
        cursor: null,
        baseline: { ...after, activity: { ...after.activity, queue: running } },
      };
      yield { kind: "activity" as const, activity: after.activity };
      await Promise.resolve();
    })(),
    close: () => Promise.resolve(),
  };
  const sent = await new Response(
    visitorStream({
      watch,
      visitorId: "public-visitor",
      filter: (value) => value,
      expiresAt: Date.now() + 60_000,
      now: Date.now,
      release: () => undefined,
      canRead: () => Promise.resolve(true),
      read: () => Promise.resolve(after),
      onError: (event, cause) => {
        throw new Error(event, { cause });
      },
    }),
  ).text();
  expect(sent).toContain("Visible question");
  expect(sent).not.toContain("disputed");
  expect(sent.split(neutralLine)).toHaveLength(2);
});
