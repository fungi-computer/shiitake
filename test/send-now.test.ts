import {
  fauxAssistantMessage,
  fauxText,
  fauxToolCall,
} from "@earendil-works/pi-ai/providers/faux";
import { refusedAsTooLong } from "./fixtures/model-context.js";
import { heldCreditReason } from "@fungi.computer/session-wire";
import { expect, it, vi } from "vitest";
import * as Schema from "effect/Schema";

import {
  lines,
  openSendNowAgent,
  runCommand,
  withStoreFiles,
} from "./fixtures/send-now.fixture.js";

type Harness = Awaited<ReturnType<typeof openSendNowAgent>>;

const waiting = (harness: Harness, text: string, meta?: { author: string }) =>
  harness.session("chat", meta).send(text, {
    requestId: text,
    delivery: "followUp",
  });

const stillRunning: unknown = expect.stringMatching(
  /^toolResult: This call is still running in the background/u,
);
const lateText = (outcome: string, content: string) =>
  new RegExp(
    `^user: \\[Automatic message, not from the person\\. The background call "execute" \\(id: slow-call\\) ${outcome}\\..*${content}`,
    "su",
  );

/** Everything stored for tool calls, exactly as it is on disk. */
const toolRows = (harness: Harness) =>
  harness.owner.sql
    .exec(
      "SELECT type, data_json FROM session_entries WHERE type LIKE 'tool_%' ORDER BY sequence",
    )
    .toArray();

/** Waits for an event, not for a speed: a busy machine takes longer. */
const until = <T>(check: () => T) => vi.waitFor(check, { timeout: 10_000 });

const untilRequests = (harness: Harness, count: number) =>
  until(() => {
    expect(harness.requests.length).toBeGreaterThanOrEqual(count);
  });

it("reads a queued message at once, and the running command's result follows it", async () => {
  const harness = await openSendNowAgent([
    runCommand(),
    fauxAssistantMessage("Switched to blue."),
    fauxAssistantMessage("The build is green too."),
  ]);
  try {
    const parent = await waiting(harness, "Build it");
    const running = harness.run();
    await harness.started;
    const first = await waiting(harness, "Use blue");
    const second = await waiting(harness, "and round corners");
    const third = await waiting(harness, "Later: write docs");
    expect(
      await harness
        .session()
        .command({ type: "send_now", commandId: second.commandId }),
    ).toEqual({ status: "accepted", commandId: second.commandId });
    await untilRequests(harness, 2);

    expect(harness.stopped()).toBe(false);
    // The older message of the same person goes along, the newer one waits.
    expect(lines(harness.requests[1])).toEqual([
      "user: Build it",
      "assistant: <slow-call>",
      stillRunning,
      "user: Use blue",
      "user: and round corners",
    ]);
    await until(async () => {
      expect((await harness.session().read()).activity.activeTool).toBe(
        "execute",
      );
    });
    const during = await harness.session().read();
    expect(during.activity.queue).toEqual({
      state: "running",
      commandId: parent.commandId,
    });
    expect(during.pending.prompts.map(({ text }) => text)).toEqual([
      "Later: write docs",
    ]);
    expect(harness.settled).toEqual([]);
    const answered = toolRows(harness);

    harness.finish();
    await untilRequests(harness, 3);
    expect(lines(harness.requests[2]).slice(-2)).toEqual([
      "assistant: Switched to blue.",
      expect.stringMatching(lateText("finished", "build is green")),
    ]);
    await running;

    // The first answer is never rewritten; the result is one row after it.
    const stored = toolRows(harness);
    expect(stored.slice(0, answered.length)).toEqual(answered);
    expect(stored.slice(answered.length).map(({ type }) => type)).toEqual([
      "tool_late_result",
    ]);
    expect(harness.settled).toEqual(["slow-call"]);
    const after = await harness.session().read();
    const results = after.messages.filter(
      ({ value }) =>
        value.role === "toolResult" && value.toolCallId === "slow-call",
    );
    expect(results.map(({ continues }) => continues)).toEqual([
      true,
      undefined,
    ]);
    for (const { commandId } of [parent, first, second])
      expect(after.terminals).toContainEqual(
        expect.objectContaining({ commandId, outcome: "completed" }),
      );
    // Each answer is booked once, with the run that read the messages.
    const booked = async ({ commandId }: { commandId: string }) =>
      (await harness.session().readSettlement(commandId))?.usage.length;
    expect(await Promise.all([parent, first, second].map(booked))).toEqual([
      3, 0, 0,
    ]);
    // The two messages were read once: only the third is still to run.
    expect(after.pending.prompts.map(({ commandId }) => commandId)).toEqual([
      third.commandId,
    ]);
  } finally {
    harness.finish();
    await harness.close();
  }
});

const marker = (harness: Harness) =>
  harness.owner.sql.exec("SELECT version FROM woodstock_schema").one().version;

it("marks the store for an older version only with the first background answer", async () => {
  const harness = await openSendNowAgent([
    runCommand(),
    fauxAssistantMessage("Switched."),
    fauxAssistantMessage("Green."),
  ]);
  try {
    await waiting(harness, "Build it");
    const running = harness.run();
    await harness.started;
    const steer = await waiting(harness, "Use blue");
    expect(marker(harness)).toBe(8);
    await harness
      .session()
      .command({ type: "send_now", commandId: steer.commandId });
    await untilRequests(harness, 2);
    expect(marker(harness)).toBe(9);
    harness.finish();
    await running;
  } finally {
    harness.finish();
    await harness.close();
  }
});

it("answers a person after the model failed while the command goes on", async () => {
  const harness = await openSendNowAgent([
    runCommand(),
    fauxAssistantMessage("", {
      stopReason: "error",
      errorMessage: "invalid request",
    }),
    fauxAssistantMessage("Here again."),
    fauxAssistantMessage("Green."),
  ]);
  try {
    await waiting(harness, "Build it");
    const running = harness.run();
    await harness.started;
    for (const [text, requests] of [
      ["Use blue", 2],
      ["Are you there?", 3],
    ] as const) {
      const sent = await waiting(harness, text);
      await harness
        .session()
        .command({ type: "send_now", commandId: sent.commandId });
      await untilRequests(harness, requests);
    }
    expect(harness.stopped()).toBe(false);
    expect(lines(harness.requests[2]).at(-1)).toBe("user: Are you there?");
    harness.finish();
    await running;
    expect(lines(harness.requests[3]).at(-1)).toEqual(
      expect.stringMatching(lateText("finished", "build is green")),
    );
  } finally {
    harness.finish();
    await harness.close();
  }
});

it("shortens a chat that is too long at once, without ending the command", async () => {
  const harness = await openSendNowAgent(
    [
      runCommand(),
      refusedAsTooLong("prompt is too long: 213462 tokens > 200000 maximum"),
      fauxAssistantMessage("Blue now."),
      fauxAssistantMessage("Round now."),
      fauxAssistantMessage("Green."),
    ],
    {
      compaction: { keepRecentTokens: 20 },
    },
  );
  try {
    await harness.session().send(`Build it ${"x".repeat(8_000)}`, {
      requestId: "build",
      delivery: "followUp",
    });
    const running = harness.run();
    await harness.started;
    const sent = await waiting(harness, "Use blue");
    await harness
      .session()
      .command({ type: "send_now", commandId: sent.commandId });
    await untilRequests(harness, 3);
    expect(harness.stopped()).toBe(false);
    expect((await harness.session().read()).compactions).toHaveLength(1);
    expect(lines(harness.requests[2]).join("\n")).toContain("SUMMARY");
    expect(
      toolRows(harness).filter(({ type }) => type === "tool_late_result"),
    ).toEqual([]);
    // The work takes messages again after it went on.
    const next = await waiting(harness, "Round corners");
    await harness
      .session()
      .command({ type: "send_now", commandId: next.commandId });
    await untilRequests(harness, 4);
    expect(lines(harness.requests[3]).at(-1)).toBe("user: Round corners");
    harness.finish();
    await running;
    expect(lines(harness.requests[4]).at(-1)).toEqual(
      expect.stringMatching(lateText("finished", "build is green")),
    );
    expect(harness.settled).toEqual(["slow-call"]);
  } finally {
    harness.finish();
    await harness.close();
  }
});

it("answers after picture refusal and shortening while the background command is still held", async () => {
  const picture = btoa(
    "\u0089PNG\r\n\u001a\n" +
      "\0\0\0\rIHDR\0\0\0\u0028\0\0\0\u0028\u0008\u0002\0\0\0" +
      "\0\0\0\0\0\0\0\u0010IDATdamaged pixels",
  );
  const refused = Object.assign(
    fauxAssistantMessage("", { stopReason: "error", errorMessage: "refused" }),
    {
      modelFailure: {
        provider: "faux",
        cause: {
          code: "provider_rejected" as const,
          status: 400,
          picture: true as const,
        },
      },
    },
  );
  const harness = await openSendNowAgent(
    [
      runCommand(),
      refused,
      refusedAsTooLong("prompt is too long: 213462 tokens > 200000 maximum"),
      fauxAssistantMessage("Blue now."),
      fauxAssistantMessage("Green."),
    ],
    { compaction: { keepRecentTokens: 20 } },
  );
  try {
    await harness.session().send(`Build it ${"x".repeat(8_000)}`, {
      requestId: "build",
      delivery: "followUp",
    });
    const running = harness.run();
    await harness.started;
    const sent = await harness.session().command({
      type: "prompt",
      text: "Use blue from this picture",
      images: [{ type: "image", mimeType: "image/png", data: picture }],
      requestId: "blue",
      delivery: "followUp",
    });
    await harness
      .session()
      .command({ type: "send_now", commandId: sent.commandId });
    // Must dispatch BEFORE finish(): the unrelated command is still blocked.
    await untilRequests(harness, 4);
    expect(harness.stopped()).toBe(false);
    expect(harness.settled).toEqual([]);
    expect(
      toolRows(harness).filter(({ type }) => type === "tool_late_result"),
    ).toEqual([]);
    const rebuilt = JSON.stringify(harness.requests[3]);
    expect(rebuilt).toContain("SUMMARY");
    expect(rebuilt).toContain("The model provider could not use this picture");
    expect(rebuilt).not.toContain(picture);
    const chat = await harness.session().read();
    expect(chat.compactions).toHaveLength(1);
    expect(
      chat.messages.some(
        ({ value }) =>
          value.role === "assistant" &&
          value.diagnostics?.some(({ type }) => type === "refused_picture"),
      ),
    ).toBe(true);
    expect(JSON.stringify(chat.messages)).toContain(picture);
    harness.finish();
    await running;
    expect(harness.settled).toEqual(["slow-call"]);
  } finally {
    harness.finish();
    await harness.close();
  }
});

it("does the same for a message that waited for the step to end", async () => {
  const harness = await openSendNowAgent([
    runCommand(),
    fauxAssistantMessage("Switched."),
    fauxAssistantMessage("Green."),
  ]);
  try {
    await waiting(harness, "Build it");
    const running = harness.run();
    await harness.started;
    const steer = await harness
      .session()
      .send("Use blue", { requestId: "steer", delivery: "steer" });
    await harness
      .session()
      .command({ type: "send_now", commandId: steer.commandId });
    await untilRequests(harness, 2);
    expect(lines(harness.requests[1]).at(-1)).toBe("user: Use blue");
    harness.finish();
    await running;
  } finally {
    harness.finish();
    await harness.close();
  }
});

it("tells the Agent after a restart that the background command was interrupted", () =>
  withStoreFiles(async ({ live, crashed }) => {
    const before = await openSendNowAgent(
      [runCommand(), fauxAssistantMessage("Switched."), runCommand("unused")],
      { databasePath: live },
    );
    try {
      await waiting(before, "Build it");
      const running = before.run();
      await before.started;
      const sent = await waiting(before, "Use blue");
      await before
        .session()
        .command({ type: "send_now", commandId: sent.commandId });
      await until(async () => {
        const { messages } = await before.session().read();
        expect(messages.at(-1)?.value.role).toBe("assistant");
        expect(messages).toHaveLength(5);
      });
      // What a killed process leaves: the store as it is at this moment.
      before.owner.sql.exec(`VACUUM INTO '${crashed}'`);
      const after = await openSendNowAgent(
        [fauxAssistantMessage("I will check the build.")],
        { databasePath: crashed },
      );
      try {
        await after.run();
        expect(after.requests).toHaveLength(1);
        expect(lines(after.requests[0])).toEqual([
          "user: Build it",
          "assistant: <slow-call>",
          stillRunning,
          "user: Use blue",
          "assistant: Switched.",
          expect.stringMatching(lateText("failed", "Interrupted by a restart")),
        ]);
        expect(
          toolRows(after).filter(({ type }) => type === "tool_late_result"),
        ).toHaveLength(1);
        const { terminals } = await after.session().read();
        expect(terminals.map(({ outcome }) => outcome)).toEqual([
          "completed",
          "completed",
        ]);
      } finally {
        await after.close();
      }
      before.finish();
      await running;
    } finally {
      before.finish();
      await before.close();
    }
  }));

it("answers a message that waits after a restart before it knows what became of the command", () =>
  withStoreFiles(async ({ live, crashed }) => {
    const before = await openSendNowAgent(
      [runCommand(), fauxAssistantMessage("Switched."), runCommand("unused")],
      { databasePath: live },
    );
    try {
      const build = await waiting(before, "Build it");
      const running = before.run();
      await before.started;
      const sent = await waiting(before, "Use blue");
      await before
        .session()
        .command({ type: "send_now", commandId: sent.commandId });
      await until(async () => {
        expect((await before.session().read()).messages).toHaveLength(5);
      });
      before.owner.sql.exec(`VACUUM INTO '${crashed}'`);
      let recover: (text: string) => void = () => undefined;
      const recovered = new Promise<string>((resolve) => {
        recover = resolve;
      });
      const after = await openSendNowAgent(
        [fauxAssistantMessage("Yes."), fauxAssistantMessage("Built.")],
        { databasePath: crashed, recover: () => recovered },
      );
      try {
        // It waits for the work that the restart interrupted.
        await after.session().send("Are you there?", {
          requestId: "there",
          delivery: "steer",
        });
        const resumed = after.run();
        await untilRequests(after, 1);
        expect(lines(after.requests[0]).slice(-2)).toEqual([
          "assistant: Switched.",
          "user: Are you there?",
        ]);
        recover("It ended with exit 0");
        await resumed;
        expect(lines(after.requests[1]).at(-1)).toContain(
          "It ended with exit 0",
        );
        expect((await after.session().read()).terminals).toContainEqual(
          expect.objectContaining({
            commandId: build.commandId,
            outcome: "completed",
          }),
        );
      } finally {
        recover("ended");
        await after.close();
      }
      before.finish();
      await running;
    } finally {
      before.finish();
      await before.close();
    }
  }));

it("lets the command finish after an overflow where shortening is off", async () => {
  const harness = await openSendNowAgent(
    [
      runCommand(),
      refusedAsTooLong("prompt is too long: 213462 tokens > 200000 maximum"),
    ],
    { compaction: { enabled: false } },
  );
  try {
    await waiting(harness, "Build it");
    const running = harness.run();
    await harness.started;
    const sent = await waiting(harness, "Use blue");
    await harness
      .session()
      .command({ type: "send_now", commandId: sent.commandId });
    await until(async () => {
      expect((await harness.session().read()).messages).toHaveLength(5);
    });
    harness.finish();
    await running;
    expect(harness.stopped()).toBe(false);
    expect(JSON.stringify(toolRows(harness).at(-1))).toContain(
      "build is green",
    );
  } finally {
    harness.finish();
    await harness.close();
  }
});

it("tells the Agent the command ended when a cut answer leaves nothing to shorten", async () => {
  const harness = await openSendNowAgent([
    runCommand(),
    fauxAssistantMessage("Half an ans", { stopReason: "length" }),
    fauxAssistantMessage("Nothing runs now."),
  ]);
  try {
    await waiting(harness, "Build it");
    const running = harness.run();
    await harness.started;
    const sent = await waiting(harness, "Use blue");
    await harness
      .session()
      .command({ type: "send_now", commandId: sent.commandId });
    await running;
    expect(harness.stopped()).toBe(true);
    await waiting(harness, "Is it running?");
    await harness.run();
    expect(lines(harness.requests[2]).slice(-2)).toEqual([
      expect.stringMatching(
        lateText("failed", "still executing when the run was terminated"),
      ),
      "user: Is it running?",
    ]);
  } finally {
    harness.finish();
    await harness.close();
  }
});

it("ends the background command on Stop and says so in the next turn", async () => {
  const harness = await openSendNowAgent([
    runCommand(),
    fauxAssistantMessage("Switched."),
    fauxAssistantMessage("Nothing runs now."),
  ]);
  try {
    await waiting(harness, "Build it");
    const running = harness.run();
    await harness.started;
    const sent = await waiting(harness, "Use blue");
    await harness
      .session()
      .command({ type: "send_now", commandId: sent.commandId });
    await until(async () => {
      expect((await harness.session().read()).messages).toHaveLength(5);
    });
    await harness.session().abort();
    await running;
    expect(harness.stopped()).toBe(true);
    const { terminals } = await harness.session().read();
    expect(terminals.map(({ outcome }) => outcome)).toEqual([
      "cancelled",
      "cancelled",
    ]);
    await waiting(harness, "Is it running?");
    await harness.run();
    expect(lines(harness.requests[2])).toEqual([
      "user: Build it",
      "assistant: <slow-call>",
      stillRunning,
      "user: Use blue",
      "assistant: Switched.",
      expect.stringMatching(
        lateText("failed", "still executing when the run was terminated"),
      ),
      "user: Is it running?",
    ]);
  } finally {
    harness.finish();
    await harness.close();
  }
});

it("keeps a half-written answer on Stop and still ends the background command", async () => {
  const harness = await openSendNowAgent(
    [
      runCommand(),
      fauxAssistantMessage("a long answer streams ".repeat(60)),
      fauxAssistantMessage("Nothing runs now."),
    ],
    { tokensPerSecond: 200 },
  );
  try {
    await waiting(harness, "Build it");
    const running = harness.run();
    await harness.started;
    const sent = await waiting(harness, "Use blue");
    await harness
      .session()
      .command({ type: "send_now", commandId: sent.commandId });
    await until(() => {
      expect(
        JSON.stringify(
          harness.owner.sql
            .exec(
              "SELECT data_json FROM session_entries WHERE state = 'streaming'",
            )
            .toArray(),
        ),
      ).toContain("a long answer streams");
    });
    await harness.session().abort();
    await running;
    expect(harness.stopped()).toBe(true);
    const answers = (await harness.session().read()).messages.flatMap(
      ({ value }) => (value.role === "assistant" ? [value] : []),
    );
    expect(answers.at(-1)?.stopReason).toBe("aborted");
    expect(JSON.stringify(answers.at(-1)?.content)).toContain(
      "a long answer streams",
    );
    await waiting(harness, "Is it running?");
    await harness.run();
    expect(lines(harness.requests[2]).slice(-2)).toEqual([
      expect.stringMatching(
        lateText("failed", "still executing when the run was terminated"),
      ),
      "user: Is it running?",
    ]);
  } finally {
    harness.finish();
    await harness.close();
  }
});

it("keeps the late result when the chat was summarized before it came", async () => {
  const harness = await openSendNowAgent(
    [
      runCommand(),
      fauxAssistantMessage(
        [
          fauxText("x".repeat(70_000)),
          fauxToolCall("execute", { code: "return 1;" }, { id: "quick-call" }),
        ],
        { stopReason: "toolUse" },
      ),
      fauxAssistantMessage("Read it."),
      fauxAssistantMessage("Green."),
    ],
    {
      contextWindow: 30_000,
      compaction: { reserveTokens: 14_000, keepRecentTokens: 100 },
    },
  );
  try {
    await waiting(harness, "Build it");
    const running = harness.run();
    await harness.started;
    const sent = await waiting(harness, "Use blue");
    await harness
      .session()
      .command({ type: "send_now", commandId: sent.commandId });
    await untilRequests(harness, 3);
    expect((await harness.session().read()).compactions).toHaveLength(1);
    harness.finish();
    await running;
    const last = lines(harness.requests.at(-1));
    expect(last.join("\n")).toContain("SUMMARY");
    expect(last.join("\n")).not.toContain("<slow-call>");
    expect(last.at(-1)).toEqual(
      expect.stringMatching(lateText("finished", "build is green")),
    );
  } finally {
    harness.finish();
    await harness.close();
  }
});

it("copies the late result into a fork, and a fork before it stays usable", async () => {
  const harness = await openSendNowAgent([
    runCommand(),
    fauxAssistantMessage("Switched."),
    fauxAssistantMessage("Green."),
    fauxAssistantMessage("Whole copy."),
    fauxAssistantMessage("Early copy."),
  ]);
  try {
    await waiting(harness, "Build it");
    const running = harness.run();
    await harness.started;
    const sent = await waiting(harness, "Use blue");
    await harness
      .session()
      .command({ type: "send_now", commandId: sent.commandId });
    await until(async () => {
      expect((await harness.session().read()).messages).toHaveLength(5);
    });
    harness.finish();
    await running;
    const rows = Schema.decodeUnknownSync(
      Schema.Array(Schema.Struct({ id: Schema.String, type: Schema.String })),
    )(
      harness.owner.sql
        .exec("SELECT id, type FROM session_entries ORDER BY sequence")
        .toArray(),
    );
    const whole = rows.at(-1);
    const early =
      rows[rows.findIndex((r) => r.type === "tool_late_result") - 1];
    if (whole === undefined || early === undefined)
      throw new Error("Expected stored rows");

    const askFork = async (entryId: string) => {
      const { sessionId } = await harness
        .session()
        .command({ type: "fork", entryId });
      await harness.session(sessionId).send("And now?", {
        requestId: `ask-${entryId}`,
        delivery: "followUp",
      });
      await harness.run();
      return {
        read: await harness.session(sessionId).read(),
        request: lines(harness.requests.at(-1)),
      };
    };
    const copy = await askFork(whole.id);
    expect(copy.request).toContainEqual(
      expect.stringMatching(lateText("finished", "build is green")),
    );
    expect(copy.request.at(-1)).toBe("user: And now?");
    const part = await askFork(early.id);
    expect(part.request.at(-1)).toBe("user: And now?");
    expect(part.request.join("\n")).not.toContain("build is green");
    expect(part.read.terminals.at(-1)?.outcome).toBe("completed");
  } finally {
    harness.finish();
    await harness.close();
  }
});

it("cuts the answer being written, keeps its text and reads the message", async () => {
  let written: () => void = () => undefined;
  const writing = new Promise<void>((resolve) => {
    written = resolve;
  });
  const harness = await openSendNowAgent([
    async () => {
      written();
      await new Promise((resolve) => setTimeout(resolve, 60_000).unref());
      return fauxAssistantMessage("never");
    },
    fauxAssistantMessage("Blue it is."),
  ]);
  try {
    await waiting(harness, "Tell me a story");
    const running = harness.run();
    await writing;
    const sent = await waiting(harness, "Stop, use blue");
    await harness
      .session()
      .command({ type: "send_now", commandId: sent.commandId });
    await running;
    expect(lines(harness.requests[1]).at(-1)).toBe("user: Stop, use blue");
  } finally {
    await harness.close();
  }
});

const refusedForHeldCredit = () =>
  fauxAssistantMessage("", {
    stopReason: "error",
    errorMessage: "credit_on_hold",
  });

it.each([
  { credit: "comes back", outcome: "completed", requests: 3 },
  {
    // A call that this message would cut at once is never sent, so never paid.
    credit: "comes back after one more message was sent now",
    more: "And round corners",
    outcome: "completed",
    requests: 3,
  },
  {
    credit: "does not come back",
    again: refusedForHeldCredit(),
    outcome: "failed",
    requests: 3,
  },
  { credit: "is held by others", outcome: "failed", requests: 2 },
])(
  "waits for the credit the cut answer holds, once: $credit",
  async ({ credit, more, again, outcome, requests }) => {
    let written: () => void = () => undefined;
    const writing = new Promise<void>((resolve) => {
      written = resolve;
    });
    let release: () => void = () => undefined;
    const released = new Promise<void>((resolve) => {
      release = resolve;
    });
    let left = credit !== "is held by others";
    const harness = await openSendNowAgent(
      [
        async () => {
          written();
          await new Promise((resolve) => setTimeout(resolve, 60_000).unref());
          return fauxAssistantMessage("never");
        },
        refusedForHeldCredit(),
        again ?? fauxAssistantMessage("Blue it is."),
      ],
      {
        door: {
          notSent: ({ errorMessage }) =>
            errorMessage === "credit_on_hold" ? errorMessage : undefined,
          leftCalls: {
            longestMs: 1_680_000,
            mayHoldCredit: () => left,
            settled: async () => {
              await released;
              left = false;
            },
          },
        },
      },
    );
    try {
      const first = await waiting(harness, "Tell me a story");
      const running = harness.run();
      await writing;
      const sent = await waiting(harness, "Stop, use blue");
      await harness
        .session()
        .command({ type: "send_now", commandId: sent.commandId });
      if (left) {
        await until(async () => {
          expect((await harness.session().read()).activity.retry).toMatchObject(
            {
              errorMessage: heldCreditReason,
              longestWaitMs: 1_680_000,
            },
          );
        });
        expect(harness.requests).toHaveLength(2);
        if (more !== undefined) {
          const { commandId } = await waiting(harness, more);
          await harness.session().command({ type: "send_now", commandId });
        }
        release();
      }
      await running;
      expect(harness.requests).toHaveLength(requests);
      expect(
        lines(harness.requests.at(-1)).filter((line) =>
          line.startsWith("user:"),
        ),
      ).toEqual([
        "user: Tell me a story",
        "user: Stop, use blue",
        ...(more === undefined ? [] : [`user: ${more}`]),
      ]);
      const { messages, terminals } = await harness.session().read();
      // Only a refusal that ends the run is told as one.
      expect(
        messages.flatMap(({ value }) =>
          value.role === "assistant" && value.stopReason === "error"
            ? [value.errorMessage]
            : [],
        ),
      ).toEqual([
        ...(requests === 3 ? [heldCreditReason] : []),
        ...(outcome === "failed" ? ["credit_on_hold"] : []),
      ]);
      const ended = terminals.find(
        ({ commandId }) => commandId === first.commandId,
      );
      expect(ended).toMatchObject({ outcome });
      // A wait is no failed try of the model.
      expect(ended?.diagnostic ?? "").not.toContain("The model failed");
    } finally {
      release();
      await harness.close();
    }
  },
  20_000,
);

it("refuses another person's message and one an Agent sent, and is late for a read one", async () => {
  const harness = await openSendNowAgent(
    [
      runCommand(),
      fauxAssistantMessage("One."),
      fauxAssistantMessage("Two."),
      fauxAssistantMessage("Three."),
    ],
    {
      meta: {
        schema: Schema.Struct({ author: Schema.String }),
        identityPath: "$.author",
      },
    },
  );
  const sam = { author: "sam" };
  const kim = { author: "kim" };
  try {
    const parent = await waiting(harness, "Build it", sam);
    const running = harness.run();
    await harness.started;
    const kims = await waiting(harness, "From Kim", kim);
    const mail = await harness.agent
      .withMeta(sam, "agent")
      .session("chat")
      .send("From an Agent", { requestId: "mail", delivery: "followUp" });
    const sams = await waiting(harness, "From Sam", sam);
    const now = (commandId: string) =>
      harness.session("chat", sam).command({ type: "send_now", commandId });
    await expect(now(kims.commandId)).rejects.toThrow("author");
    await expect(now(mail.commandId)).rejects.toThrow("a person sent");
    expect(await now(parent.commandId)).toMatchObject({ status: "too_late" });
    expect(await now("unknown")).toMatchObject({ status: "too_late" });
    expect(await now(sams.commandId)).toMatchObject({ status: "accepted" });
    await untilRequests(harness, 2);
    // Kim's older message keeps waiting; only Sam's own went.
    expect(lines(harness.requests[1]).slice(3)).toEqual(["user: From Sam"]);
    expect(await now(sams.commandId)).toMatchObject({ status: "too_late" });
    harness.finish();
    await running;
    // A client that asks again with the first delivery gets its receipt.
    expect(await waiting(harness, "From Sam", sam)).toMatchObject({
      commandId: sams.commandId,
    });
  } finally {
    harness.finish();
    await harness.close();
  }
});
