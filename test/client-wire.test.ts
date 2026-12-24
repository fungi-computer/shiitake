import * as Schema from "effect/Schema";
import * as Arbitrary from "effect/Arbitrary";
import * as Effect from "effect/Effect";
import { expect, it } from "vitest";
import {
  parseExtensionStatuses,
  SessionFrameSchema,
} from "@fungi.computer/session-wire/client-wire";
import { type Json } from "@fungi.computer/session-wire/extensions";

import {
  parseAccepted,
  parseCancelResult,
  parseLatestPendingPrompt,
  parseWithdrawResult,
  parseSessionSnapshot,
  parseSessionFrame,
  parseSessionSummaryPage,
  appendSessionProgress,
} from "@fungi.computer/session-wire";
import {
  emptyMessageSnapshotArbitrary,
  idleActivity,
  runningActivity,
  sessionSnapshot,
} from "./fixtures/client.fixture.js";

it("accepts only offset/append progress frames, never cumulative text", () => {
  const frame = {
    kind: "progress",
    activity: runningActivity,
    progress: {
      messageId: "reply",
      revision: 1,
      text: { offset: 0, append: "hello" },
      thinking: { offset: 0, append: "" },
    },
  };
  expect(parseSessionFrame(JSON.stringify(frame))).toEqual(frame);
  expect(() =>
    parseSessionFrame(
      JSON.stringify({
        ...frame,
        progress: {
          messageId: "reply",
          revision: 1,
          text: "hello",
          thinking: "",
          textTruncated: false,
          thinkingTruncated: false,
          textOffset: 0,
          thinkingOffset: 0,
        },
      }),
    ),
  ).toThrow();
  for (const offset of [-1, 0.5])
    expect(() =>
      parseSessionFrame(
        JSON.stringify({
          ...frame,
          progress: { ...frame.progress, text: { offset, append: "hello" } },
        }),
      ),
    ).toThrow();
});

it("appends progress once across overlaps, gaps and a truncated baseline", () => {
  const initial = {
    messageId: "reply",
    revision: 1,
    text: { offset: 0, append: "hel" },
    thinking: { offset: 0, append: "hmm" },
  };
  const first = appendSessionProgress(null, initial);
  expect(first?.text).toBe("hel");
  expect(appendSessionProgress(first, initial)).toBe(first);
  const next = appendSessionProgress(first, {
    ...initial,
    revision: 2,
    text: { offset: 3, append: "lo" },
    thinking: { offset: 3, append: "!" },
  });
  expect(next).toMatchObject({ text: "hello", thinking: "hmm!" });
  expect(
    appendSessionProgress(next, {
      ...initial,
      revision: 3,
      text: { offset: 8, append: "gap" },
    }),
  ).toBe(next);
  expect(
    appendSessionProgress(next, {
      ...initial,
      revision: 3,
      text: { offset: 3, append: "lo!" },
    }),
  ).toMatchObject({ text: "hello!", thinking: "hmm!" });
  const tail = {
    messageId: "reply",
    revision: 5,
    text: "tail",
    textOffset: 100,
    thinking: "",
    thinkingOffset: 0,
    textTruncated: true,
    thinkingTruncated: false,
  };
  expect(
    appendSessionProgress(tail, {
      ...initial,
      revision: 6,
      text: { offset: 104, append: "!" },
      thinking: { offset: 0, append: "" },
    }),
  ).toMatchObject({ text: "tail!", textOffset: 100, textTruncated: true });
});

it("reads a chat from a later release and drops what it does not know", () => {
  const today = sessionSnapshot();
  const { activity, pending } = today;
  const later = {
    ...today,
    later: true,
    activity: { ...activity, later: { nested: 1 } },
    pending: { ...pending, later: [] },
  };
  expect(parseSessionSnapshot(JSON.stringify(later))).toEqual(
    parseSessionSnapshot(JSON.stringify(today)),
  );
  const missing = JSON.stringify({ ...today, cursor: undefined });
  expect(() => parseSessionSnapshot(missing)).toThrow();

  const frame = { kind: "activity", activity: runningActivity };
  expect(parseSessionFrame(JSON.stringify({ ...frame, later: true }))).toEqual(
    frame,
  );
  expect(() =>
    parseSessionFrame(JSON.stringify({ kind: "activity" })),
  ).toThrow();
});

/** One chat as a later host might send it, with one part replaced. */
const readChat = (later: Readonly<Record<string, Json>>) =>
  parseSessionSnapshot(JSON.stringify({ ...sessionSnapshot(), ...later }));
const readActivity = (later: Readonly<Record<string, Json>>) => {
  const activity = { ...sessionSnapshot().activity, ...later };
  const read = readChat({ activity }).activity;
  const frame = JSON.stringify({ kind: "activity", activity });
  expect(parseSessionFrame(frame)).toEqual({
    kind: "activity",
    activity: read,
  });
  return read;
};

it("shows work in a phase or queue state it does not know as working, never as running or done", () => {
  const queued = { state: "queued", commandId: "command" };
  const working = { ...queued, runningWork: { phase: "thinking" } };
  const phase = { ...queued, runningWork: { phase: "dreaming" } };
  expect(readActivity({ queue: phase }).queue).toEqual(working);
  const parked = { state: "parked", commandId: "command" };
  expect(readActivity({ queue: parked }).queue).toEqual(working);
  // Without a command nothing is known, so it is not idle either.
  const unnamed = readActivity({ queue: { state: "parked" } });
  expect(unnamed.queue).toEqual({ state: "unknown" });
  // What a host sends keeps the closed list.
  const sent = { kind: "activity", activity: unnamed };
  expect(Schema.is(SessionFrameSchema)(sent)).toBe(false);
  expect(readActivity({ compaction: { trigger: "tidy" } }).compaction).toBe(
    null,
  );
  // A state it knows still needs its fields.
  expect(() => readActivity({ queue: { state: "running" } })).toThrow();
  expect(() => readActivity({ queue: { state: 1 } })).toThrow();
});

it("shows an ending it does not know as interrupted, never as completed", () => {
  const terminal = {
    commandId: "command",
    outcome: "evaporated",
    sequence: 1,
    diagnostic: null,
  };
  expect(readChat({ terminals: [terminal] }).terminals).toEqual([
    { ...terminal, outcome: "interrupted" },
  ]);
  expect(() =>
    readChat({ terminals: [{ ...terminal, outcome: null }] }),
  ).toThrow();
});

it("shows an answer that stopped for a reason it does not know as not finished", () => {
  const cost = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 };
  const value = {
    role: "assistant",
    content: [{ type: "text", text: "Half an answer" }],
    api: "faux",
    provider: "faux",
    model: "faux",
    usage: {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 0,
      cost,
    },
    stopReason: "tired",
    timestamp: 1,
  };
  const message = { id: "message", sequence: 1, commandId: null, value };
  expect(readChat({ messages: [message] }).messages).toEqual([
    { ...message, value: { ...value, stopReason: "error" } },
  ]);
});

it("reads a failure it does not know as an unknown one, with its own text", () => {
  const cost = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 };
  const read = (modelFailure: Json) => {
    const value = {
      role: "assistant",
      content: [],
      api: "faux",
      provider: "faux",
      model: "faux",
      usage: {
        input: 0,
        output: 0,
        cacheRead: 0,
        cacheWrite: 0,
        totalTokens: 0,
        cost,
      },
      stopReason: "error",
      errorMessage: "The reason in words",
      modelFailure,
      timestamp: 1,
    };
    const message = { id: "message", sequence: 1, commandId: null, value };
    const [chat] = readChat({ messages: [message] }).messages;
    expect(chat?.value).toMatchObject({ errorMessage: value.errorMessage });
    return chat?.value.role === "assistant"
      ? chat.value.modelFailure
      : undefined;
  };
  const failure = (cause: Json) => ({ provider: "openai", cause });
  const limit = { code: "usage-limit-reached", resetAt: 5 };
  expect(read(failure({ code: "model_asleep", until: 5 }))).toEqual(
    failure({ code: "request_failed" }),
  );
  expect(read(failure({ ...limit, cause: "quota", limit: "team" }))).toEqual(
    failure({ ...limit, cause: "quota" }),
  );
  expect(
    read(failure({ ...limit, cause: "owner", limit: "seven_day" })),
  ).toEqual(failure({ ...limit, limit: "seven_day" }));
  // A failure it knows keeps its facts, and still needs them.
  const rejected = failure({ code: "provider_rejected", status: 400 });
  expect(read(rejected)).toEqual(rejected);
  for (const malformed of [
    failure({ code: "provider_rejected" }),
    failure({ ...limit, resetAt: "soon" }),
    failure({ ...limit, limit: 1 }),
    failure({ code: 1 }),
    { cause: { code: "model_asleep" } },
  ])
    expect(() => read(malformed)).toThrow();
});

it("leaves out a notice or diagnostic it does not know and keeps the others", () => {
  const notice = {
    id: "notice",
    sequence: 1,
    at: 1,
    trigger: "manual",
    result: "failed",
    diagnostic: null,
  };
  const compactionNotices = [
    { ...notice, result: "postponed" },
    { ...notice, trigger: "tidy" },
    notice,
  ];
  const failure = {
    kind: "sandbox_failure",
    ref: "failure",
    executionId: "execution",
    adapter: "local",
    buildSha: null,
    tag: "GuestThrew",
    fields: {},
    healthAlert: false,
  };
  const sandboxFailures = [{ ...failure, tag: "Melted" }, failure];
  const marker = {
    id: "marker",
    sequence: 1,
    at: 1,
    tokensBefore: null,
    tokensAfter: null,
    trigger: "tidy",
  };
  const read = readChat({
    compactionNotices,
    sandboxFailures,
    compactions: [marker],
  });
  expect(read.compactionNotices).toEqual([notice]);
  expect(read.sandboxFailures).toEqual([failure]);
  expect(read.compactions).toEqual([{ ...marker, trigger: null }]);
  // One that misses a field is refused, whatever its result says.
  const { id, ...withoutId } = { ...notice, result: "postponed" };
  expect(id).toBe("notice");
  expect(() => readChat({ compactionNotices: [withoutId] })).toThrow();
});

it("decodes bounded tool output and drops unknown wire keys", () => {
  const frame = {
    kind: "tool_output",
    activity: runningActivity,
    toolOutput: [
      {
        toolCallId: "call",
        revision: 2,
        tail: "step 2",
        droppedBytes: 0,
        totalBytes: 6,
      },
    ],
  };
  expect(parseSessionFrame(JSON.stringify(frame))).toEqual(frame);
  expect(
    parseSessionFrame(
      JSON.stringify({
        ...frame,
        toolOutput: [{ ...frame.toolOutput[0], extra: true }],
      }),
    ),
  ).toEqual(frame);
  expect(() =>
    parseSessionFrame(
      JSON.stringify({
        ...frame,
        toolOutput: [{ ...frame.toolOutput[0], tail: "a".repeat(8193) }],
      }),
    ),
  ).toThrow();
});

it("parses schema-derived Session snapshot representations", async () => {
  const snapshots = await Effect.runPromise(
    Arbitrary.sampleEffect(emptyMessageSnapshotArbitrary, {
      count: 25,
      seed: 42,
    }),
  );

  // The wire is JSON: the parser must return exactly what JSON carried, so a
  // generated -0 or an absent optional compares as its JSON form.
  for (const snapshot of snapshots) {
    const wire = JSON.stringify(snapshot);
    expect(parseSessionSnapshot(wire)).toEqual(JSON.parse(wire));
  }
});

it("parses owner inbox state and unavailable rows in Session summaries", () => {
  const sessions = [
    {
      sessionId: "queued",
      createdAt: 1,
      lastActivityAt: 2,
      title: "Waiting",
      state: "running",
    },
    {
      sessionId: "settled",
      createdAt: 3,
      lastActivityAt: 5,
      settledAt: 4,
      title: "Done",
      state: "errored",
    },
    { sessionId: "damaged", state: "unavailable" },
  ];
  expect(
    parseSessionSummaryPage(JSON.stringify({ sessions, next: "cursor" })),
  ).toEqual({ sessions, next: "cursor" });
  for (const invalid of [
    {
      sessionId: "missing",
      createdAt: 1,
      lastActivityAt: 2,
      title: "No state",
    },
    {
      sessionId: "no-text",
      createdAt: 1,
      lastActivityAt: 2,
      title: "A state that is no text",
      state: 7,
    },
    { sessionId: "", state: "unavailable" },
    { sessionId: "bare", state: "resting" },
  ])
    expect(() =>
      parseSessionSummaryPage(JSON.stringify({ sessions: [invalid] })),
    ).toThrow();
});

it("reads an extension in an unknown state as not active, and says why", () => {
  const reason = "This version does not know the state it is in";
  const running = { status: "running", revision: "r1", value: { on: true } };
  const snapshot = {
    ...sessionSnapshot({ sessionId: "later" }),
    extensions: {
      later: { status: "dreaming", revision: "r2", value: { on: true } },
      running,
    },
  };
  expect(parseSessionSnapshot(JSON.stringify(snapshot)).extensions).toEqual({
    later: { status: "stopped", revision: "r2", reason },
    running,
  });
  expect(() =>
    parseSessionSnapshot(
      JSON.stringify({
        ...snapshot,
        extensions: { bare: { status: "dreaming" } },
      }),
    ),
  ).toThrow();
  const status = {
    id: "goal",
    version: "1",
    revision: "r1",
    status: "running",
    reason: null,
    stoppedAt: null,
  };
  expect(
    parseExtensionStatuses(
      JSON.stringify([{ ...status, status: "dreaming" }, status]),
    ),
  ).toEqual([{ ...status, status: "stopped", reason }, status]);
});

it("keeps a waiting prompt whose delivery it does not know", () => {
  const prompt = {
    commandId: "c",
    requestId: "r",
    text: "Later",
    delivery: "whisper",
  };
  const snapshot = {
    ...sessionSnapshot({ sessionId: "later" }),
    pending: { total: 1, prompts: [prompt], hasMore: false },
  };
  const read = { ...prompt, delivery: "unknown" };
  expect(
    parseSessionSnapshot(JSON.stringify(snapshot)).pending.prompts,
  ).toEqual([read]);
  expect(parseLatestPendingPrompt(JSON.stringify(prompt))).toEqual(read);
  expect(() =>
    parseLatestPendingPrompt(JSON.stringify({ ...prompt, delivery: 7 })),
  ).toThrow();
});

it("lists a conversation in a state of a later host without claiming one", () => {
  const known = {
    sessionId: "known",
    createdAt: 1,
    lastActivityAt: 2,
    title: "Known",
    state: "done",
  };
  const later = { ...known, sessionId: "later", title: "Later" };
  expect(
    parseSessionSummaryPage(
      JSON.stringify({ sessions: [{ ...later, state: "resting" }, known] }),
    ).sessions,
  ).toEqual([{ ...later, state: "unknown" }, known]);
});

it("requires the current admission projection instead of silently reading an old snapshot", () => {
  expect(() =>
    parseSessionSnapshot(
      JSON.stringify({
        sessionId: "old",
        cursor: null,
        hasMore: false,
        messages: [],
        terminals: [],
        status: "idle",
        toolOutput: [],
        progress: null,
      }),
    ),
  ).toThrow();
});

it("parses accepted, known-too-late and unknown cancellation outcomes", () => {
  expect(
    parseCancelResult(JSON.stringify({ status: "accepted", commandId: "a" })),
  ).toEqual({ status: "accepted", commandId: "a" });
  expect(
    parseCancelResult(JSON.stringify({ status: "too_late", commandId: "a" })),
  ).toEqual({ status: "too_late", commandId: "a" });
  expect(parseCancelResult('{"status":"unknown"}')).toEqual({
    status: "unknown",
  });
  expect(() => parseCancelResult('{"status":"too_late"}')).toThrow();
  expect(() =>
    parseCancelResult(JSON.stringify({ status: "conflict", commandId: "a" })),
  ).toThrow();
});

it("requires an exact nonnegative integer pending total on the public wire", () => {
  const snapshot = sessionSnapshot();
  for (const total of [undefined, -1, 1.5])
    expect(() =>
      parseSessionSnapshot(
        JSON.stringify({
          ...snapshot,
          pending: { prompts: [], hasMore: false, total },
        }),
      ),
    ).toThrow();
  expect(
    parseSessionSnapshot(
      JSON.stringify({
        ...snapshot,
        pending: { prompts: [], hasMore: true, total: 201 },
      }),
    ).pending.total,
  ).toBe(201);
});

it("requires the owner-issued id on a queued activity", () => {
  const snapshot = (queue: Json) =>
    JSON.stringify({
      pending: { total: 0, prompts: [], hasMore: false },
      sessionId: "queued",
      cursor: null,
      hasMore: false,
      messages: [],
      terminals: [],
      activity: { ...idleActivity, queue },
      toolOutput: [],
      progress: null,
      extensions: {},
      attention: [],
    });
  expect(
    parseSessionSnapshot(
      snapshot({ state: "queued", commandId: "command-1", runningWork: null }),
    ).activity.queue,
  ).toEqual({ state: "queued", commandId: "command-1", runningWork: null });
  expect(() => parseSessionSnapshot(snapshot({ state: "queued" }))).toThrow();
  for (const phase of [
    "thinking",
    "streaming",
    "running_tool",
    "waiting_on_you",
    "cancelling",
  ]) {
    const queue = {
      state: "queued",
      commandId: "command-1",
      runningWork: { phase },
    };
    expect(parseSessionSnapshot(snapshot(queue)).activity.queue).toEqual(queue);
    const activityFrame = {
      kind: "activity",
      activity: { ...idleActivity, queue },
    };
    expect(parseSessionFrame(JSON.stringify(activityFrame))).toEqual(
      activityFrame,
    );
  }
  expect(() =>
    parseSessionSnapshot(snapshot({ state: "queued", commandId: "command-1" })),
  ).toThrow();
  expect(() =>
    parseSessionSnapshot(
      snapshot({
        state: "queued",
        commandId: "command-1",
        runningWork: { kind: "session", sessionId: "a", title: "" },
      }),
    ),
  ).toThrow();
  expect(() =>
    parseSessionSnapshot(
      snapshot({
        state: "queued",
        commandId: "command-1",
        runningWork: { kind: "session", sessionId: "a", commandId: "running" },
      }),
    ),
  ).toThrow();
  for (const runningWork of [
    {},
    { phase: null },
    { kind: "host", lane: "delivery", jobId: "mail-1" },
  ])
    expect(() =>
      parseSessionSnapshot(
        snapshot({ state: "queued", commandId: "command-1", runningWork }),
      ),
    ).toThrow();
});

it("parses owner-issued command identities without accepting caller request identities", () => {
  expect(
    parseAccepted(JSON.stringify({ status: "accepted", commandId: "work-1" })),
  ).toEqual({
    status: "accepted",
    commandId: "work-1",
  });
  expect(() =>
    parseAccepted(
      JSON.stringify({ status: "accepted", requestId: "caller-1" }),
    ),
  ).toThrow();
});

it("keeps pending prompt delivery in the canonical wire projection", () => {
  const snapshot = {
    sessionId: "pending-delivery",
    cursor: null,
    hasMore: false,
    messages: [],
    terminals: [],
    pending: {
      total: 2,
      prompts: [
        {
          commandId: "steer-command",
          requestId: "steer-request",
          text: "Change course",
          delivery: "steer",
        },
        {
          commandId: "follow-up-command",
          requestId: "follow-up-request",
          text: "After this run",
          delivery: "followUp",
        },
      ],
      hasMore: false,
    },
    activity: runningActivity,
    toolOutput: [],
    progress: null,
    extensions: {},
    attention: [],
  } as const;
  expect(parseSessionSnapshot(JSON.stringify(snapshot))).toEqual(snapshot);
  expect(() =>
    parseSessionSnapshot(
      JSON.stringify({
        ...snapshot,
        pending: {
          total: 1,
          prompts: [
            {
              commandId: "missing-delivery",
              requestId: "missing-delivery-request",
              text: "No policy",
            },
          ],
          hasMore: false,
        },
      }),
    ),
  ).toThrow();
});

it("rejects a pending prompt without its caller request identity", () => {
  expect(() =>
    parseSessionSnapshot(
      JSON.stringify({
        ...sessionSnapshot(),
        pending: {
          total: 1,
          hasMore: false,
          prompts: [
            {
              commandId: "owned-command",
              text: "No request identity",
              delivery: "followUp",
            },
          ],
        },
      }),
    ),
  ).toThrow();
});

it("carries an extension's advertised catalog through the Session wire", () => {
  const snapshot = {
    sessionId: "catalog",
    cursor: null,
    hasMore: false,
    messages: [],
    terminals: [],
    pending: { total: 0, prompts: [], hasMore: false },
    activity: idleActivity,
    toolOutput: [],
    progress: null,
    attention: [],
    extensions: {
      "test-hello": {
        status: "running",
        revision: "sha256:0",
        value: null,
        catalog: { protocol: "whistle.catalog/v1", commands: [] },
      },
      "test-plain": { status: "running", revision: "sha256:1", value: null },
    },
  } as const;
  expect(parseSessionSnapshot(JSON.stringify(snapshot))).toEqual(snapshot);
});

it("drops undeclared diagnostic fields at snapshot and frame boundaries", () => {
  const diagnostic = {
    kind: "sandbox_failure",
    ref: "failure-1",
    executionId: "execution-1",
    adapter: "local",
    buildSha: null,
    tag: "GuestThrew",
    fields: { message: "guest failed" },
    healthAlert: false,
  };
  const baseline = sessionSnapshot();
  const snapshot = { ...baseline, sandboxFailures: [diagnostic] };
  const update = {
    kind: "update",
    delivery: "live",
    cursor: null,
    messages: [],
    terminals: [],
    sandboxFailures: [diagnostic],
    pending: baseline.pending,
    activity: baseline.activity,
    extensions: baseline.extensions,
    attention: [],
  };
  expect(
    parseSessionSnapshot(JSON.stringify(snapshot)).sandboxFailures,
  ).toEqual([diagnostic]);
  expect(parseSessionFrame(JSON.stringify(update))).toEqual(update);
  const laterDiagnostic = { ...diagnostic, unexpected: true };
  const invalidDiagnostic = { ...diagnostic, healthAlert: "no" };
  expect(
    parseSessionSnapshot(
      JSON.stringify({ ...snapshot, sandboxFailures: [laterDiagnostic] }),
    ).sandboxFailures,
  ).toEqual([diagnostic]);
  expect(
    parseSessionFrame(
      JSON.stringify({ ...update, sandboxFailures: [laterDiagnostic] }),
    ),
  ).toEqual(update);
  expect(() =>
    parseSessionSnapshot(
      JSON.stringify({ ...snapshot, sandboxFailures: [invalidDiagnostic] }),
    ),
  ).toThrow();
  expect(() =>
    parseSessionFrame(
      JSON.stringify({ ...update, sandboxFailures: [invalidDiagnostic] }),
    ),
  ).toThrow();
  expect(() =>
    parseSessionFrame(
      JSON.stringify({
        kind: "reset",
        reason: "history_unavailable",
        cursor: null,
        baseline: { ...snapshot, sandboxFailures: [invalidDiagnostic] },
      }),
    ),
  ).toThrow();
});

it("preserves opaque host metadata on pending prompts across the JSON boundary", () => {
  const meta = {
    author: {
      kind: "channel",
      channel: "visitor",
      id: "visitor-one",
      name: "Visitor one",
    },
  };
  const snapshot = {
    ...sessionSnapshot(),
    pending: {
      total: 1,
      hasMore: false,
      prompts: [
        {
          commandId: "pending-one",
          requestId: "pending-request",
          text: "hello",
          delivery: "followUp",
          meta,
        },
      ],
    },
  };
  expect(
    parseSessionSnapshot(JSON.stringify(snapshot)).pending.prompts[0],
  ).toEqual(snapshot.pending.prompts[0]);
});

it("decodes unknown request resolution without inventing a command identity", () => {
  expect(parseWithdrawResult('{"status":"unknown"}')).toEqual({
    status: "unknown",
  });
  expect(
    parseWithdrawResult('{"status":"accepted","commandId":"owner-command"}'),
  ).toEqual({ status: "accepted", commandId: "owner-command" });
  expect(() => parseWithdrawResult('{"status":"withdrawn"}')).toThrow();
});

it("retains unknown compaction counts without inventing token totals", () => {
  const marker = {
    id: "compact",
    sequence: 1,
    at: 1,
    tokensBefore: null,
    tokensAfter: 80,
    trigger: null,
  };
  const snapshot = sessionSnapshot({ compactions: [marker] });
  expect(parseSessionSnapshot(JSON.stringify(snapshot)).compactions).toEqual([
    marker,
  ]);
});
