import { InputSourceSchema } from "../../input-source.js";
import {
  jsonValue,
  textContent,
  imageContent,
  StoredToolCallSchema,
  usage,
  userMessage,
  promptMessage,
  StoredPiMessageSchema,
} from "@fungi.computer/session-wire/messages";

import { CompactionInstructionsSchema } from "@fungi.computer/session-wire/client-boundary";
import {
  HostMetaSchema,
  type HostMetaOptions,
} from "@fungi.computer/session-wire/host-meta";
import type { ModelMessage } from "@fungi.computer/session-wire";
import {
  OPERATOR_LINE_MARKER,
  userContextMessage,
  VerifiedAgentReplySchema,
} from "./agent-reply.js";
import { SandboxFailureEventSchema } from "@fungi.computer/mycelium/sandbox-failure-event";

import {
  lateToolResultMessage,
  type JsonValue,
  type MuleIdentity,
  type AssistantMessage,
  type UserMessage,
} from "@fungi.computer/mule/effect";
import * as Schema from "effect/Schema";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";

import { ModelPreferenceSchema } from "@fungi.computer/session-wire/model-preference";
import type { RedactedOutput, RedactionCodec } from "../redaction.js";

const closed = { onExcessProperty: "error" } as const;
const encoder = new TextEncoder();

const boundedText = (maximumBytes: number) =>
  Schema.String.pipe(
    Schema.check(Schema.isMinLength(1)),
    Schema.check(
      Schema.makeFilter(
        (value) => encoder.encode(value).byteLength <= maximumBytes,
      ),
    ),
  );

const boundedId = boundedText(256);
/** An archive owner's opaque receipt: a non-empty string of at most 4096 bytes. */
export const CompactionReceiptSchema = boundedText(4096);
const digest = Schema.String.pipe(
  Schema.check(Schema.isPattern(/^[0-9a-f]{64}$/u)),
);
const causalKind = Schema.Literals([
  "run",
  "turn",
  "message",
  "tool_call",
  "tool_result",
  "terminal",
]);
const CausalIdentitySchema: Schema.Codec<MuleIdentity> = Schema.suspend(() =>
  Schema.Struct({
    kind: causalKind,
    value: boundedId,
    parent: Schema.optional(CausalIdentitySchema),
  }),
);
const LiveRetryEventSchema = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("auto_retry_start"),
    run: CausalIdentitySchema,
    attempt: Schema.Number,
    maxAttempts: Schema.Number,
    delayMs: Schema.Number,
    dueAt: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
    errorMessage: Schema.String,
    /** Only while the run waits for credit that its own calls hold. */
    longestWaitMs: Schema.optionalKey(Schema.Int),
  }),
  Schema.Struct({
    type: Schema.Literal("auto_retry_attempt"),
    run: CausalIdentitySchema,
    attempt: Schema.Number,
  }),
  Schema.Struct({
    type: Schema.Literal("auto_retry_end"),
    run: CausalIdentitySchema,
    attempt: Schema.Number,
    success: Schema.Boolean,
    finalError: Schema.optionalKey(Schema.String),
  }),
]);

/**
 * One retained Pi live-retry observation, as Woodstock stores it under its
 * `live_retry` session entry kind. Mule's retry loop (`retryAssistantCall`
 * wrapped around each assistant call in `packages/mule/src/effect.ts`)
 * produces `MuleRetryObservation`; the scoped Woodstock recorder maps it
 * using the acquired model identity before committing this exact shape.
 */
export type LiveRetryEvent = Schema.Schema.Type<typeof LiveRetryEventSchema>;
const fingerprint = Schema.String.pipe(
  Schema.check(Schema.isPattern(/^sha256:[0-9a-f]{64}$/u)),
);
/**
 * A roster fingerprint snapshot. Admission records what was offered then;
 * execution facts record what the reopened owner actually ran.
 */
const runContract = Schema.Struct({
  core: digest,
  extensions: Schema.Array(Schema.Tuple([boundedId, fingerprint])).pipe(
    Schema.check(Schema.isMaxLength(128)),
  ),
});
const StoredToolResultSchema = Schema.Struct({
  content: Schema.mutable(
    Schema.Array(Schema.Union([textContent, imageContent])),
  ),
  usage: Schema.optional(usage),
  isError: Schema.Boolean,
  terminate: Schema.optional(Schema.Boolean),
});
const common = { workId: boundedId };
/** Stored partial reply bound: the live tail's 64 KiB plus one chunk of slack. */
const partialTextBytes = 96 * 1024;

/** What started one compaction: the user, the context threshold, or an overflow. */
const CompactionTriggerSchema = Schema.Literals([
  "manual",
  "threshold",
  "overflow",
]);
/** What started one compaction. */
export type CompactionTrigger = Schema.Schema.Type<
  typeof CompactionTriggerSchema
>;

/** Closed grammar stored in one retained Session entry JSON column. */
/** A finished part of a summary that took several requests. */
const summaryPart = Schema.Struct({
  done: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  through: Schema.optionalKey(boundedId),
  summary: Schema.String,
  usage,
});

const StoredSessionEntrySchema = Schema.Union([
  Schema.Struct({
    ...common,
    kind: Schema.Literal("sandbox_failure"),
    event: SandboxFailureEventSchema,
  }),
  Schema.Struct({
    kind: Schema.Literal("document"),
    workId: Schema.Null,
    extensionId: boundedId,
    name: boundedId,
    valueJson: Schema.String,
  }),
  Schema.Struct({
    kind: Schema.Literal("model_preference"),
    workId: Schema.Null,
    preference: Schema.NullOr(ModelPreferenceSchema),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("command"),
    inputSource: Schema.optionalKey(InputSourceSchema),
    meta: Schema.optionalKey(HostMetaSchema),
    /** Present only when the host admitted this line as a verified Agent reply. */
    reply: Schema.optionalKey(VerifiedAgentReplySchema),
    delivery: Schema.optionalKey(Schema.Literals(["steer", "followUp"])),
    requestId: boundedId,
    targetWorkId: Schema.optionalKey(boundedId),
    receiptId: boundedId,
    message: userMessage,
    contract: runContract,
  }),
  // A manual compaction request: accepted Session work with no message. It
  // never enters model context, a title or the client message projection.
  Schema.Struct({
    ...common,
    kind: Schema.Literal("command"),
    inputSource: Schema.optionalKey(InputSourceSchema),
    work: Schema.Literal("compact"),
    /** The user's focus for the summary, as Pi's `/compact <instructions>`. */
    instructions: Schema.optionalKey(CompactionInstructionsSchema),
    meta: Schema.optionalKey(HostMetaSchema),
    requestId: boundedId,
    receiptId: boundedId,
    timestamp: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
    contract: runContract,
  }),
  Schema.Struct({
    kind: Schema.Literal("operator"),
    workId: Schema.Null,
    requestId: boundedId,
    author: Schema.Literal("operator"),
    meta: Schema.optionalKey(HostMetaSchema),
    message: promptMessage,
  }),
  Schema.Struct({
    kind: Schema.Literal("operator"),
    workId: Schema.Null,
    requestId: boundedId,
    author: Schema.Literal("party"),
    meta: Schema.optionalKey(HostMetaSchema),
    message: userMessage,
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("cancellation"),
    requestId: boundedId,
    receiptId: boundedId,
    targetWorkId: boundedId,
    meta: Schema.optionalKey(HostMetaSchema),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("model_selection"),
    provider: boundedId,
    model: boundedId,
    catalogRevision: boundedId,
    definitionRevision: boundedId,
    selectionPolicyRevision: boundedId,
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("run_started"),
    run: CausalIdentitySchema,
    contract: runContract,
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("turn_started"),
    run: CausalIdentitySchema,
    turn: CausalIdentitySchema,
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("compaction_wait"),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("model_wait"),
    run: CausalIdentitySchema,
    turn: CausalIdentitySchema,
    attempt: Schema.Int.pipe(Schema.check(Schema.isGreaterThan(0))),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("model_prompt"),
    run: CausalIdentitySchema,
    turn: CausalIdentitySchema,
    attempt: Schema.Number.pipe(
      Schema.check(Schema.isInt()),
      Schema.check(Schema.isGreaterThan(0)),
    ),
    contract: runContract,
    systemPrompt: Schema.String.pipe(
      Schema.check(
        Schema.makeFilter(
          (value) => encoder.encode(value).byteLength <= 1024 * 1024,
        ),
      ),
    ),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("message_start"),
    run: CausalIdentitySchema,
    turn: CausalIdentitySchema,
    message: CausalIdentitySchema,
    role: Schema.Literals(["assistant", "system", "toolResult", "user"]),
    /**
     * The newest reply text a live stream had flushed, so a crash keeps it.
     * Absent on rows written before partial text was stored and until the
     * first flush. `offset` counts text dropped before the bounded tail.
     */
    partial: Schema.optionalKey(
      Schema.Struct({
        text: Schema.String.pipe(
          Schema.check(
            Schema.makeFilter(
              (value) => encoder.encode(value).byteLength <= partialTextBytes,
            ),
          ),
        ),
        offset: Schema.Number.pipe(
          Schema.check(Schema.isInt()),
          Schema.check(Schema.isGreaterThanOrEqualTo(0)),
        ),
        /** Who was writing it; absent on rows an older release flushed. */
        model: Schema.optionalKey(
          Schema.Struct({
            api: boundedId,
            provider: boundedId,
            id: boundedId,
          }),
        ),
      }),
    ),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("message"),
    data: Schema.optionalKey(jsonValue),
    run: CausalIdentitySchema,
    turn: CausalIdentitySchema,
    message: CausalIdentitySchema,
    value: StoredPiMessageSchema,
    /** A tool result that only says its call goes on in the background. */
    continues: Schema.optionalKey(Schema.Literal(true)),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("tool_intent"),
    replay: Schema.Literals(["safe", "unsafe"]).pipe(
      Schema.withDecodingDefaultType(Effect.succeed("unsafe" as const)),
    ),
    contract: runContract,
    run: CausalIdentitySchema,
    turn: CausalIdentitySchema,
    toolCall: CausalIdentitySchema,
    call: StoredToolCallSchema,
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("tool_outcome"),
    data: Schema.optionalKey(jsonValue),
    run: CausalIdentitySchema,
    turn: CausalIdentitySchema,
    toolCall: CausalIdentitySchema,
    call: StoredToolCallSchema,
    result: StoredToolResultSchema,
    /** The call goes on in the background; a `tool_late_result` follows. */
    continues: Schema.optionalKey(Schema.Literal(true)),
  }),
  // What a call that went on in the background came to. The answer it was
  // given first is never rewritten: this row names that call and stands for
  // the message the model read, `lateToolResultMessage`.
  Schema.Struct({
    ...common,
    kind: Schema.Literal("tool_late_result"),
    data: Schema.optionalKey(jsonValue),
    run: CausalIdentitySchema,
    turn: CausalIdentitySchema,
    toolCall: CausalIdentitySchema,
    call: StoredToolCallSchema,
    result: StoredToolResultSchema,
    timestamp: Schema.Number,
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("live_retry"),
    event: LiveRetryEventSchema,
  }),
  // Pi Durable's compaction entry (`compaction.ts`): the summary is the
  // user message the model reads, and `head` names the first kept entry.
  // Clients render a divider from `data` and never show the summary.
  Schema.Struct({
    ...common,
    kind: Schema.Literal("compaction"),
    head: boundedId,
    model: Schema.Tuple([userMessage]),
    data: Schema.Struct({
      // Absent only on rows from before these facts were recorded; the
      // store rewrite never invents them, and every new row has both.
      reason: Schema.optionalKey(CompactionTriggerSchema),
      resumesRun: Schema.Boolean,
      tokensBefore: Schema.Number,
      /** Estimated context tokens right after this compaction. */
      tokensAfter: Schema.optionalKey(Schema.Number),
      /**
       * Whether that is enough shorter than just before to count as a
       * shortening that worked. Both sizes are estimated from the same
       * messages; `tokensBefore` may also count instructions and tools.
       */
      shortened: Schema.optionalKey(Schema.Boolean),
      usage,
      contextRevision: boundedId,
      /**
       * The archive owner's opaque receipt for this compaction, committed in
       * the same append as the transition. Absent when no handoff archived it.
       */
      receipt: Schema.optionalKey(CompactionReceiptSchema),
      details: Schema.optionalKey(
        Schema.Struct({
          readFiles: Schema.Array(Schema.String),
          modifiedFiles: Schema.Array(Schema.String),
        }),
      ),
    }),
  }),
  // The immutable selection committed before opening the summary request.
  Schema.Struct({
    ...common,
    kind: Schema.Literal("compaction_selection"),
    trigger: CompactionTriggerSchema,
    resumesRun: Schema.Boolean,
    head: boundedId,
    contextRevision: boundedId,
    model: ModelPreferenceSchema,
    prefixMessages: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
    tokensBefore: Schema.Number,
    settings: Schema.Struct({
      enabled: Schema.Boolean,
      reserveTokens: Schema.Number,
      keepRecentTokens: Schema.Number,
      backgroundTokens: Schema.Number,
    }),
    instructions: Schema.optionalKey(CompactionInstructionsSchema),
    /** Written again before each further request; the newest row stands. */
    progress: Schema.optionalKey(
      Schema.Struct({
        requests: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
        history: Schema.optionalKey(summaryPart),
        prefix: Schema.optionalKey(summaryPart),
      }),
    ),
  }),
  // A finished summary pinned before its handoff and placement (Pi Durable's
  // committed summary result). It has no model contribution: reopening after a
  // crash places this summary instead of paying for another one. Placement
  // (`compaction`) or a dropped-summary `compaction_notice` after it settles it.
  Schema.Struct({
    ...common,
    kind: Schema.Literal("compaction_checkpoint"),
    trigger: CompactionTriggerSchema,
    resumesRun: Schema.Boolean,
    /** First kept entry the summary was cut at. */
    head: boundedId,
    /** The last row the summary saw: the placed entry's `contextRevision`. */
    contextRevision: boundedId,
    summary: Schema.String,
    tokensBefore: Schema.Number,
    usage,
    details: Schema.Struct({
      readFiles: Schema.Array(Schema.String),
      modifiedFiles: Schema.Array(Schema.String),
    }),
  }),
  // A compaction that committed nothing: a manual request with nothing to
  // summarize, any compaction that failed, or a finished summary dropped
  // unplaced: stale (its head is off the selected lineage or older than the
  // context start) or insufficient (placed, the context would still be over
  // the limit). A completed summary keeps its `usage`, including when its
  // handoff fails. Nothing to compact still refuses usage. Clients show each
  // as a result.
  Schema.Struct({
    ...common,
    kind: Schema.Literal("compaction_notice"),
    trigger: CompactionTriggerSchema,
    result: Schema.Literal("nothing_to_compact"),
    diagnostic: Schema.optionalKey(
      Schema.String.check(Schema.isMaxLength(200)),
    ),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("compaction_notice"),
    trigger: CompactionTriggerSchema,
    result: Schema.Literal("failed"),
    usage: Schema.optionalKey(usage),
    diagnostic: Schema.optionalKey(
      Schema.String.check(Schema.isMaxLength(200)),
    ),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("compaction_notice"),
    trigger: CompactionTriggerSchema,
    result: Schema.Literal("stale"),
    usage: Schema.optionalKey(usage),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("compaction_notice"),
    trigger: CompactionTriggerSchema,
    result: Schema.Literal("insufficient"),
    usage: Schema.optionalKey(usage),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("run_terminal"),
    run: CausalIdentitySchema,
    terminal: CausalIdentitySchema,
    diagnostic: Schema.optionalKey(
      Schema.String.check(Schema.isMaxLength(200)),
    ),
    outcome: Schema.Literals(["completed", "cancelled", "failed"]),
  }),
  Schema.Struct({
    ...common,
    kind: Schema.Literal("work_terminal"),
    diagnostic: Schema.optionalKey(Schema.String),
    outcome: Schema.Literals([
      "completed",
      "interrupted",
      "cancelled",
      "failed",
    ]),
  }),
]);

export type StoredSessionEntry = Schema.Schema.Type<
  typeof StoredSessionEntrySchema
>;

const equivalentEntry = Schema.toEquivalence(StoredSessionEntrySchema);

/** A placeholder without its flushed text: the message's identity alone. */
export function withoutPartial(
  entry: Extract<StoredSessionEntry, { kind: "message_start" }>,
): StoredSessionEntry {
  return {
    kind: entry.kind,
    workId: entry.workId,
    run: entry.run,
    turn: entry.turn,
    message: entry.message,
    role: entry.role,
  };
}

/** Compare the retained representation, including omission of undefined keys. */
export function sameStoredSessionEntry(
  left: StoredSessionEntry,
  right: StoredSessionEntry,
): boolean {
  return equivalentEntry(
    validateEntryJson(encodeJson(left)),
    validateEntryJson(encodeJson(right)),
  );
}

const StoredSessionEntryTextSchema = Schema.fromJsonString(
  StoredSessionEntrySchema,
);
const JsonTextSchema = Schema.fromJsonString(Schema.Unknown);
const decodeEntryJson = Schema.decodeUnknownResult(
  StoredSessionEntryTextSchema,
  closed,
);
const encodeJson = Schema.encodeSync(JsonTextSchema);
const validateEntryJson = Schema.decodeUnknownSync(
  StoredSessionEntryTextSchema,
  closed,
);

/** Accepted Session work: a prompt, or a manual compaction request. */
export type CommandSessionEntry = Extract<
  StoredSessionEntry,
  { kind: "command" }
>;

/** A manual compaction request; it carries no message. */
export type CompactCommandEntry = Extract<
  CommandSessionEntry,
  { work: "compact" }
>;

/** A prompt command: the only command that enters model context. */
export type PromptCommandEntry = Exclude<
  CommandSessionEntry,
  CompactCommandEntry
>;

/** Whether accepted work is a manual compaction request. */
export function isCompactCommand(
  entry: CommandSessionEntry,
): entry is CompactCommandEntry {
  return "work" in entry;
}

/** The prompt a command carries; a compaction request carries none. */
export function promptCommand(
  entry: StoredSessionEntry,
): PromptCommandEntry | undefined {
  return entry.kind === "command" && !isCompactCommand(entry)
    ? entry
    : undefined;
}

/** When the command was accepted, as its own data records it. */
export function commandTimestamp(entry: CommandSessionEntry): number {
  return isCompactCommand(entry) ? entry.timestamp : entry.message.timestamp;
}

export type OperatorSessionEntry = Extract<
  StoredSessionEntry,
  { kind: "operator" }
>;

/** Which operator lines the host says are the Agent's own words. */
export type AgentLinePolicy = HostMetaOptions["agentLine"];

/**
 * What a later model run sees of an operator line: a user-role note, so a
 * human's words are never presented as the model's own output. Only a line the
 * host names as the Agent's own is an assistant turn.
 */
export function operatorContextMessage(
  entry: OperatorSessionEntry,
  agentLine: AgentLinePolicy,
): UserMessage | AssistantMessage {
  if (entry.author === "operator" && agentLine?.(entry.meta) === true)
    return operatorAssistantMessage(entry);
  if (entry.author === "party") return userContextMessage(entry.message);
  // Neutralized before the mark is added, so only this line carries it.
  const said = userContextMessage({
    role: "user",
    content: entry.message.content,
    timestamp: entry.message.timestamp,
  });
  return {
    ...said,
    content: Array.isArray(said.content)
      ? [{ type: "text", text: OPERATOR_LINE_MARKER }, ...said.content]
      : `${OPERATOR_LINE_MARKER}\n${said.content}`,
  };
}

/**
 * Several providers refuse a transcript that opens with an assistant turn, so
 * one that would is told how the conversation began.
 */
export function agentSpokeFirstMessage(timestamp: number): UserMessage {
  return userContextMessage({
    role: "user",
    content:
      "[The person opened this conversation. You spoke first; their reply follows.]",
    timestamp,
  });
}

/**
 * What a model run sees of an accepted command: its stored user line, wrapped
 * as a verified Agent reply only when the host admitted it as one.
 */
export function commandContextMessage(entry: PromptCommandEntry): UserMessage {
  return userContextMessage(entry.message, entry.reply);
}

/**
 * What a client sees of an operator line: the party's words as a user
 * message, the operator's as an assistant message from provider `operator`.
 */
export function operatorClientMessage(
  entry: OperatorSessionEntry,
): ModelMessage {
  return entry.author === "party"
    ? entry.message
    : operatorAssistantMessage(entry);
}

function operatorAssistantMessage(
  entry: Extract<OperatorSessionEntry, { author: "operator" }>,
): AssistantMessage {
  const zero = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 };
  return {
    role: "assistant",
    content: [{ type: "text", text: entry.message.content }],
    api: "operator",
    provider: "operator",
    model: "operator",
    usage: {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 0,
      cost: zero,
    },
    stopReason: "stop",
    timestamp: entry.message.timestamp,
  };
}

/** Decode the one JSON representation admitted by retained Session storage. */
export function decodeStoredSessionEntry(value: string) {
  return Result.map(decodeEntryJson(value), (entry) =>
    entry.kind === "command" &&
    !isCompactCommand(entry) &&
    entry.delivery === undefined
      ? { ...entry, delivery: "followUp" as const }
      : entry,
  );
}

/**
 * Kinds that carry model, tool or extension output. Commands and operator
 * lines get no write redaction: intake refuses a secret in a person's prompt,
 * operator or party line and compaction focus before admission, while Agent
 * mail and extension prompts are stored as sent. Lifecycle kinds carry only
 * closed identities and diagnostics.
 */
export type OutputKind =
  | "message"
  | "message_start"
  | "model_prompt"
  | "tool_intent"
  | "tool_outcome"
  | "tool_late_result"
  | "compaction"
  | "compaction_checkpoint"
  | "sandbox_failure";

/**
 * What a store write accepts: an output entry only after the host's Vault
 * matcher redacted it (or it is bytes already retained), never fresh output.
 */
export type PersistableSessionEntry =
  | Exclude<StoredSessionEntry, { kind: OutputKind }>
  | RedactedOutput<Extract<StoredSessionEntry, { kind: OutputKind }>>;

function isEntryKind<K extends StoredSessionEntry["kind"]>(
  entry: StoredSessionEntry,
  kind: K,
): entry is Extract<StoredSessionEntry, { kind: K }> {
  return entry.kind === kind;
}

/**
 * One entry kind's JSON codec, so redaction runs through the retained
 * grammar and returns the same kind; anything else refuses.
 */
export function entryCodec<K extends StoredSessionEntry["kind"]>(
  kind: K,
): RedactionCodec<Extract<StoredSessionEntry, { kind: K }>> {
  return {
    encode: (entry) => encodeJson(entry),
    decode: (text) => {
      const entry = validateEntryJson(text);
      if (isEntryKind(entry, kind)) return entry;
      throw new TypeError("A redacted Session entry changed its kind");
    },
  };
}

/** The message a late result put before the model, exactly as the run built it. */
export function lateResultContextMessage(
  entry: Extract<StoredSessionEntry, { kind: "tool_late_result" }>,
): UserMessage {
  return lateToolResultMessage(entry.call, entry.result, entry.timestamp);
}

const JsonValueTextSchema = Schema.fromJsonString(jsonValue);
/** Tool and message application data, through its own JSON grammar. */
export const jsonValueCodec: RedactionCodec<JsonValue> = {
  encode: Schema.encodeSync(JsonValueTextSchema),
  decode: Schema.decodeUnknownSync(JsonValueTextSchema),
};

/** Serialize Pi's JSON representation, then validate the retained entry. */
export function encodeStoredSessionEntry(
  entry: PersistableSessionEntry,
): string {
  const encoded = encodeJson(entry);
  validateEntryJson(encoded);
  return encoded;
}
