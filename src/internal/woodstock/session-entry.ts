import { CompactionInstructionsSchema } from "../client-boundary.js";
import { HostMetaSchema } from "../host-meta.js";
import type { ModelMessage } from "../../client.js";
import { userContextMessage, VerifiedAgentReplySchema } from "./agent-reply.js";
import { SandboxFailureEventSchema } from "@fungi.computer/mycelium/sandbox-failure-event";
import { ModelFailureSchema } from "@fungi.computer/mule/effect";
import type {
  AssistantMessage,
  ImageContent,
  JsonValue,
  SystemMessage,
  MuleIdentity,
  TextContent,
  ThinkingContent,
  ToolCall,
  ToolResultMessage,
  Usage,
  UserMessage,
} from "@fungi.computer/mule/effect";
import * as Schema from "effect/Schema";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";

import { ModelPreferenceSchema } from "../model-preference.js";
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
const jsonValue: Schema.Codec<JsonValue> = Schema.suspend(() =>
  Schema.Union([
    Schema.String,
    Schema.Number,
    Schema.Boolean,
    Schema.Null,
    Schema.Array(jsonValue),
    Schema.Record(Schema.String, jsonValue),
  ]),
);
const textContent: Schema.Codec<TextContent> = Schema.Struct({
  type: Schema.Literal("text"),
  text: Schema.String,
  textSignature: Schema.optionalKey(Schema.String),
});
const thinkingContent: Schema.Codec<ThinkingContent> = Schema.Struct({
  type: Schema.Literal("thinking"),
  thinking: Schema.String,
  thinkingSignature: Schema.optionalKey(Schema.String),
  redacted: Schema.optionalKey(Schema.Boolean),
});
const imageContent: Schema.Codec<ImageContent> = Schema.Struct({
  type: Schema.Literal("image"),
  data: Schema.String,
  mimeType: Schema.String,
});
const StoredToolCallSchema: Schema.Codec<ToolCall> = Schema.Struct({
  type: Schema.Literal("toolCall"),
  id: Schema.String,
  name: Schema.String,
  arguments: Schema.Record(Schema.String, jsonValue),
  thoughtSignature: Schema.optionalKey(Schema.String),
  namespace: Schema.optionalKey(Schema.String),
  argumentsError: Schema.optionalKey(Schema.String),
});
/** Provider-native usage grammar shared by stored messages and settlement facts. */
export const usage: Schema.Codec<Usage> = Schema.Struct({
  input: Schema.Number,
  output: Schema.Number,
  cacheRead: Schema.Number,
  cacheWrite: Schema.Number,
  cacheWrite1h: Schema.optionalKey(Schema.Number),
  reasoning: Schema.optionalKey(Schema.Number),
  totalTokens: Schema.Number,
  cost: Schema.Struct({
    input: Schema.Number,
    output: Schema.Number,
    cacheRead: Schema.Number,
    cacheWrite: Schema.Number,
    total: Schema.Number,
    totalFromProvider: Schema.optionalKey(Schema.Boolean),
  }),
});
const userMessage: Schema.Codec<UserMessage> = Schema.Struct({
  role: Schema.Literal("user"),
  content: Schema.Union([
    Schema.String,
    Schema.mutable(Schema.Array(Schema.Union([textContent, imageContent]))),
  ]),
  timestamp: Schema.Number,
});
const promptMessage = Schema.Struct({
  role: Schema.Literal("user"),
  content: Schema.String,
  timestamp: Schema.Number,
});
type StoredPiTool = NonNullable<SystemMessage["toolsAdded"]>[number];
const storedToolParameters: Schema.Codec<StoredPiTool["parameters"]> =
  Schema.Record(Schema.String, jsonValue);
const storedToolSampling: Schema.Codec<
  NonNullable<StoredPiTool["constrainedSampling"]>
> = Schema.Union([
  Schema.Literal(false),
  Schema.Struct({
    type: Schema.Literal("json_schema"),
    strict: Schema.Literals(["prefer", "require"]),
  }),
  Schema.Struct({
    type: Schema.Literal("grammar"),
    variants: Schema.Struct({
      openai_lark: Schema.optionalKey(Schema.String),
      openai_regex: Schema.optionalKey(Schema.String),
    }),
  }),
]);
const storedPiTool: Schema.Codec<StoredPiTool> = Schema.Struct({
  name: Schema.String,
  description: Schema.String,
  parameters: storedToolParameters,
  constrainedSampling: Schema.optionalKey(storedToolSampling),
});
const systemMessage: Schema.Codec<SystemMessage> = Schema.Struct({
  role: Schema.Literal("system"),
  content: Schema.Union([
    Schema.String,
    Schema.mutable(Schema.Array(textContent)),
  ]),
  sections: Schema.optionalKey(
    Schema.Record(Schema.String, Schema.Union([Schema.String, Schema.Null])),
  ),
  toolsAdded: Schema.optionalKey(Schema.mutable(Schema.Array(storedPiTool))),
  toolsRemoved: Schema.optionalKey(
    Schema.mutable(Schema.Array(Schema.Struct({ name: Schema.String }))),
  ),
  timestamp: Schema.Number,
});
const assistantMessage: Schema.Codec<AssistantMessage> = Schema.Struct({
  role: Schema.Literal("assistant"),
  content: Schema.mutable(
    Schema.Array(
      Schema.Union([textContent, thinkingContent, StoredToolCallSchema]),
    ),
  ),
  api: Schema.String,
  provider: Schema.String,
  model: Schema.String,
  responseModel: Schema.optionalKey(Schema.String),
  responseId: Schema.optionalKey(Schema.String),
  diagnostics: Schema.optionalKey(
    Schema.mutable(
      Schema.Array(
        Schema.Struct({
          type: Schema.String,
          timestamp: Schema.Number,
          error: Schema.optionalKey(
            Schema.Struct({
              name: Schema.optionalKey(Schema.String),
              message: Schema.String,
              stack: Schema.optionalKey(Schema.String),
              code: Schema.optionalKey(
                Schema.Union([Schema.String, Schema.Number]),
              ),
            }),
          ),
          details: Schema.optionalKey(Schema.Record(Schema.String, jsonValue)),
        }),
      ),
    ),
  ),
  usage,
  stopReason: Schema.Literals([
    "pending",
    "stop",
    "length",
    "toolUse",
    "error",
    "aborted",
    "deferred",
  ]),
  deferred: Schema.optionalKey(
    Schema.Struct({
      provider: Schema.String,
      modelId: Schema.String,
      api: Schema.String,
      id: Schema.String,
      expiresAt: Schema.optionalKey(Schema.Number),
      pollAfterMs: Schema.optionalKey(Schema.Number),
      data: Schema.optionalKey(jsonValue),
    }),
  ),
  errorMessage: Schema.optionalKey(Schema.String),
  providerError: Schema.optionalKey(Schema.String),
  modelFailure: Schema.optionalKey(ModelFailureSchema),
  rawStopReason: Schema.optionalKey(Schema.String),
  providerThinkingLevel: Schema.optionalKey(Schema.String),
  endTurn: Schema.optionalKey(Schema.Boolean),
  timestamp: Schema.Number,
  durationMs: Schema.optionalKey(Schema.Number),
});
const toolResultMessage: Schema.Codec<Omit<ToolResultMessage, "details">> =
  Schema.Struct({
    role: Schema.Literal("toolResult"),
    toolCallId: Schema.String,
    toolName: Schema.String,
    content: Schema.mutable(
      Schema.Array(Schema.Union([textContent, imageContent])),
    ),
    usage: Schema.optionalKey(usage),
    isError: Schema.Boolean,
    timestamp: Schema.Number,
    durationMs: Schema.optionalKey(Schema.Number),
  });

/** Model content only; application data is carried by the surrounding entry. */
export const StoredPiMessageSchema: Schema.Codec<ModelMessage> = Schema.Union([
  systemMessage,
  userMessage,
  assistantMessage,
  toolResultMessage,
]);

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
    author: Schema.Literals(["operator", "party"]),
    meta: Schema.optionalKey(HostMetaSchema),
    message: promptMessage,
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

/**
 * What a later model run sees of an operator line: always a user-role note,
 * so a human's words are never presented as the model's own output.
 */
export function operatorContextMessage(
  entry: OperatorSessionEntry,
): UserMessage {
  return userContextMessage(
    entry.author === "party"
      ? entry.message
      : {
          role: "user",
          content: `[A human operator replied to the user on your behalf]\n${entry.message.content}`,
          timestamp: entry.message.timestamp,
        },
  );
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
  if (entry.author === "party") return entry.message;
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
