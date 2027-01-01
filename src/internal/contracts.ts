import type { TurnObserver } from "./turn-observation.js";
import type { ShiitakeError } from "@fungi.computer/session-wire/errors";
import type { InputSource } from "../input-source.js";
import type { HostMetaOptions } from "@fungi.computer/session-wire/host-meta";
import type { SessionAgent } from "@fungi.computer/session-wire";
import type {
  GrantsDelivery,
  GrantsDeliveryResult,
} from "./woodstock/index.js";
import { type Json } from "@fungi.computer/session-wire/extensions";
import type { ExtensionRosterV0 } from "../extensions.js";
import type {
  Api,
  AssistantMessage,
  Model,
  MuleStreamFunction,
  ProviderRejection,
} from "@fungi.computer/mule/effect";
import type {
  AccessOptions,
  CapabilitySession,
  CapabilitySource,
  ExecutionOptions,
  ModuleRegistration,
  Sandbox,
} from "@fungi.computer/mycelium";

import type { ModelPreference } from "@fungi.computer/session-wire/model-preference";

import type {
  WatchdogSqliteValue,
  WatchdogExecutor,
  WatchdogOptions,
  WatchdogTransactionalProjection,
  WatchdogReadResult,
  WatchdogTickResult,
  WatchdogSqliteRow,
  WatchdogSqliteOwner,
  WatchdogSqliteCursor,
} from "@fungi.computer/watchdog";
export { watchdogSqliteRowSchema as sqliteRowSchema } from "@fungi.computer/watchdog";

/** Native SQLite scalar and row grammar shared with the work queue owner. */
export type SqliteValue = WatchdogSqliteValue;
/** Raw row grammar shared by Woodstock and Watchdog. */
export type SqliteRow = WatchdogSqliteRow;

/** Native rows stay raw until the query's maintained schema decodes them. */
export type SqliteCursor = WatchdogSqliteCursor &
  Readonly<{
    /** Return one raw row or throw when none exists. */
    one: () => SqliteRow;
  }>;

/** Synchronous SQL and transactions held by the surrounding runtime. */
export type SqliteOwner = Omit<WatchdogSqliteOwner, "sql"> &
  Readonly<{
    /** Native synchronous SQL, returning raw rows for the query owner to decode. */
    sql: Readonly<{
      /** Execute a statement with SQLite scalar bindings. */
      exec: (statement: string, ...bindings: SqliteValue[]) => SqliteCursor;
    }>;
    /**
     * How the host names this store when Woodstock refuses part of it, so its
     * operator knows which store to act on: its Durable Object or its file.
     * Absent is "Woodstock store".
     */
    storeName?: string;
  }>;

/**
 * `credit_on_hold`: other calls hold the payer's credit and may give it back.
 * `credit_short`: the payer has too little credit for this call;
 * `credit_short_smallest`: and no cheaper model exists.
 */
export type NotSentReason =
  "credit_on_hold" | "credit_short" | "credit_short_smallest" | "refused";

/** Acquired Pi model and optional explicit Pi stream function. */
export type ModelAcquisition = Readonly<{
  /** Exact Pi model selected for this run. */
  model: Model<Api>;
  /** Effective public selection, including host-inherited effort when present. */
  preference?: ModelPreference;
  /** A host admission refusal, retained so metadata reads cannot expose its placeholder model. */
  refusal?: ShiitakeError;
  /** Optional explicit Pi stream function for custom providers and tests. */
  stream?: MuleStreamFunction;
  /** Typed retry decision for this door's exact message; unknown means false. */
  retryable: (message: AssistantMessage) => boolean;
  /** May a request cut off by a run's own limits be sent, and paid for, again? Absent means no. */
  retryAfterLimit?: boolean;
  /** Provider's bounded Retry-After for a clean HTTP refusal, if reported. */
  retryAfterMs?: (message: AssistantMessage) => number | undefined;
  /**
   * Describe only a failure message produced by this acquired model door.
   * Return its owner-authored safe reason, never arbitrary SDK error prose.
   * Unknown messages must return undefined.
   */
  failureReason?: (message: AssistantMessage) => string | undefined;
  /** Why this door sent nothing for this message, so it cost nothing. */
  notSent?: (message: AssistantMessage) => NotSentReason | undefined;
  /**
   * Calls this door sent whose reader left, as when a message sent now cuts an
   * answer. They keep credit on hold until their cost is known.
   */
  leftCalls?: Readonly<{
    /** The longest such a call holds credit, counted from when it was sent. */
    longestMs: number;
    /** True while there is such a call that `settled` has not waited for. */
    mayHoldCredit: () => boolean;
    /** Resolves once those calls hold no credit, or a hold lasts too long. */
    settled: (signal: AbortSignal) => Promise<void>;
  }>;
  /** Bounded provider facts for this door's exact failure, never SDK prose. */
  rejection?: (message: AssistantMessage) => ProviderRejection | undefined;
  /** Provider prose for this door's exact failed turn; never a diagnostic. */
  providerError?: (message: AssistantMessage) => string | undefined;
  /** Release the acquired model resources. */
  release: () => Promise<void>;
}>;

/** A run's own model calls whose end nobody has read, kept across restarts. */
export type RunModelCalls = Readonly<{
  /** Calls stored before this start that may still hold credit. */
  unread: readonly Readonly<{ requestId: string; sentAt: number }>[];
  /** Store a call before it is sent. */
  sending: (requestId: string) => void;
  /** Forget a call whose end was read, or that holds nothing any more. */
  ended: (requestId: string) => void;
}>;

/** Deterministic host seam for model selection and ready egress. */
export type ModelSource = Readonly<{
  /** Acquire one selection and its request-scoped egress. */
  acquire: (
    input: Readonly<{
      sessionId: string;
      /** Exact accepted work; absent for selection-only reads. */
      commandId?: string;
      /** Present for a run: where this door records what it sends. */
      calls?: RunModelCalls;
      preference: ModelPreference | null;
      signal: AbortSignal;
    }>,
  ) => Promise<ModelAcquisition>;
  /**
   * Read the context window of the model a run would select now, without
   * contacting the provider. Null when the model has none; a source without
   * this reader leaves the window unknown.
   */
  describe?: (
    input: Readonly<{
      sessionId: string;
      preference: ModelPreference | null;
      signal: AbortSignal;
    }>,
  ) => Promise<ModelDescription>;
}>;

/** What a Session's footer may know about its selected model. */
export type ModelDescription = Readonly<{ contextWindow: number | null }>;

/** Immutable instruction snapshot captured for one run. */
export type InstructionSnapshot = Readonly<{
  /** Revision of the captured instruction inputs. */
  revision: string;
  /** Bounded instruction text for one run. */
  text: string;
  /** Capability modules captured with this instruction snapshot. */
  modules?: readonly ModuleRegistration[];
  /** Release run-scoped host resources after the accepted run settles. */
  release?: () => void;
}>;

/** Host seam for one bounded instruction snapshot. */
export type InstructionSource = Readonly<{
  /** Load the session's bounded instruction snapshot. */
  load: (
    input: Readonly<{
      sessionId: string;
      commandId: string;
      signal: AbortSignal;
    }>,
  ) => Promise<InstructionSnapshot>;
}>;

/** Mycelium construction inputs captured by the Shiitake-owned run scope. */
export type ToolSource = Readonly<{
  /** Host-owned limit for one scoped tool invocation. */
  execution?: ExecutionOptions;
  /** Mycelium module descriptors visible in the run scope. */
  modules?: readonly ModuleRegistration[];
  /**
   * Dynamic host capability projections acquired by Mycelium. Each run acquires
   * them with its Session in `context.session`, so a host projects only what
   * that Session is permitted to use.
   */
  sources?: readonly CapabilitySource[];
  /** Sandbox used by the scoped capability surface. */
  sandbox: Sandbox;
  /**
   * The Agent-wide access defaults for every tool of the run, as data. A
   * Session's grants the host delivered with the owner's `grants.deliver` override
   * the default key by key. Mycelium reads them at every call; Shiitake never
   * interprets them. Absent is full access.
   */
  access?: ToolAccess;
  /** The host's last word on each tool call, for the work making it. */
  hold?: HoldToolCall;
  /**
   * After a restart, say what became of a tool call that had started and is not
   * safe to replay, in plain words for the model, or `undefined` to keep the
   * default "interrupted" text. Called only for such a call; a rejection keeps
   * the default.
   */
  recoverInterruptedTool?: (
    input: Readonly<{
      sessionId: string;
      call: import("./effect-contracts.js").InterruptedToolCall;
      signal: AbortSignal;
    }>,
  ) => Promise<string | undefined>;
  /** Host report of one failed `execute`, private to the operator. */
  onSandboxFailure?: (
    event: import("@fungi.computer/mycelium").SandboxFailureEvent,
  ) => Promise<void>;
  /** Synchronous host cleanup after the tool outcome is durably recorded. */
  onToolSettled?: (
    input: Readonly<{ sessionId: string; toolCallId: string }>,
  ) => void;
}>;

/** Promise host for scheduling the opaque durable reconciler. */
export type RuntimePendingWork = Readonly<{
  /** Immediate recovery work remains subject to the host's retry cadence. */
  pending: boolean;
  /** Queued or running work is due now, besides any unsettled records. */
  queued: boolean;
  /** Earliest owner-supplied wall-clock candidate for the shared host wake. */
  nextWakeAt: number | null;
}>;

/** Promise host for scheduling the opaque durable reconciler. */
export type RuntimeHost = Readonly<{
  /** Bind independent Session and delivery passes under one wake and close owner. */
  bind: (
    input: Readonly<{
      reconcile: () => Promise<void>;
      /** Run delivery independently: a held delivery must not block Session work. */
      reconcileHost: (() => Promise<void>) | undefined;
      pendingWork: () => Promise<RuntimePendingWork>;
    }>,
  ) => Promise<
    Readonly<{
      /** Commit owner mutations together with the host wake guarantee. No external I/O. */
      commit: <A>(mutation: () => Promise<A>) => Promise<A>;
      /** Request one later reconciliation without running it inline. */
      requestWake: () => Promise<void>;
      /** Stop callbacks and release the bound host registration. */
      close: () => Promise<void>;
    }>
  >;
}>;

/**
 * A host's storage-pressure check. Shiitake owns the refusal door and the
 * typed `storage_pressure` error; the host owns the numbers behind it, such
 * as Zookeeper's budget and thresholds. While the check reports pressure,
 * new Sessions and new prompts are refused and admitted work finishes.
 */
export type StoragePressureCheck = Readonly<{
  /**
   * Whether the owner is under storage pressure now. Called only for a new
   * Session or a new prompt, never for a replay or for writes that finish
   * admitted work. A throw, such as an unreadable measurement, refuses the
   * new work with that error.
   */
  underPressure: () => boolean;
}>;

/** One model's compaction token budgets; omitted fields fall back. */
export type CompactionBudget = Readonly<{
  /** Tokens reserved for the model's response; compaction runs past window minus this. */
  reserveTokens?: number;
  /** Recent tokens kept verbatim instead of summarized. */
  keepRecentTokens?: number;
  /** Tokens before the blocking threshold at which compaction starts in the background; 0 turns it off (default 32768). */
  backgroundTokens?: number;
}>;

/**
 * Pi's compaction settings. Each budget resolves through the exact
 * `provider/modelId` override, then the ordinary value, then Pi's default
 * (16384 reserve, 20000 kept, 32768 background). `enabled` is global and governs automatic
 * compaction only; a manual compaction always runs.
 */
export type CompactionOptions = CompactionBudget &
  Readonly<{
    enabled?: boolean;
    /** Budgets keyed by exact, case-sensitive `provider/modelId`. */
    modelOverrides?: Readonly<Record<string, CompactionBudget>>;
  }>;

/** One native host lane sharing the Agent's existing Watchdog and wake owner. */
export type ShiitakeHostJobs = Readonly<{
  /** Delivery lane distinct from Session and extension timer execution. */
  lane: string;
  /** Bind the host's existing delivery owner to the shared native scheduler. */
  open: (
    runtime: Readonly<{
      transactional: WatchdogTransactionalProjection;
      readJob: (jobId: string) => Promise<WatchdogReadResult>;
      tickConcurrent: () => Promise<WatchdogTickResult>;
    }>,
  ) => Readonly<{
    execute: WatchdogExecutor;
    retryPolicy?: WatchdogOptions["retryPolicy"];
  }>;
}>;

/** Validated immutable construction bag for the durable harness. */
export type ShiitakeOptions = Readonly<{
  /** Open the native delivery lane before recovering persisted work. */
  hostJobs?: ShiitakeHostJobs;
  /**
   * The schema of the opaque metadata this host attaches to prompts and
   * operator lines. Shiitake checks, stores and returns it; the host owns its
   * grammar and may select a principal identity path for recall authorization.
   */
  meta?: HostMetaOptions;
  /** Ask the host before an extension sends a repeating prompt again. */
  holdRepeat?: HoldRepeat;
  /** Native owner storage and synchronous transaction capability. */
  store: SqliteOwner;
  /** Host storage-pressure check; absent never refuses for storage pressure. */
  storagePressure?: StoragePressureCheck;
  /**
   * Remove host receipts synchronously in the permanent deletion transaction.
   * Accepted request IDs are read lazily, only during this call. Throwing
   * rolls back both the host's local writes and the Session deletion.
   */
  deleteSessionReceipts?: (
    sessionId: string,
    requestIds: Iterable<string>,
  ) => undefined;
  /** Host-owned, synchronous admission for new Sessions and prompts only. */
  admission?: Readonly<{
    /** Check the host's current flag synchronously inside admission's transaction. */
    assertOpen: () => void;
  }>;
  /** Compaction budgets; absent uses Pi's defaults for every model. */
  compaction?: CompactionOptions;
  /** Content-free turn observations; hosts add their own correlation scope. */
  observeTurn?: TurnObserver;
  /** Runtime host that schedules the opaque durable reconciler. */
  runtime: RuntimeHost;
  /** Host model source returning Pi's own model representation. */
  model: ModelSource;
  /** Host instruction snapshot seam. */
  instructions: InstructionSource;
  /** Scoped Mycelium construction inputs, omitted when no capabilities exist. */
  tools?: ToolSource;
  /**
   * The host's explicit extension roster and grants. Required: a host with no
   * extensions passes `{ roster: [], grants: [] }`.
   */
  extensions: ExtensionRosterV0;
  /** Host presence check for routed attention. Omission or rejection means unknown. */
  recipientStatus?: (
    recipient: import("@fungi.computer/session-wire/session-attention").AttentionRecipient,
  ) => Promise<
    import("@fungi.computer/session-wire/session-attention").RecipientStatus
  >;
  /** Read the recipient's first delegator; null proves root, failure never does. */
  recipientParent?: (
    recipient: import("@fungi.computer/session-wire/session-attention").AttentionRecipient,
  ) => Promise<
    | import("@fungi.computer/session-wire/session-attention").AttentionRecipient
    | null
  >;
  /**
   * The Agent that made this one: the `createdBy` on this Agent's own record.
   * Work no Agent mail sent then belongs to that Agent, so this Agent's
   * questions and reports reach it rather than a person. Omitted for an Agent
   * a person made.
   */
  createdBy?: string;
  /**
   * The host's Vault redaction. Absent means this host stores no values.
   * Shiitake loads the matcher before a run, each tool result, a compaction
   * and a read; a rejected load withholds output and fails closed.
   */
  redaction?: Readonly<{
    /** The current matcher; a rejection fails the run or read closed. */
    load: () => Promise<SessionRedactor>;
  }>;
}>;

/** One redaction outcome; `unavailable` text is the withheld notice. */
export type SessionRedactionResult = Readonly<{
  text: string;
  status: "clean" | "redacted" | "unavailable";
}>;

/**
 * A known-value matcher the host builds from fingerprints of its stored
 * values (Veil's `@fungi.computer/veil/redaction`). It never exposes a value.
 */
export type SessionRedactor = Readonly<{
  /**
   * Whether whole text holds a stored value, for intake refusal before
   * admission. True also when the matcher is unavailable (fail closed).
   */
  contains: (text: string) => Promise<boolean>;
  /** Whole text with every stored value replaced by the mask. */
  redact: (text: string) => Promise<SessionRedactionResult>;
  /**
   * A fresh stream that holds back any text that could begin a match. Await
   * each write before the next.
   */
  stream: () => Readonly<{
    /** The settled prefix of everything written so far; the tail is held. */
    write: (chunk: string) => Promise<SessionRedactionResult>;
    /** The held tail, redacted, once the text ends. */
    finish: () => Promise<SessionRedactionResult>;
  }>;
}>;

/**
 * A host's access data for its Agent's tools. Grants are keyed by module id;
 * a module an extension built is granted by that extension's id. A missing id
 * keeps full access unless the host explicitly chooses a different default.
 */
export type ToolAccess = Pick<
  AccessOptions,
  /** The Agent-wide default; a Session's delivered grants override it. */
  | "grants"
  /** The fallback when neither Agent-wide nor Session grants name a module. */
  | "defaultGrant"
  /** Keys refused unless a delivery or the default names them: fail closed. */
  | "required"
  /** Ask a person to approve one `confirm` call; absent refuses those calls. */
  | "confirm"
  /** Operator-only observer of each refusal; never changes the decision. */
  | "onRefused"
>;

/**
 * The host's last word on one tool call of one accepted work, asked at every
 * call with that work's current metadata. A sentence refuses the call.
 */
export type HoldToolCall = (
  session: CapabilitySession,
  call: Readonly<{ module: string; operation: string }>,
) => Promise<string | undefined>;

/**
 * The host's answer before a repeating prompt is sent again for the works it
 * continues. A sentence holds it, and the extension pauses with that reason.
 */
export type HoldRepeat = (
  meta: Json | undefined,
  sessionId: string,
) => Promise<string | undefined>;

/**
 * The in-process owner of a durable harness. Only the host holds it, so only
 * the host can write a Session's grants or attach metadata; no HTTP or
 * remote client can.
 */
export type ShiitakeOwnerAgent = SessionAgent &
  Readonly<{
    /** Stage a configuration without disturbing an in-flight turn. */
    prepareConfiguration: (
      configuration: Pick<ShiitakeOptions, "extensions" | "tools">,
    ) => Promise<
      Readonly<{
        /** Publish synchronously; the next turn applies the prepared roster. */
        commit: () => void;
        /** Drop the staged configuration without applying it. */
        discard: () => Promise<void>;
      }>
    >;
    /**
     * Host-only lookup of an original admission's frozen metadata. Null means
     * no command was accepted. An admitted undefined meta remains undefined.
     * Replaying the command still checks its input and admission origin.
     */
    readAdmittedMeta: (
      sessionId: string,
      requestId: string,
    ) => Promise<Readonly<{ meta: Json | undefined }> | null>;
    /** Each Session's delivered tool grants, read at every call. */
    grants: Readonly<{
      /**
       * Store one versioned delivery of the host's decision, synchronously,
       * so the very next tool call reads it. Versions never move back: an
       * older one throws a conflict and writes nothing. The same version with
       * other grants replaces them; an identical replay is `unchanged`.
       */
      deliver: (
        sessionId: string,
        delivery: GrantsDelivery,
      ) => GrantsDeliveryResult;
      /** One Session's newest delivery; null when the host delivered none. */
      read: (sessionId: string) => GrantsDelivery | null;
    }>;
    /**
     * The same Agent whose prompts and operator lines carry `meta`, checked
     * against the host's metadata schema and stored beside each message.
     * inputSource is a separate host attestation, defaulting to host. Only
     * person-typed follow-ups release a live question; metadata cannot attest it.
     */
    withMeta: (
      meta: Json | undefined,
      inputSource?: InputSource,
      /** Exact earlier works continued by this host notice, checked at admission. */
      continuesWorkRefs?: readonly (Readonly<{
        sessionId: string;
        commandId: string;
      }> | null)[],
    ) => SessionAgent;
  }>;

export type {
  GrantsDelivery,
  GrantsDeliveryResult,
} from "./woodstock/index.js";

export type {
  SettleReason,
  TurnPhase,
  TurnObserver,
} from "./turn-observation.js";
