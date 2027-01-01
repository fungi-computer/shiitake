import type { TurnObserver } from "./turn-observation.js";
import type { InputSource } from "../input-source.js";
import type { SessionAgentEffect } from "@fungi.computer/session-wire/effect";

import type { HostMetaOptions } from "@fungi.computer/session-wire/host-meta";
import type { ExtensionRosterV0 } from "../extensions.js";
import type {
  Api,
  AssistantMessage,
  Model,
  MuleStreamFunction,
  ProviderRejection,
  RetryPolicy,
} from "@fungi.computer/mule/effect";
import type {
  CapabilitySource,
  ExecutionOptions,
  ModuleRegistration,
} from "@fungi.computer/mycelium";
import type {
  GrantsDelivery,
  GrantsDeliveryResult,
  RunModelCalls,
  HoldToolCall,
  ToolAccess,
} from "./contracts.js";
import type { Sandbox } from "@fungi.computer/mycelium/effect";
import * as Effect from "effect/Effect";

import type * as Scope from "effect/Scope";
import type {
  EffectWatchdogExecutor,
  ConcurrentWatchdogRuntimeEffect,
} from "@fungi.computer/watchdog/effect";

import type { ShiitakeError } from "@fungi.computer/session-wire/errors";
import { type Json } from "@fungi.computer/session-wire/extensions";
import type {
  InstructionSnapshot,
  ModelDescription,
  RuntimePendingWork,
  ShiitakeOptions,
  SqliteOwner,
  StoragePressureCheck,
  CompactionOptions,
  NotSentReason,
} from "./contracts.js";

import type { ModelPreference } from "@fungi.computer/session-wire/model-preference";

/** Effect-native acquired Pi model and finalizer. */
export type ModelAcquisitionEffect = Readonly<{
  /** Exact Pi model selected for this run. */
  model: Model<Api>;
  /** Effective public selection, including host-inherited effort when present. */
  preference?: ModelPreference;
  /** A host admission refusal, retained so metadata reads cannot expose its placeholder model. */
  refusal?: ShiitakeError;
  /** Optional explicit Pi stream function for custom providers and tests. */
  stream?: MuleStreamFunction;
  /** Provider’s bounded Retry-After for a clean HTTP refusal, if reported. */
  retryAfterMs?: (message: AssistantMessage) => number | undefined;
  /** Typed retry decision for this door's exact message; unknown means false. */
  retryable: (message: AssistantMessage) => boolean;
  /** May a request cut off by a run's own limits be sent, and paid for, again? Absent means no. */
  retryAfterLimit?: boolean;
  /** Owner-authored reason for this door's failure message, never SDK prose. */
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
    /** Ends once those calls hold no credit, or a hold lasts too long. */
    settled: Effect.Effect<void, ShiitakeError>;
  }>;
  /** Bounded provider facts for this door's exact failure, never SDK prose. */
  rejection?: (message: AssistantMessage) => ProviderRejection | undefined;
  /** Provider prose for this door's exact failed turn; never a diagnostic. */
  providerError?: (message: AssistantMessage) => string | undefined;
  /** Effect finalizer for acquired model resources. */
  release: Effect.Effect<void, ShiitakeError>;
}>;

/** Effect-native model acquisition owner. */
export type ModelSourceEffect = Readonly<{
  /** Acquire one selection and its request-scoped egress. */
  acquire: (
    input: Readonly<{
      sessionId: string;
      commandId?: string;
      calls?: RunModelCalls;
      preference: ModelPreference | null;
    }>,
  ) => Effect.Effect<ModelAcquisitionEffect, ShiitakeError>;
  /** Read the would-be selection's context window; absent leaves it unknown. */
  describe?: (
    input: Readonly<{ sessionId: string; preference: ModelPreference | null }>,
  ) => Effect.Effect<ModelDescription, ShiitakeError>;
}>;

/** Effect-native instruction snapshot owner. */
export type InstructionSourceEffect = Readonly<{
  /** Load the session's bounded instruction snapshot. */
  load: (
    input: Readonly<{
      sessionId: string;
      commandId: string;
      /**
       * Hand over a foreign Promise this load left pending when it was
       * interrupted, so the runtime can wait for it before claiming a drain.
       */
      track?: (pending: Promise<void>) => void;
    }>,
  ) => Effect.Effect<InstructionSnapshot, ShiitakeError, Scope.Scope>;
}>;

/** Effect-native Mycelium construction inputs. */
export type ToolSourceEffect = Readonly<{
  /** Host-owned limit for one scoped tool invocation. */
  execution?: ExecutionOptions;
  /** Mycelium module descriptors visible in the run scope. */
  modules: readonly ModuleRegistration[];
  /** Dynamic host capability projections acquired by Mycelium. */
  sources: readonly CapabilitySource[];
  /**
   * Effect-native sandbox boundary for scoped capabilities. Adapt
   * Promise-shaped work with Mycelium's `fromTypedSandbox`.
   */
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
   * default "interrupted" text. Called only for such a call; a failure keeps
   * the default.
   */
  recoverInterruptedTool?: (
    input: Readonly<{
      sessionId: string;
      call: InterruptedToolCall;
    }>,
  ) => Effect.Effect<string | undefined, ShiitakeError>;
  /** Host report of one failed `execute`, private to the operator. */
  onSandboxFailure?: (
    event: import("@fungi.computer/mycelium").SandboxFailureEvent,
  ) => Effect.Effect<void>;
  /** Synchronous host cleanup after the tool outcome is durably recorded. */
  onToolSettled?: (
    input: Readonly<{ sessionId: string; toolCallId: string }>,
  ) => void;
}>;

/** Effect-native owner for scheduling the opaque durable reconciler. */
export type RuntimeHostEffect = Readonly<{
  /** Bind independent Session and delivery programs under one wake and close owner. */
  bind: (
    input: Readonly<{
      reconcile: Effect.Effect<void, ShiitakeError>;
      /** Independent delivery pass under the same host wake and close owner. */
      reconcileHost: Effect.Effect<void, ShiitakeError> | undefined;
      pendingWork: Effect.Effect<RuntimePendingWork, ShiitakeError>;
    }>,
  ) => Effect.Effect<
    Readonly<{
      /** Commit owner mutations together with the host wake guarantee. No external I/O. */
      commit: <A>(
        mutation: Effect.Effect<A, ShiitakeError>,
      ) => Effect.Effect<A, ShiitakeError>;
      /** Request one later reconciliation without running it inline. */
      requestWake: Effect.Effect<void, ShiitakeError>;
      /** Stop callbacks and release the bound host registration. */
      close: Effect.Effect<void, ShiitakeError>;
    }>,
    ShiitakeError
  >;
}>;

/** Validated construction bag for owned Effect composition. */
export type ShiitakeEffectOptions = Readonly<{
  /**
   * The schema of the opaque metadata this host attaches to prompts and
   * operator lines. Shiitake checks, stores and returns it; it never reads it.
   */
  meta?: HostMetaOptions;
  holdRepeat?: ShiitakeOptions["holdRepeat"];
  /** Native owner storage and synchronous transaction capability. */
  store: SqliteOwner;
  /** Host storage-pressure check; absent never refuses for storage pressure. */
  storagePressure?: StoragePressureCheck;
  /** Synchronously remove host receipts on permanent Session deletion. */
  deleteSessionReceipts?: ShiitakeOptions["deleteSessionReceipts"];
  /** Host-owned synchronous new-work admission at the common door. */
  admission?: Readonly<{
    /** Check the host's current flag synchronously inside admission's transaction. */
    assertOpen: () => void;
  }>;
  /** Compaction budgets; absent uses Pi's defaults for every model. */
  compaction?: CompactionOptions;
  /** Content-free turn observations; hosts add their own correlation scope. */
  observeTurn?: TurnObserver;
  /** One host lane in Shiitake's existing Watchdog, opened before recovery. */
  hostJobs?: Readonly<{
    lane: string;
    /** Open the host executor before persisted work is recovered. */
    open: (
      runtime: ConcurrentWatchdogRuntimeEffect,
    ) => Pick<EffectWatchdogExecutor, "execute" | "retryPolicy">;
  }>;
  /** Effect-native Pi model owner. */
  model: ModelSourceEffect;
  /** Effect-native instruction snapshot owner. */
  instructions: InstructionSourceEffect;
  /** Effect-native scoped capability inputs, omitted when no tools exist. */
  tools?: ToolSourceEffect;
  /** Runtime owner that schedules the opaque durable reconciler. */
  runtime: RuntimeHostEffect;
  /**
   * The host's explicit extension roster and grants. Required: a host with no
   * extensions passes `{ roster: [], grants: [] }`.
   */
  extensions: ExtensionRosterV0;
  /** Host presence check for routed attention. Omission means unknown. */
  recipientStatus?: (
    recipient: import("@fungi.computer/session-wire/session-attention").AttentionRecipient,
  ) => Effect.Effect<
    import("@fungi.computer/session-wire/session-attention").RecipientStatus
  >;
  /** Read the recipient's first delegator; null proves root, failure never does. */
  recipientParent?: (
    recipient: import("@fungi.computer/session-wire/session-attention").AttentionRecipient,
  ) => Effect.Effect<
    | import("@fungi.computer/session-wire/session-attention").AttentionRecipient
    | null,
    import("../extensions.js").ExtensionStateError
  >;
  /**
   * The Agent that made this one: the `createdBy` on this Agent's own record.
   * Work no Agent mail sent then belongs to that Agent. Omitted for an Agent
   * a person made.
   */
  createdBy?: string;
  /**
   * Pi's bounded retry policy around each live assistant call. Omitted
   * means `piCodingAgentRetryDefaults` (Pi coding-agent's own numbers).
   */
  retry?: RetryPolicy;
  /**
   * Maximum silence between live provider stream events, in milliseconds.
   * Omitted uses Mule's model stream limits.
   */
  modelStreamIdleTimeoutMs?: number;
  /**
   * The host's Vault redaction. Absent means this host stores no values; a
   * failed load withholds output and fails closed.
   */
  redaction?: Readonly<{
    load: Effect.Effect<
      import("./contracts.js").SessionRedactor,
      ShiitakeError
    >;
  }>;
}>;

/**
 * The in-process owner of a durable harness. Only the host holds it, so only
 * the host can write a Session's grants or attach metadata; no HTTP or
 * remote client can.
 */
export type ShiitakeEffectOwner = SessionAgentEffect &
  Readonly<{
    /** Stage a configuration without disturbing an in-flight turn. */
    prepareConfiguration: (
      configuration: Pick<ShiitakeEffectOptions, "extensions" | "tools">,
    ) => Effect.Effect<
      Readonly<{
        commit: Effect.Effect<void, ShiitakeError>;
        discard: Effect.Effect<void>;
      }>,
      ShiitakeError
    >;
    /**
     * Host-only lookup of an original admission's frozen metadata. Null means
     * no command was accepted. An admitted undefined meta remains undefined.
     * Replaying the command still checks its input and admission origin.
     */
    readAdmittedMeta: (
      sessionId: string,
      requestId: string,
    ) => Effect.Effect<
      Readonly<{ meta: Json | undefined }> | null,
      ShiitakeError
    >;
    /** Each Session's delivered tool grants, read at every call. */
    grants: Readonly<{
      /** Store one versioned delivery; versions only move forward. */
      deliver: (
        sessionId: string,
        delivery: GrantsDelivery,
      ) => Effect.Effect<GrantsDeliveryResult, ShiitakeError>;
      /** One Session's newest delivery; null when the host delivered none. */
      read: (
        sessionId: string,
      ) => Effect.Effect<GrantsDelivery | null, ShiitakeError>;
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
    ) => SessionAgentEffect;
  }>;

/** The tool call a restart interrupted, as Mule names it. */
export type InterruptedToolCall = Parameters<
  NonNullable<
    import("@fungi.computer/mule/effect").MuleRunInput["recoverInterruptedTool"]
  >
>[0];
