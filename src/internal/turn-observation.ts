import * as Schema from "effect/Schema";
import { ModelFailureSchema } from "@fungi.computer/mule/model-failure";
import type { ModelMessage } from "@fungi.computer/session-wire";
import {
  ShiitakeErrorBoundarySchema,
  type ShiitakeErrorBoundary,
} from "@fungi.computer/session-wire/errors";
import type { WatchdogSettledJob } from "@fungi.computer/watchdog";
import { restartedMidTask, restartedTooOften } from "./woodstock/index.js";
import {
  supplierCause,
  type ModelFailure,
  type SupplierCauseKind,
  type MuleEvent,
} from "@fungi.computer/mule";

/**
 * The closed result of one settlement pass over one ended turn. `retrying`
 * may still succeed; every other value is final.
 */
export type SettleReason =
  | "recorded"
  | "session_missing"
  | "session_refused"
  | "work_missing"
  | "work_payload_invalid"
  | "record_unreadable"
  | "record_conflict"
  | "retrying";

/** Content-free lifecycle facts; hosts add their own Team and Agent scope. */
export type TurnPhase = Readonly<{
  sessionId: string;
  workId: string;
  phase:
    | "start"
    | "model_request"
    | "first_event"
    | "retry"
    | "compaction_start"
    | "compaction_end"
    | "tool_call"
    | "settle";
  /** Prepared context at start, plus subsequent image parts at settlement. */
  hasImage?: boolean;
  imageCount?: "0" | "1" | "2-4" | "5+";
  supplierCode?: ModelFailure["cause"]["code"];
  statusClass?: "4xx" | "5xx";
  imageInContext?: true;
  cancelCause?: "user_stop" | "release_move" | "client_gone" | "unknown";
  failure?:
    | ModelFailure["cause"]["code"]
    | ShiitakeErrorBoundary
    | Exclude<SettleReason, "recorded" | "retrying">
    | "store_unavailable"
    | "contract_changed"
    | "configuration"
    | "crash_replay"
    | "execution_failed"
    | "execution_defect"
    | "execution_interrupted"
    | SupplierCauseKind
    | "context_too_large"
    | "runtime_restarted"
    | "tool_setup"
    | "compaction"
    | "redaction"
    | "session_broken"
    | "tool"
    | "control"
    | "listener";
  /** Last phase observed before the failed settlement. */
  failedPhase?: Exclude<TurnPhase["phase"], "settle"> | "unknown";
  /** Observed execution recovery. A restart takes precedence over a retry. */
  turnRecovery?: "none" | "system_retry" | "resumed_after_restart";
  attempt?: number;
  outcome?: WatchdogSettledJob["outcome"];
  /** On `settle`: what recording the outcome came to. */
  reason?: SettleReason;
  toolCallId?: string;
  tool?: string;
}>;

/** Synchronous observation only: the host must not start or retain request I/O. */
export type TurnObserver = (event: TurnPhase) => void;

/** Map the execution owner's events without prompts, arguments or model output. */
export function muleTurnPhase(
  event: MuleEvent,
): Pick<TurnPhase, "phase" | "attempt" | "toolCallId" | "tool"> | undefined {
  switch (event.type) {
    case "model_request":
      return { phase: "model_request", attempt: event.attempt };
    case "model_first_event":
      return { phase: "first_event", attempt: event.attempt };
    case "tool_execution_start":
      return {
        phase: "tool_call",
        toolCallId: event.call.id,
        tool: event.call.name,
      };
    default:
      return undefined;
  }
}

const isString = Schema.is(Schema.String);
const isModelFailure = Schema.is(ModelFailureSchema);

/** Only bounded facts survive until the core cursor advances. Never retain messages. */
export class TurnObservation {
  private images = 0;
  private last: NonNullable<TurnPhase["failedPhase"]> = "unknown";
  failure: NonNullable<TurnPhase["failure"]> = "unknown";
  turnRecovery: NonNullable<TurnPhase["turnRecovery"]> = "none";

  private supplier: Pick<
    TurnPhase,
    "supplierCode" | "statusClass" | "imageInContext"
  > = {};
  private attempt = 0;
  constructor(private readonly replay = false) {}

  modelFailure(failure: ModelFailure | undefined, overflow: boolean) {
    const cause = isModelFailure(failure) ? failure.cause : undefined;
    const classified = cause === undefined ? undefined : supplierCause(cause);
    const status = classified?.status;
    this.supplier = {
      ...(cause !== undefined && { supplierCode: cause.code }),
      ...(status !== undefined &&
        status >= 400 &&
        (status < 500
          ? {
              statusClass: "4xx",
              ...(this.images > 0 && { imageInContext: true }),
            }
          : { statusClass: "5xx" })),
    };
    this.failure =
      classified !== undefined && classified.kind !== "unknown"
        ? classified.kind
        : overflow
          ? "context_too_large"
          : (cause?.code ?? "model");
  }

  include(message: ModelMessage) {
    if (isString(message.content)) return;
    for (const part of message.content) {
      if (this.images === 5) break;
      if (part.type === "image") this.images++;
    }
  }

  private pictures(): Pick<TurnPhase, "hasImage" | "imageCount"> {
    return {
      hasImage: this.images > 0,
      imageCount:
        this.images === 0
          ? "0"
          : this.images === 1
            ? "1"
            : this.images < 5
              ? "2-4"
              : "5+",
    };
  }

  phase(event: TurnPhase): TurnPhase {
    if (event.phase === "model_request") {
      // A scheduled retry may be cancelled before the next request.
      if (this.last === "retry" && this.turnRecovery === "none")
        this.turnRecovery = "system_retry";
      this.failure = "unknown";
      this.supplier = {};
    }
    if (event.phase !== "settle") this.last = event.phase;
    return event.phase === "start" ? { ...event, ...this.pictures() } : event;
  }

  settlement(job: WatchdogSettledJob, reason: SettleReason, userStop: boolean) {
    const failed =
      job.outcome === "failed" ||
      job.outcome === "interrupted" ||
      job.outcome === "outcome_unknown";
    const recordingFailure = reason !== "recorded" && reason !== "retrying";
    return {
      attempt: ++this.attempt,
      ...(!this.replay && {
        ...this.pictures(),
        turnRecovery: this.turnRecovery,
      }),
      ...(job.outcome === "cancelled" && {
        cancelCause: userStop
          ? "user_stop"
          : job.failureReason === "release_move" ||
              job.failureReason === "client_gone"
            ? job.failureReason
            : "unknown",
      }),
      ...(failed && this.supplier),
      ...((failed || recordingFailure) && {
        failure: recordingFailure
          ? reason
          : this.failure !== "unknown"
            ? this.failure
            : recordedFailure(job),
        failedPhase: this.last,
      }),
    } satisfies Partial<TurnPhase>;
  }
}

const isBoundary = Schema.is(ShiitakeErrorBoundarySchema);

function recordedFailure(
  job: WatchdogSettledJob,
): NonNullable<TurnPhase["failure"]> {
  const reason = job.failureReason;
  if (
    reason === restartedMidTask ||
    reason === restartedTooOften ||
    job.outcome === "interrupted"
  )
    return "runtime_restarted";
  const [boundary, category] = reason?.split(":", 2) ?? [];
  if (boundary === "store" && category === "unavailable")
    return "store_unavailable";
  if (isBoundary(boundary)) return boundary;
  if (
    boundary === "execution_failed" ||
    boundary === "execution_defect" ||
    boundary === "execution_interrupted" ||
    boundary === "store_unavailable"
  )
    return boundary;
  if (boundary === "reason_unavailable") return "model";
  return "crash_replay";
}
