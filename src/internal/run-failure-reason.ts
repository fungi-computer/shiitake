import {
  isContextOverflow,
  modelCallCause,
  modelCallCauseSentence,
  supplierCause,
  type MuleRunOutcome,
  type SupplierCause,
  type ModelCallCause,
} from "@fungi.computer/mule/effect";

import { shorteningStoppedMessage } from "./compaction/compaction.js";

/** Observations, not a classification of arbitrary provider error text. */
export type UnavailableRunReason = Readonly<{
  kind: "reason_unavailable";
  runId: string;
  provider: string | null;
  model: string | null;
}>;

export function unavailableRunReason(
  observations: Omit<UnavailableRunReason, "kind">,
): string {
  const reason: UnavailableRunReason = {
    kind: "reason_unavailable",
    ...observations,
    provider: observations.provider === "" ? null : observations.provider,
    model: observations.model === "" ? null : observations.model,
  };
  // Watchdog bounds reasons to 200 characters. Bound identity metadata only;
  // truncation is not redaction and must never make provider prose trusted.
  return `${reason.kind}: run=${reason.runId}; provider=${reason.provider ?? "unknown"}; model=${reason.model ?? "unknown"}`.slice(
    0,
    200,
  );
}

/** A retry's reason: the host or supplier cause in words, else its identity. */
export function retryFailureReason(
  cause: ModelCallCause | undefined,
  observations: Omit<UnavailableRunReason, "kind">,
  phase: "retry" | "failed" = "retry",
): string {
  return cause === undefined || cause.kind === "unknown"
    ? unavailableRunReason(observations)
    : modelCallCauseSentence(cause, phase);
}

/** The classified supplier cause on a failed run, never an unclassified one. */
export function runSupplierCause(
  run: MuleRunOutcome,
): SupplierCause | undefined {
  const failure = run.message.modelFailure;
  if (failure === undefined) return undefined;
  const cause = supplierCause(failure.cause);
  return cause.kind === "unknown" ? undefined : cause;
}

/**
 * `stopped`: this message used up its tries. `not_enough`: refused again right
 * after a shortening. `open`: shortening follows, or was not possible.
 */
export type ShorteningState = "stopped" | "not_enough" | "open";

/** Each sentence is true whether or not the message still goes on. */
const chatTooLongReasons = {
  stopped: shorteningStoppedMessage,
  not_enough:
    "This chat is too long for the model, and shortening it was not enough. Send a shorter message or fewer files, or start a new chat.",
  open: "This chat is too long for the model. If it does not go on by itself, send a shorter message or fewer files, or start a new chat.",
} satisfies Record<ShorteningState, string>;

export function returnedFailureReason(
  run: MuleRunOutcome,
  shorteningState: () => ShorteningState = () => "open",
): string {
  // The cause is a closed kind plus a numeric status. Pi errorMessage can
  // contain raw SDK messages and response bodies, so it is never read.
  const cause =
    run.message.modelFailure === undefined
      ? undefined
      : modelCallCause(run.message.modelFailure.cause);
  if (cause !== undefined && cause.kind !== "unknown")
    return modelCallCauseSentence(cause, "failed");
  // Only the classification is taken from the text, never the text itself.
  if (isContextOverflow(run.message))
    return chatTooLongReasons[shorteningState()];
  return unavailableRunReason({
    runId: run.run.value,
    provider: run.message.provider,
    model: run.message.model,
  });
}
