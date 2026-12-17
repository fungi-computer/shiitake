import {
  supplierCause,
  supplierCauseSentence,
  type MuleRunOutcome,
  type SupplierCause,
} from "@fungi.computer/mule/effect";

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

/** A retry's reason: the known supplier cause in words, else its identity. */
export function retryFailureReason(
  cause: SupplierCause | undefined,
  observations: Omit<UnavailableRunReason, "kind">,
): string {
  return cause === undefined || cause.kind === "unknown"
    ? unavailableRunReason(observations)
    : supplierCauseSentence(cause);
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

export function returnedFailureReason(run: MuleRunOutcome): string {
  // The cause is a closed kind plus a numeric status. Pi errorMessage can
  // contain raw SDK messages and response bodies, so it is never read.
  const cause = runSupplierCause(run);
  if (cause !== undefined) return supplierCauseSentence(cause);
  return unavailableRunReason({
    runId: run.run.value,
    provider: run.message.provider,
    model: run.message.model,
  });
}
