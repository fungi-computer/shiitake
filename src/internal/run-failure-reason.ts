import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import {
  isContextOverflow,
  leftPicturesOut,
  supplierCause,
  supplierCauseSentence,
  type MuleRunOutcome,
  type SupplierCause,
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

/** `area:code`, alone or leading a detail, as a failed job records it. */
const diagnosticCode = /^([a-z]+):([a-z][a-z-]*)(?::\s*(.*))?$/su;

/**
 * A failed job's recorded reason in words for a person. Sentences pass through;
 * run identities and bare codes become an internal error with a ref.
 */
export function settledFailureSentence(
  recorded: string | undefined,
  ref: string,
): string {
  const internal = (what?: string) =>
    `Internal error${what === undefined ? "" : ` (${what})`}, ref ${ref}.`;
  if (recorded === undefined) return internal();
  if (recorded.includes("reason_unavailable:"))
    return recorded.replace(/reason_unavailable:.*$/su, internal());
  if (/^[a-z]+(?:_[a-z]+)+$/u.test(recorded))
    return internal(recorded.replaceAll("_", " "));
  const match = diagnosticCode.exec(recorded);
  if (match === null) return recorded;
  const [, area = "", code = "", detail = ""] = match;
  if (detail.includes(" ")) return detail;
  return internal([area, code, detail].join(" ").trim().replaceAll("-", " "));
}

/** A retry's reason: the host or supplier cause in words, else its identity. */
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
  // Mule wrote this sentence itself, over whatever the provider had said.
  if (leftPicturesOut(run.message) && run.message.errorMessage !== undefined)
    return run.message.errorMessage;
  // The cause is a closed kind plus a numeric status. Pi errorMessage can
  // contain raw SDK messages and response bodies, so it is never read.
  const cause =
    run.message.modelFailure === undefined
      ? undefined
      : supplierCause(run.message.modelFailure.cause);
  if (cause !== undefined && cause.kind !== "unknown")
    return supplierCauseSentence(cause);
  // Only the classification is taken from the text, never the text itself.
  if (isContextOverflow(run.message))
    return chatTooLongReasons[shorteningState()];
  return unavailableRunReason({
    runId: run.run.value,
    provider: run.message.provider,
    model: run.message.model,
  });
}

/** The step of one reply fan-out that failed; no message or stored content. */
export type ReplyFanOutReason =
  | "reply_disclosure_unavailable"
  | "reply_work_facts_unavailable"
  | "reply_staging_unavailable";

/** A reply fan-out that may still succeed, with its cause and failed step. */
export class ReplyFanOutError extends ShiitakeError {
  constructor(
    readonly reason: ReplyFanOutReason,
    cause: unknown,
  ) {
    super(
      "runtime",
      "rejected",
      "Agent reply fan-out is unavailable",
      undefined,
      cause,
    );
  }
}
