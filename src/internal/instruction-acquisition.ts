import * as Effect from "effect/Effect";

import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import { reportCatchFailure } from "@fungi.computer/session-wire/failure";

/** A snapshot a late, interrupted load may still hand over, with its release. */
export type ReleasableSnapshot = Readonly<{
  release?: (() => void) | undefined;
}>;

function releaseLate(snapshot: ReleasableSnapshot): void {
  try {
    snapshot.release?.();
  } catch (cause) {
    reportCatchFailure("late-instruction-release", cause);
  }
}

/** The closed list of fixed failures a host may name for instruction loading. */
export type InstructionStepDiagnostic =
  "Channel binding is unavailable" | "Instruction step failed: channel binding";

/**
 * A fixed instruction failure a host names itself. `diagnostic` is the only
 * text of a host failure that reaches the stored run reason, so only code
 * that writes the message as a fixed string may build one.
 */
export class InstructionStepError extends ShiitakeError {
  public readonly diagnostic: InstructionStepDiagnostic;

  constructor(diagnostic: InstructionStepDiagnostic, cause?: unknown) {
    super("instructions", "rejected", diagnostic, undefined, cause);
    this.diagnostic = diagnostic;
  }
}

/** The safe line stored for a host failure; a host error's message is never used. */
function instructionFailureDetail(cause: unknown): string {
  if (cause instanceof InstructionStepError) return cause.diagnostic;
  if (cause instanceof Error && /^[A-Za-z]{1,40}$/.test(cause.name))
    return `host threw ${cause.name}`;
  return "host threw a non-error value";
}

/** A rejected instruction load; `diagnostic` is safe to store with the run. */
export class InstructionAcquisitionError extends ShiitakeError {
  public readonly diagnostic: string;

  constructor(message: string, cause?: unknown) {
    super("instructions", "rejected", message, undefined, cause);
    this.diagnostic = instructionFailureDetail(cause);
  }
}

/** Build the rejection and keep the real cause in the redacted server log. */
export function rejectInstructions(
  message: string,
  cause: unknown,
): InstructionAcquisitionError {
  reportCatchFailure("instruction-acquisition", cause);
  return new InstructionAcquisitionError(message, cause);
}

/**
 * Adapt a host Promise while keeping an interrupted late result owned.
 *
 * Interrupting the wait does not stop a foreign Promise, which may still hold
 * run-scoped host resources and later return a snapshot nobody owns. The
 * interruption itself finishes at once, as a host that ignores cancellation
 * must not hold the run open. Instead the still-pending Promise is handed to
 * `track`, so whoever must prove the run drained can wait for it, and a late
 * snapshot is released as soon as it arrives.
 */
export function acquireInstructionPromise<A extends ReleasableSnapshot>(
  load: (signal: AbortSignal) => Promise<A>,
  failure: (cause: unknown) => ShiitakeError,
  track?: (pending: Promise<void>) => void,
): Effect.Effect<A, ShiitakeError> {
  return Effect.callback((resume, signal) => {
    if (signal.aborted) return;

    let loading: Promise<A>;
    try {
      loading = Promise.resolve(load(signal));
    } catch (cause) {
      resume(Effect.fail(failure(cause)));
      return;
    }

    const settled = loading.then(
      (value) => {
        if (signal.aborted) releaseLate(value);
        else resume(Effect.succeed(value));
      },
      (cause: unknown) => {
        if (!signal.aborted) resume(Effect.fail(failure(cause)));
        else reportCatchFailure("late-instruction-acquisition", cause);
      },
    );

    return Effect.sync(() => {
      track?.(settled);
    });
  });
}
