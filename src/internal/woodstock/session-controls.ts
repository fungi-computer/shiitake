import * as Effect from "effect/Effect";

import { reportCatchFailure } from "@fungi.computer/session-wire/failure";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import type { SqliteOwner } from "../contracts.js";
import { readPendingSessionControls } from "./session-store.js";

/**
 * Process-local hints for running works. The stored admissions stay the
 * authority: a restarted run pulls every waiting message as it starts, so a
 * lost hint costs nothing.
 */
type ControlHints = {
  /** Messages a person sent now that their run has not pulled yet. */
  readonly sentNow: Set<string>;
  readonly checks: Set<() => void>;
};

const hintsByOwner = new WeakMap<SqliteOwner, ControlHints>();

function hintsFor(owner: SqliteOwner): ControlHints {
  const existing = hintsByOwner.get(owner);
  if (existing !== undefined) return existing;
  const created: ControlHints = { sentNow: new Set(), checks: new Set() };
  hintsByOwner.set(owner, created);
  return created;
}

/** After a commit: let running works look for messages, some of them sent now. */
export function announceSessionControls(
  owner: SqliteOwner,
  sentNow: readonly string[] = [],
): void {
  const hints = hintsFor(owner);
  for (const id of sentNow) hints.sentNow.add(id);
  for (const check of hints.checks) check();
}

/** The run has these messages now. */
export function forgetSentNow(
  owner: SqliteOwner,
  workIds: readonly string[],
): void {
  for (const id of workIds) hintsFor(owner).sentNow.delete(id);
}

/** Complete once a message for this running work waits: any, or one sent now. */
export function awaitSessionControls(
  owner: SqliteOwner,
  input: Readonly<{
    sessionId: string;
    workId: string;
    which: "now" | "any";
  }>,
): Effect.Effect<void, ShiitakeError> {
  return Effect.callback(
    (resume: (done: Effect.Effect<void, ShiitakeError>) => void) => {
      const { sentNow, checks } = hintsFor(owner);
      const finish = (result: Effect.Effect<void, ShiitakeError>) => {
        checks.delete(check);
        resume(result);
      };
      const check = () => {
        if (input.which === "now" && sentNow.size === 0) return;
        try {
          const waiting = readPendingSessionControls(
            owner,
            input.sessionId,
            input.workId,
          );
          if (
            waiting.some(({ id }) => input.which === "any" || sentNow.has(id))
          )
            finish(Effect.void);
        } catch (error) {
          reportCatchFailure("session-controls.waiting", error);
          finish(
            Effect.fail(
              error instanceof ShiitakeError
                ? error
                : new ShiitakeError(
                    "store",
                    "unavailable",
                    "Waiting messages are unavailable",
                    undefined,
                    error,
                  ),
            ),
          );
        }
      };
      checks.add(check);
      check();
      return Effect.sync(() => {
        checks.delete(check);
      });
    },
  );
}
