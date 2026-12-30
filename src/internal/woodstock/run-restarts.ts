import * as Schema from "effect/Schema";
import type { SqliteOwner } from "../contracts.js";

/** What a person reads when a run is ended for restarting too often. */
export const restartedTooOften =
  "This run stopped because it kept restarting. Send your message again.";

export const restartedMidTask =
  "The Agent restarted mid-task. Ask it to continue.";

/** Restarts of one run that may follow each other without stored progress. */
const restartsWithoutProgress = 2;

const decodeStart = Schema.decodeUnknownSync(
  Schema.Struct({ starts: Schema.Int }),
);
const decodeProgress = Schema.decodeUnknownSync(
  Schema.Struct({ progress: Schema.Int, previous: Schema.Int }),
);

export function prepareRunRestartStore(owner: SqliteOwner): void {
  owner.sql.exec(`CREATE TABLE IF NOT EXISTS session_run_restarts (
    session_id TEXT NOT NULL,
    work_id TEXT NOT NULL,
    progress INTEGER NOT NULL,
    starts INTEGER NOT NULL,
    PRIMARY KEY (session_id, work_id)
  )`);
}

/**
 * Count one start of a run, and say whether it has restarted too often without
 * storing anything new: an answer, a tool's outcome or a shortened chat.
 */
export function recordRunStart(
  owner: SqliteOwner,
  sessionId: string,
  workId: string,
): "run" | "resume" | "stop" {
  return owner.transactionSync(() => {
    const { progress, previous } = decodeProgress(
      owner.sql
        .exec(
          `SELECT coalesce(max(sequence), 0) AS progress,
                    EXISTS(SELECT 1 FROM session_run_restarts
                              WHERE session_id = ? AND work_id = ?) AS previous
             FROM session_entries
            WHERE session_id = ? AND work_id = ?
              AND (type IN ('tool_outcome', 'compaction')
                   OR (type = 'message' AND role = 'assistant'))`,
          sessionId,
          workId,
          sessionId,
          workId,
        )
        .one(),
    );
    owner.sql.exec(
      `INSERT INTO session_run_restarts (session_id, work_id, progress, starts)
         VALUES (?, ?, ?, 1)
       ON CONFLICT (session_id, work_id) DO UPDATE SET
         starts = CASE WHEN progress = excluded.progress THEN starts + 1 ELSE 1 END,
         progress = excluded.progress`,
      sessionId,
      workId,
      progress,
    );
    const { starts } = decodeStart(
      owner.sql
        .exec(
          "SELECT starts FROM session_run_restarts WHERE session_id = ? AND work_id = ?",
          sessionId,
          workId,
        )
        .one(),
    );
    return starts > restartsWithoutProgress + 1
      ? "stop"
      : previous > 0
        ? "resume"
        : "run";
  });
}

/** Take back one start that ended without the host dying: it was no restart. */
export function uncountRunStart(
  owner: SqliteOwner,
  sessionId: string,
  workId: string,
): void {
  owner.sql.exec(
    "UPDATE session_run_restarts SET starts = starts - 1 WHERE session_id = ? AND work_id = ?",
    sessionId,
    workId,
  );
}

/** A run that ended is not counted again. */
export function forgetRunStarts(
  owner: SqliteOwner,
  sessionId: string,
  workId: string,
): void {
  owner.sql.exec(
    "DELETE FROM session_run_restarts WHERE session_id = ? AND work_id = ?",
    sessionId,
    workId,
  );
}
