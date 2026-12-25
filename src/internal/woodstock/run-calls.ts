import * as Schema from "effect/Schema";
import type { RunModelCalls, SqliteOwner } from "../contracts.js";

const decodeCall = Schema.decodeUnknownSync(
  Schema.Struct({ request_id: Schema.String, sent_at: Schema.Int }),
);

export function prepareRunCallStore(owner: SqliteOwner): void {
  owner.sql.exec(`CREATE TABLE IF NOT EXISTS session_model_calls (
    session_id TEXT NOT NULL,
    work_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    sent_at INTEGER NOT NULL,
    PRIMARY KEY (session_id, request_id)
  )`);
}

/**
 * The model calls of one run whose end nobody has read. Each is stored before
 * it is sent, so a start after a stop knows what may still hold credit.
 */
export function runModelCalls(
  owner: SqliteOwner,
  sessionId: string,
  workId: string,
): RunModelCalls {
  return {
    unread: owner.sql
      .exec(
        "SELECT request_id, sent_at FROM session_model_calls WHERE session_id = ? AND work_id = ?",
        sessionId,
        workId,
      )
      .toArray()
      .map((row) => {
        const call = decodeCall(row);
        return { requestId: call.request_id, sentAt: call.sent_at };
      }),
    sending: (requestId) => {
      owner.sql.exec(
        "INSERT INTO session_model_calls (session_id, work_id, request_id, sent_at) VALUES (?, ?, ?, ?)",
        sessionId,
        workId,
        requestId,
        Date.now(),
      );
    },
    ended: (requestId) => {
      owner.sql.exec(
        "DELETE FROM session_model_calls WHERE session_id = ? AND request_id = ?",
        sessionId,
        requestId,
      );
    },
  };
}

/** A run that ended is not started again, so nothing waits for its calls. */
export function forgetRunCalls(
  owner: SqliteOwner,
  sessionId: string,
  workId: string,
): void {
  owner.sql.exec(
    "DELETE FROM session_model_calls WHERE session_id = ? AND work_id = ?",
    sessionId,
    workId,
  );
}
