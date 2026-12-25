import * as Schema from "effect/Schema";
import type { Json } from "@fungi.computer/session-wire/extensions";
import type { HostMetaOptions } from "@fungi.computer/session-wire/host-meta";
import type { SqliteOwner } from "../contracts.js";

const decodeRow = Schema.decodeUnknownSync(
  Schema.Struct({ writer: Schema.String }),
);

/** Stands for whoever wrote in a Session before its writers were recorded. */
const unrecordedWriter = "unrecorded";

/**
 * Everybody whose words entered a Session: its messages, its operator lines and
 * its extension commands, such as an answer to a question. A host that lets a
 * Session act for one person asks this who else could have steered it. The list
 * only grows, so a withdrawn or branched-away message keeps its writer.
 */
export function prepareSessionWriters(owner: SqliteOwner): void {
  const known = owner.sql
    .exec(
      "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'session_writers'",
    )
    .toArray();
  if (known.length > 0) return;
  owner.sql.exec(`CREATE TABLE session_writers (
    session_id TEXT NOT NULL,
    writer TEXT NOT NULL,
    PRIMARY KEY (session_id, writer)
  )`);
  // An older Session must not look as if nobody else had written in it.
  owner.sql.exec(
    "INSERT INTO session_writers (session_id, writer) SELECT id, ? FROM sessions",
    unrecordedWriter,
  );
}

/** Record who wrote, as the host names them; the host's own words name nobody. */
export function recordSessionWriter(
  owner: SqliteOwner,
  sessionId: string,
  meta: Json | undefined,
  policy: HostMetaOptions | undefined,
): void {
  const writer = policy?.writer?.(meta);
  if (writer === undefined || writer === null) return;
  owner.sql.exec(
    "INSERT OR IGNORE INTO session_writers (session_id, writer) VALUES (?, ?)",
    sessionId,
    writer,
  );
}

/** A fork holds its source's words, so it starts with its source's writers. */
export function copySessionWriters(
  owner: SqliteOwner,
  fromSessionId: string,
  toSessionId: string,
): void {
  owner.sql.exec(
    "INSERT INTO session_writers (session_id, writer) SELECT ?, writer FROM session_writers WHERE session_id = ?",
    toSessionId,
    fromSessionId,
  );
}

/** Everybody who wrote in this Session, as the host named them. */
export function readSessionWriters(
  owner: SqliteOwner,
  sessionId: string,
): readonly string[] {
  return owner.sql
    .exec(
      "SELECT writer FROM session_writers WHERE session_id = ? ORDER BY rowid",
      sessionId,
    )
    .toArray()
    .map((row) => decodeRow(row).writer);
}
