import * as Schema from "effect/Schema";
import type { Json } from "@fungi.computer/session-wire/extensions";
import type { HostMetaOptions } from "@fungi.computer/session-wire/host-meta";
import type { WatchdogSqliteOwner } from "@fungi.computer/watchdog";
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
  owner: Pick<WatchdogSqliteOwner, "sql">,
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

const decodeMember = Schema.decodeUnknownSync(
  Schema.Struct({ member: Schema.String }),
);

/** Stands for mail whose sender could not say which members asked for it. */
const unknownMember = "";
const memberWriter = "member:";
const agentWriter = "agent:";

function sessionWriters(
  owner: Pick<WatchdogSqliteOwner, "sql">,
  sessionId: string,
): readonly string[] {
  // A store no Session has opened yet has no writers, so nobody is known.
  const prepared = owner.sql
    .exec(
      "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'session_writers'",
    )
    .toArray();
  return prepared.length === 0 ? [] : readSessionWriters(owner, sessionId);
}

/**
 * Which members asked for the work of a Session. The Session's writers name
 * the members who wrote there themselves; for a writer that is another Agent,
 * its host stated the members on the mail, and that statement is kept here.
 * Null means somebody else may have asked, or nobody can say: a visitor, an
 * App, a Team key, or a line from before writers were recorded.
 */
export function createWorkMembers(owner: Pick<WatchdogSqliteOwner, "sql">) {
  owner.sql.exec(`CREATE TABLE IF NOT EXISTS session_mail_members (
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    member TEXT NOT NULL,
    PRIMARY KEY (session_id, agent_id, member)
  )`);
  function stated(sessionId: string, agentId?: string): readonly string[] {
    return owner.sql
      .exec(
        "SELECT DISTINCT member FROM session_mail_members WHERE session_id = ? AND (? IS NULL OR agent_id = ?)",
        sessionId,
        agentId ?? null,
        agentId ?? null,
      )
      .toArray()
      .map((row) => decodeMember(row).member);
  }
  function write(sessionId: string, agentId: string, member: string) {
    owner.sql.exec(
      "INSERT OR IGNORE INTO session_mail_members (session_id, agent_id, member) VALUES (?, ?, ?)",
      sessionId,
      agentId,
      member,
    );
  }
  const known = (members: readonly string[]) =>
    members.length === 0 || members.includes(unknownMember) ? null : members;
  return {
    /** Keep what one Agent's mail stated, before its words enter the Session. */
    recordMail(
      sessionId: string,
      agentId: string,
      members: readonly string[] | null | undefined,
      firstAdmission = false,
    ): void {
      // Earlier mail from this Agent that left no statement stays unknown.
      if (
        !firstAdmission &&
        stated(sessionId, agentId).length === 0 &&
        sessionWriters(owner, sessionId).includes(`${agentWriter}${agentId}`)
      )
        write(sessionId, agentId, unknownMember);
      for (const member of members == null || members.length === 0
        ? [unknownMember]
        : members)
        write(sessionId, agentId, member);
    },
    /** What mail stated for this Session: undefined when none arrived. */
    ofMail(sessionId: string): readonly string[] | null | undefined {
      const members = stated(sessionId);
      return members.length === 0 ? undefined : known(members);
    },
    /** The members behind every writer of a Session, or null. */
    ofSession(sessionId: string): readonly string[] | null {
      const members = new Set<string>();
      for (const writer of sessionWriters(owner, sessionId)) {
        const found = writer.startsWith(memberWriter)
          ? [writer.slice(memberWriter.length)]
          : writer.startsWith(agentWriter)
            ? known(stated(sessionId, writer.slice(agentWriter.length)))
            : null;
        if (found === null) return null;
        for (const member of found) members.add(member);
      }
      return known([...members]);
    },
  };
}
