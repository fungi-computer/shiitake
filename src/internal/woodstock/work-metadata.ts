import * as Schema from "effect/Schema";
import {
  HostMetaSchema,
  mergeHostWorkMeta,
  type HostMetaOptions,
} from "@fungi.computer/session-wire/host-meta";
import type { Json } from "@fungi.computer/session-wire/extensions";
import type { SqliteOwner } from "../contracts.js";

const decodeRow = Schema.decodeUnknownSync(
  Schema.Struct({
    meta_json: Schema.NullOr(Schema.String),
  }),
);
const decodeMeta = Schema.decodeUnknownSync(HostMetaSchema);

/** One durable host-metadata projection per accepted work, separate from its lines. */
export function prepareWorkMetadata(owner: SqliteOwner): void {
  owner.sql.exec(`CREATE TABLE IF NOT EXISTS session_work_metadata (
    session_id TEXT NOT NULL,
    work_id TEXT NOT NULL,
    meta_json TEXT,
    PRIMARY KEY (session_id, work_id)
  )`);
}

/** Undefined means no work record; a known work may itself have no host metadata. */
export function readWorkMetadata(
  owner: SqliteOwner,
  sessionId: string,
  workId: string,
): Readonly<{ meta: Json | undefined }> | undefined {
  const raw = owner.sql
    .exec(
      "SELECT meta_json FROM session_work_metadata WHERE session_id=? AND work_id=?",
      sessionId,
      workId,
    )
    .toArray()[0];
  if (raw === undefined) return undefined;
  const row = decodeRow(raw);
  return {
    meta:
      row.meta_json === null
        ? undefined
        : decodeMeta(JSON.parse(row.meta_json)),
  };
}

/** The admission transaction owns this projection and its steering joins. */
export function recordWorkMetadata(
  owner: SqliteOwner,
  sessionId: string,
  workId: string,
  meta: Json | undefined,
): void {
  owner.sql.exec(
    `INSERT INTO session_work_metadata (session_id,work_id,meta_json) VALUES (?,?,?)
     ON CONFLICT(session_id,work_id) DO UPDATE SET meta_json=excluded.meta_json`,
    sessionId,
    workId,
    meta === undefined ? null : JSON.stringify(meta),
  );
}

/** A claimed work with no metadata projection predates provenance tracking. */
export function resolveWorkMetadata(
  owner: SqliteOwner,
  sessionId: string,
  workId: string,
  policy: HostMetaOptions | undefined,
): Json | undefined {
  const work = readWorkMetadata(owner, sessionId, workId);
  return work === undefined
    ? mergeHostWorkMeta(policy, undefined, undefined, "unknown")
    : work.meta;
}
