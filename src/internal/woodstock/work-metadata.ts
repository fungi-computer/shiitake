import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import {
  HostMetaSchema,
  mergeHostWorkMeta,
  sameHostMeta,
  type HostMetaOptions,
} from "@fungi.computer/session-wire/host-meta";
import type { Json } from "@fungi.computer/session-wire/extensions";
import type { WorkCauseV0 } from "../../extensions.js";
import type { SqliteOwner } from "../contracts.js";
import { sessionIds } from "./identities.js";

const decodeRow = Schema.decodeUnknownSync(
  Schema.Struct({
    meta_json: Schema.NullOr(Schema.String),
  }),
);
const decodeMeta = Schema.decodeUnknownSync(HostMetaSchema);
const decodeResumptionSources = Schema.decodeUnknownResult(
  Schema.fromJsonString(Schema.Array(Schema.NullOr(Schema.String))),
);

/** One durable host-metadata projection per accepted work, separate from its lines. */
export function prepareWorkMetadata(owner: SqliteOwner): void {
  owner.sql.exec(`CREATE TABLE IF NOT EXISTS session_work_metadata (
    session_id TEXT NOT NULL,
    work_id TEXT NOT NULL,
    meta_json TEXT,
    PRIMARY KEY (session_id, work_id)
  )`);
  owner.sql.exec(`CREATE TABLE IF NOT EXISTS session_work_resumptions (
    session_id TEXT NOT NULL,
    work_id TEXT NOT NULL,
    previous_work_ids_json TEXT NOT NULL,
    resumed_at INTEGER NOT NULL,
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

/**
 * A fresh causal receipt, not a model turn. Keep the prior cause intact and
 * record who resumed it, their host-attested rights and when, in this transaction.
 */
export function recordWorkResumption(
  owner: SqliteOwner,
  input: Readonly<{
    sessionId: string;
    workIds: readonly (string | null)[];
    meta: Json;
    at: number;
  }>,
): string {
  const workId = sessionIds.work.generate();
  recordWorkMetadata(owner, input.sessionId, workId, input.meta);
  owner.sql.exec(
    `INSERT INTO session_work_resumptions
     (session_id,work_id,previous_work_ids_json,resumed_at)
     VALUES (?,?,?,?)`,
    input.sessionId,
    workId,
    JSON.stringify(input.workIds),
    input.at,
  );
  return workId;
}

const decodeCause = Schema.decodeUnknownResult(
  Schema.Struct({
    workOrigin: Schema.optionalKey(
      Schema.Struct({ kind: Schema.Literals(["outside", "unknown"]) }),
    ),
  }),
);

/**
 * An old queued turn may settle after Resume. The durable receipt supersedes
 * only its exact prior unknown works, not another input or a newly known
 * outside source. Recheck the host's rule against today's saved metadata.
 */
function continuedWorkIds(
  owner: SqliteOwner,
  sessionId: string,
  workIds: readonly (string | null)[],
  policy: HostMetaOptions | undefined,
): readonly (string | null)[] {
  if (policy?.mergeWork === undefined || workIds.length < 2) return workIds;
  const superseded = new Set<string | null>();
  for (const workId of workIds) {
    if (workId === null) continue;
    const receipt = owner.sql
      .exec(
        "SELECT previous_work_ids_json FROM session_work_resumptions WHERE session_id=? AND work_id=?",
        sessionId,
        workId,
      )
      .toArray()[0];
    if (receipt === undefined) continue;
    const sources = decodeResumptionSources(receipt.previous_work_ids_json);
    const resumed = readWorkMetadata(owner, sessionId, workId)?.meta;
    if (Result.isFailure(sources) || resumed === undefined) continue;
    for (const previousId of sources.success) {
      if (!workIds.includes(previousId) || previousId === workId) continue;
      const previous =
        previousId === null
          ? undefined
          : readWorkMetadata(owner, sessionId, previousId);
      const meta =
        previous === undefined
          ? mergeHostWorkMeta(policy, undefined, undefined, "unknown")
          : previous.meta;
      if (
        sameHostMeta(
          mergeHostWorkMeta(policy, resumed, meta, "resume"),
          resumed,
        )
      )
        superseded.add(previousId);
    }
  }
  return workIds.filter((workId) => !superseded.has(workId));
}

/** The cause a send continuing these works carries. No ids or text leave here. */
export function readWorkCause(
  owner: SqliteOwner,
  sessionId: string,
  workIds: readonly (string | null)[],
  policy?: HostMetaOptions,
): WorkCauseV0 {
  const causes = new Set(
    continuedWorkIds(owner, sessionId, workIds, policy).map(
      (workId): WorkCauseV0 => {
        const work =
          workId === null
            ? undefined
            : readWorkMetadata(owner, sessionId, workId);
        if (work === undefined) return "unrecorded";
        if (work.meta === undefined) return "member";
        const decoded = decodeCause(work.meta);
        // Metadata the host cannot read is never member work.
        return Result.isFailure(decoded)
          ? "unknown"
          : (decoded.success.workOrigin?.kind ?? "member");
      },
    ),
  );
  return (
    (["unrecorded", "unknown", "outside"] as const).find((cause) =>
      causes.has(cause),
    ) ?? "member"
  );
}

/** The metadata a new admission carries when it continues these Session works. */
export function continuedWorkMetadata(
  owner: SqliteOwner,
  sessionId: string,
  workIds: readonly (string | null)[],
  meta: Json | undefined,
  policy: HostMetaOptions | undefined,
): Json | undefined {
  return continuedWorkIds(owner, sessionId, workIds, policy).reduce<
    Json | undefined
  >((joined, workId) => {
    const previous =
      workId === null ? undefined : readWorkMetadata(owner, sessionId, workId);
    return mergeHostWorkMeta(
      policy,
      joined,
      previous?.meta,
      previous === undefined ? "unknown" : "continuation",
    );
  }, meta);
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
