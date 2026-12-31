/** SQL owned here; execution order and conditions stay with the caller. */
export const workMetadataSchema = {
  createSessionWorkMetadata: `CREATE TABLE IF NOT EXISTS session_work_metadata (
    session_id TEXT NOT NULL,
    work_id TEXT NOT NULL,
    meta_json TEXT,
    PRIMARY KEY (session_id, work_id)
  )`,
  createSessionWorkResumptions: `CREATE TABLE IF NOT EXISTS session_work_resumptions (
    session_id TEXT NOT NULL,
    work_id TEXT NOT NULL,
    previous_work_ids_json TEXT NOT NULL,
    resumed_at INTEGER NOT NULL,
    PRIMARY KEY (session_id, work_id)
  )`,
};
