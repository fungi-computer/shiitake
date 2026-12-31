/** SQL owned here; execution order and conditions stay with the caller. */
export const sessionStoreSchema = {
  createWoodstockSchema:
    "CREATE TABLE woodstock_schema (version INTEGER NOT NULL, protocol TEXT NOT NULL)",
  createSessionEntries: `
    CREATE TABLE IF NOT EXISTS session_entries (
      id TEXT PRIMARY KEY,
      session_id TEXT NOT NULL,
      parent_id TEXT,
      sequence INTEGER NOT NULL,
      type TEXT NOT NULL,
      role TEXT,
      state TEXT NOT NULL CHECK (state IN ('complete', 'streaming')),
      request_id TEXT,
      work_id TEXT,
      data_json TEXT NOT NULL,
      timestamp INTEGER NOT NULL,
      completed_at INTEGER,
      UNIQUE (session_id, sequence)
    )
  `,
  createSessionLineageDamage:
    "CREATE TABLE IF NOT EXISTS session_lineage_damage (session_id TEXT PRIMARY KEY)",
  createSessionEntriesLineageReplace: `
    CREATE TRIGGER IF NOT EXISTS session_entries_lineage_replace
    BEFORE INSERT ON session_entries
    WHEN EXISTS (
      SELECT 1 FROM session_entries AS child
       WHERE child.parent_id = NEW.id
         AND (child.session_id != NEW.session_id
              OR child.sequence <= NEW.sequence
              OR NEW.state != 'complete'))
    BEGIN
      SELECT RAISE(ABORT, 'Session entry would strand its children');
    END
  `,
  createSessionEntriesLineageReplacePosition: `
    CREATE TRIGGER IF NOT EXISTS session_entries_lineage_replace_position
    BEFORE INSERT ON session_entries
    WHEN EXISTS (
      SELECT 1 FROM session_entries AS held
        JOIN session_entries AS child ON child.parent_id = held.id
       WHERE held.session_id = NEW.session_id
         AND held.sequence = NEW.sequence
         AND held.id != NEW.id)
    BEGIN
      SELECT RAISE(ABORT, 'Session entry would strand its children');
    END
  `,
  createSessionEntriesDamagedSession: (brokenSessionMessage: string) => `
    CREATE TRIGGER IF NOT EXISTS session_entries_damaged_session
    BEFORE INSERT ON session_entries
    WHEN EXISTS (
      SELECT 1 FROM session_lineage_damage WHERE session_id = NEW.session_id)
    BEGIN
      SELECT RAISE(ABORT, '${brokenSessionMessage}');
    END
  `,
  createSessionEntriesLineageInsert: `
    CREATE TRIGGER IF NOT EXISTS session_entries_lineage_insert
    BEFORE INSERT ON session_entries
    BEGIN
      SELECT RAISE(ABORT, 'Session entry parent is not an earlier complete entry of its Session')
       WHERE NEW.parent_id IS NOT NULL AND NOT EXISTS (
         SELECT 1 FROM session_entries AS parent
          WHERE parent.id = NEW.parent_id
            AND parent.session_id = NEW.session_id
            AND parent.state = 'complete'
            AND parent.sequence < NEW.sequence);
      SELECT RAISE(ABORT, 'Session already has a root entry')
       WHERE NEW.parent_id IS NULL AND EXISTS (
         SELECT 1 FROM session_entries AS other
          WHERE other.session_id = NEW.session_id
            AND other.state = 'complete'
            AND other.id != NEW.id);
    END
  `,
  createSessionEntriesLineageUpdate: `
    CREATE TRIGGER IF NOT EXISTS session_entries_lineage_update
    BEFORE UPDATE OF id, session_id, parent_id, sequence, state
    ON session_entries
    BEGIN
      SELECT RAISE(ABORT, 'Session entry lineage columns are immutable');
    END
  `,
  createSessionEntriesLineageDelete: `
    CREATE TRIGGER IF NOT EXISTS session_entries_lineage_delete
    BEFORE DELETE ON session_entries
    WHEN EXISTS (SELECT 1 FROM sessions WHERE id = OLD.session_id)
     AND EXISTS (SELECT 1 FROM session_entries WHERE parent_id = OLD.id)
    BEGIN
      SELECT RAISE(ABORT, 'Session entry still has children');
    END
  `,
  createSessions: `
    CREATE TABLE IF NOT EXISTS sessions (
      id TEXT PRIMARY KEY,
      cwd TEXT NOT NULL,
      parent_session TEXT,
      leaf_id TEXT,
      created_at INTEGER NOT NULL,
      updated_at INTEGER NOT NULL,
      metadata_json TEXT
    )
  `,
  createSessionCreationReceipts: `
    CREATE TABLE IF NOT EXISTS session_creation_receipts (
      request_id TEXT PRIMARY KEY,
      session_id TEXT NOT NULL UNIQUE REFERENCES sessions(id)
    )
  `,
  createIdxSessionEntriesParent:
    "CREATE INDEX IF NOT EXISTS idx_session_entries_parent ON session_entries(parent_id)",
  dropIF: "DROP INDEX IF EXISTS idx_session_entries_lineage",
  createIdxSessionEntriesAncestry: `CREATE INDEX IF NOT EXISTS idx_session_entries_ancestry
       ON session_entries(id, session_id, parent_id, sequence, state, type)`,
  createIdxSessionEntriesSession:
    "CREATE INDEX IF NOT EXISTS idx_session_entries_session ON session_entries(session_id, sequence)",
  createIdxSessionEntriesStreaming:
    "CREATE INDEX IF NOT EXISTS idx_session_entries_streaming ON session_entries(session_id, state)",
  createIdxSessionEntriesRequest: `CREATE UNIQUE INDEX IF NOT EXISTS idx_session_entries_request
       ON session_entries(session_id, request_id)
       WHERE request_id IS NOT NULL`,
  createIdxSessionEntriesWork:
    "CREATE INDEX IF NOT EXISTS idx_session_entries_work ON session_entries(work_id, sequence)",
  createIdxSessionEntriesWorkTerminal: `CREATE INDEX IF NOT EXISTS idx_session_entries_work_terminal
       ON session_entries(session_id, work_id)
       WHERE type IN ('run_terminal', 'work_terminal')`,
  createIdxSessionEntriesModelPreference: `CREATE INDEX IF NOT EXISTS idx_session_entries_model_preference
       ON session_entries(session_id, sequence)
       WHERE type = 'model_preference'`,
  createIdxSessionEntriesCancellationTarget: `CREATE INDEX IF NOT EXISTS idx_session_entries_cancellation_target
       ON session_entries(session_id, json_extract(data_json, '$.targetWorkId'))
       WHERE type = 'cancellation'`,
  createIdxSessionEntriesSuccessfulTool: `CREATE INDEX IF NOT EXISTS idx_session_entries_successful_tool
      ON session_entries(session_id, work_id, json_extract(data_json, '$.call.id'))
      WHERE type = 'tool_outcome' AND json_extract(data_json, '$.result.isError') = 0`,
  createSessionRequestWithdrawals: `
    CREATE TABLE IF NOT EXISTS session_request_withdrawals (
      session_id TEXT NOT NULL,
      request_id TEXT NOT NULL,
      PRIMARY KEY (session_id, request_id)
    )
  `,
  createSessionCommandAdmissions: `
    CREATE TABLE IF NOT EXISTS session_command_admissions (
      id TEXT PRIMARY KEY,
      session_id TEXT NOT NULL,
      sequence INTEGER NOT NULL,
      request_id TEXT NOT NULL,
      work_id TEXT NOT NULL,
      data_json TEXT NOT NULL,
      timestamp INTEGER NOT NULL,
      origin_kind TEXT NOT NULL CHECK (origin_kind IN ('user', 'extension')),
      origin_id TEXT,
      origin_correlation TEXT,
      CHECK ((origin_kind = 'user') = (origin_id IS NULL)),
      CHECK (origin_kind = 'extension' OR origin_correlation IS NULL),
      -- This orders durable acceptance facts, not conversation entries.
      UNIQUE (session_id, sequence),
      UNIQUE (session_id, request_id),
      UNIQUE (session_id, work_id)
    )
  `,
};
