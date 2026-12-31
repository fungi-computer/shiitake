/** SQL owned here; execution order and conditions stay with the caller. */
export const sessionWritersSchema = {
  createSessionWriters: `CREATE TABLE session_writers (
    session_id TEXT NOT NULL,
    writer TEXT NOT NULL,
    PRIMARY KEY (session_id, writer)
  )`,
  createSessionMailMembers: `CREATE TABLE IF NOT EXISTS session_mail_members (
    session_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    member TEXT NOT NULL,
    PRIMARY KEY (session_id, agent_id, member)
  )`,
};
