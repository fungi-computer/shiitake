/** SQL owned here; execution order and conditions stay with the caller. */
export const fleetStoreSchema = {
  createHubTeamAgents: `CREATE TABLE IF NOT EXISTS hub_team_agents (
        agent_id TEXT PRIMARY KEY,
        name TEXT NOT NULL UNIQUE,
        actor_user_id TEXT NOT NULL,
        created_by TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      ) STRICT`,
  alterHubTeamAgents: "ALTER TABLE hub_team_agents ADD COLUMN created_by TEXT",
  createHubTeamAgentCreateReceipts: `CREATE TABLE IF NOT EXISTS hub_team_agent_create_receipts (
        request_id TEXT PRIMARY KEY,
        actor_user_id TEXT NOT NULL,
        name TEXT NOT NULL,
        agent_id TEXT NOT NULL,
        computer_mode TEXT NOT NULL,
        FOREIGN KEY (agent_id) REFERENCES hub_team_agents (agent_id)
      ) STRICT`,
  createHubTeamAgentErasureIds: `CREATE TABLE IF NOT EXISTS hub_team_agent_erasure_ids (
        agent_id TEXT PRIMARY KEY
      ) STRICT`,
  createHubTeamAgentErasureScope: `CREATE TABLE IF NOT EXISTS hub_team_agent_erasure_scope (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),
        complete INTEGER NOT NULL CHECK(complete IN (0,1))
      ) STRICT`,
  createShiitakeFleetDelegations: `CREATE TABLE IF NOT EXISTS shiitake_fleet_delegations (
    request_id TEXT PRIMARY KEY, input TEXT NOT NULL, mail TEXT NOT NULL,
    receipt TEXT
  ) STRICT`,
  createShiitakeFleetHeldDelegations: `CREATE TABLE IF NOT EXISTS shiitake_fleet_held_delegations (
    request_id TEXT PRIMARY KEY
  ) STRICT`,
  createShiitakeFleetUndeliverableDelegations: `CREATE TABLE IF NOT EXISTS shiitake_fleet_undeliverable_delegations (
    request_id TEXT PRIMARY KEY
  ) STRICT`,
  createShiitakeFleetSettledDelegations: `CREATE TABLE IF NOT EXISTS shiitake_fleet_settled_delegations (
    request_id TEXT PRIMARY KEY
  ) STRICT`,
};
