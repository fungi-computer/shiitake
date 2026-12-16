/**
 * Why a host refuses an archive or restore: the caller did not create the
 * Agent, is the Agent, the Agent has a running command or delegated work still
 * waiting to report back, its store predates the current schema, or the Agent
 * is archived.
 */
export const archiveRefusalReasons = [
  "not_creator",
  "self",
  "running",
  "pending",
  "unreadable",
  "archived",
] as const;
/** One reason in `archiveRefusalReasons`. */
export type ArchiveRefusalReason = (typeof archiveRefusalReasons)[number];

/**
 * A host's refusal to archive or restore an Agent, or to work with one that is
 * archived. It reaches the caller as a failure of the operation it refused.
 */
export class AgentArchiveRefused extends Error {
  override readonly name = "AgentArchiveRefused";
  constructor(
    readonly reason: ArchiveRefusalReason,
    message: string,
  ) {
    super(message);
  }
}

/**
 * A host's refusal of an Agent creating an Agent: the creator asked to give the
 * created Agent more than it holds, the host cannot tell which Agent is
 * creating, or the request id belongs to another creating Agent or Session. It
 * reaches the caller as an `agents.create` failure.
 */
export class AgentCreateRefused extends Error {
  override readonly name = "AgentCreateRefused";
  constructor(
    readonly reason: "exceeds_creator" | "no_creator" | "request_conflict",
    message: string,
  ) {
    super(message);
  }
}
