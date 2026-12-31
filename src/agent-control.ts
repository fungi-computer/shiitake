import {
  AgentArchiveRefused,
  AgentCreateRefused,
} from "./agent-control-refusals.js";
export {
  AgentArchiveRefused,
  AgentCreateRefused,
  archiveRefusalReasons,
  type ArchiveRefusalReason,
} from "./agent-control-refusals.js";
import {
  CapabilityFailed,
  Mycelium,
  type CapabilitySource,
  type MyceliumJsonValue,
  type InvocationContext,
  type OperationRegistration,
  type CapabilitySession,
  OperationRefused,
} from "@fungi.computer/mycelium";
import type {
  Accepted,
  CancelResult,
  Held,
  ReadOptions,
  SessionSnapshot,
  SessionAgent,
  Session,
} from "@fungi.computer/session-wire";
import { z } from "zod";
import { agentSendInputSchema } from "@fungi.computer/agar/agent-send";
import {
  DirectoryError,
  delegationLetterStatusSchema,
  delegationStatusLimit,
} from "./fleet.js";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import {
  visitorFailureLine,
  withoutFailureReasons,
} from "@fungi.computer/session-wire/client-visitor";
import { reportCatchFailure } from "@fungi.computer/session-wire/failure";
import { mayReceiveMemberGuidance } from "@fungi.computer/agar/agents";
import { AGENT_REPLY_TAG } from "./internal/woodstock/index.js";
import { parseModelAddress } from "./model-preference.js";
import {
  reasoningLevels as modelReasoningLevels,
  type ModelPreference,
} from "@fungi.computer/session-wire/model-preference";

const id = z.string().min(1).max(256);
const agentInput = z.strictObject({ agentId: id });
const listInput = z.strictObject({
  archived: z
    .boolean()
    .default(false)
    .describe("List the archived Agents instead of the ones in use."),
});
const plainListInput = z.strictObject({});
const requestId = id.refine(
  (value) => new TextEncoder().encode(value).byteLength <= 256,
);
const modelAddress = z
  .string()
  .regex(/^[^/\s]+\/[^\s]+$/u)
  .max(513);
const reasoningLevel = z.enum(modelReasoningLevels);
const agentName = z.string().min(1).max(128);
const createInput = z
  .strictObject({
    requestId,
    name: agentName.optional(),
    folder: z.string().min(1).max(4096).optional(),
    model: modelAddress.optional(),
    reasoning: reasoningLevel.optional(),
    extensions: z.array(id).max(16).optional(),
  })
  .refine(
    ({ model, reasoning }) => reasoning === undefined || model !== undefined,
    {
      error: "reasoning needs a model",
      path: ["reasoning"],
    },
  );
const setModelInput = agentInput.extend({
  model: modelAddress,
  reasoning: reasoningLevel.optional(),
});
const createSessionInput = agentInput.extend({ requestId });
const sessionInput = z.strictObject({ agentId: id, sessionId: id });
/** Longest single `agents.wait`; callers wait again for longer. */
const maxWaitMs = 30_000;
const pageCursor = z.string().min(1).max(512);
const sessionsInput = agentInput.extend({
  after: pageCursor.nullable().default(null),
});
const readInput = sessionInput.extend({
  limit: z.number().int().min(1).max(200).nullable().default(null),
  /** A page's `oldestCursor`: read the page strictly before it. */
  before: pageCursor.nullable().default(null),
});
const answerInput = sessionInput.extend({
  askId: id,
  requestId,
  answers: z.json(),
});
const escalateInput = sessionInput.extend({
  itemId: id,
  note: z.string().min(1).max(1_000).exactOptional(),
});
/** Sender-authenticated submission for one child Session's routed Ask. */
export type AgentControlAnswerInput = Readonly<{
  agentId: string;
  sessionId: string;
  askId: string;
  requestId: string;
  answers: MyceliumJsonValue;
}>;
/** Sender-authenticated escalation of one item a child Session left waiting. */
export type AgentControlEscalateInput = Readonly<{
  agentId: string;
  sessionId: string;
  itemId: string;
  note?: string;
}>;
const closedReasons = z.enum([
  "answered",
  "declined",
  "withdrawn",
  "expired",
  "cancelled",
  "undeliverable",
]);
const notSenderRefusal = z.strictObject({
  status: z.literal("refused"),
  reason: z.enum(["not_sender", "no_provenance"]),
});
const unsupported = z.strictObject({
  status: z.literal("unavailable"),
  reason: z.literal("unsupported"),
});
/** Typed outcome of a sender's answer to a child Ask. */
export const answerOutput = z.discriminatedUnion("status", [
  z.strictObject({
    status: z.literal("answered"),
    via: z.enum(["in_turn", "follow_up"]),
    /** The child's follow-up command that carries the answer; wait on it. */
    commandId: id.exactOptional(),
  }),
  z.strictObject({ status: z.literal("not_found") }),
  z.strictObject({ status: z.literal("closed"), reason: closedReasons }),
  notSenderRefusal,
  unsupported,
]);
/** Typed outcome of a sender's escalation of a child's item. */
export const escalateOutput = z.discriminatedUnion("status", [
  z.strictObject({
    status: z.literal("escalated"),
    /** Who the item waits on now. */
    to: z.enum(["person", "agent"]),
    waitingOn: z
      .strictObject({ agentId: id, sessionId: id, name: id })
      .exactOptional(),
  }),
  z.strictObject({ status: z.literal("not_found") }),
  z.strictObject({ status: z.literal("closed"), reason: closedReasons }),
  notSenderRefusal,
  unsupported,
]);
/** Typed outcome of a sender's answer to a child Ask. */
export type AgentControlAnswerOutput = z.infer<typeof answerOutput>;
/** Typed outcome of a sender's escalation of a child's item. */
export type AgentControlEscalateOutput = z.infer<typeof escalateOutput>;
/** Wire schema naming the target Session and an exact-delegator goal action. */
export const goalControlInput = z.strictObject({
  agentId: id,
  sessionId: id,
  action: z.enum(["pause", "resume", "clear"]),
  reason: z.string().min(1).max(1000).regex(/\S/u),
});
/** Wire schema for a delegator's goal-control result or explicit refusal. */
export const goalControlOutput = z.discriminatedUnion("status", [
  z.strictObject({
    status: z.enum(["paused", "resumed", "cleared", "no_goal", "closed"]),
  }),
  z.strictObject({
    status: z.literal("refused"),
    reason: z.enum([
      "not_delegator",
      "no_provenance",
      "not_sender",
      "not_paused_by_delegator",
    ]),
  }),
  unsupported,
]);
/** Target and action for authenticated exact-delegator goal control. */
export type AgentControlGoalInput = z.infer<typeof goalControlInput>;
/** Outcome of authenticated exact-delegator goal control. */
export type AgentControlGoalOutput = z.infer<typeof goalControlOutput>;
const cancelInput = sessionInput.extend({ commandId: id });
const recallInput = sessionInput.extend({ requestId });
const waitInput = sessionInput.extend({
  commandId: id,
  timeoutMs: z
    .number()
    .int()
    .min(1)
    .max(maxWaitMs)
    .default(15_000)
    .describe(
      `Milliseconds to wait, 1 to ${String(maxWaitMs)} (default 15000). Call wait again to keep waiting.`,
    ),
});
const modelFacts = {
  model: modelAddress.exactOptional(),
  reasoning: reasoningLevel.exactOptional(),
};
const agentOutput = z.strictObject({
  agentId: id,
  name: id,
  createdBy: id.nullable().exactOptional(),
  ...modelFacts,
  workingDirectory: z.string().min(1).max(4096).exactOptional(),
});
const agentsOutput = z.array(agentOutput);
const createdAgentOutput = agentOutput.extend({ sessionId: id });
const offeredModelLimit = 200;
const modelsOutput = z.strictObject({
  models: z
    .array(
      z.strictObject({
        address: modelAddress,
        name: z.string().min(1).max(256),
      }),
    )
    .max(offeredModelLimit),
  truncated: z.boolean(),
});
const sessionSummaryOutput = z.union([
  z.strictObject({
    sessionId: id,
    createdAt: z.number(),
    lastActivityAt: z.number(),
    settledAt: z.number().nullable(),
    title: z.string(),
    state: z.enum(["needs_you", "running", "errored", "done", "unknown"]),
  }),
  z.strictObject({ sessionId: id, state: z.literal("unavailable") }),
]);
const sessionsOutput = z.strictObject({
  sessions: z.array(sessionSummaryOutput),
  next: pageCursor.nullable(),
});
/**
 * The goal extension's Session slot, read only for what a director needs. The
 * id is pinned to the extension's own contract by a test in shiitake-extensions.
 */
const goalExtensionId = "botanical-session-goal";
const goalSlotValue = z.looseObject({
  goal: z
    .looseObject({
      objective: z.string(),
      state: z.enum(["active", "paused"]),
      pauseCause: z.looseObject({ kind: z.string() }).nullable(),
    })
    .nullable(),
});
/** Most Sessions one `agents.status` reads, so a long history stays cheap. */
const statusSessionLimit = 32;
/** Most Sessions one `agents.status` opens to find the directed ones. */
const statusReadLimit = 128;
/** Wire schema for one directed Session's state. */
export const statusRow = z.strictObject({
  sessionId: id,
  title: z.string(),
  lastActivityAt: z.number(),
  state: z.enum([
    "working",
    "stopped_with_work_assigned",
    "waiting",
    "finished",
    "failed",
    // A state of a later host, which is never reported as finished.
    "unknown",
  ]),
  /** The work still assigned when the turn ended. */
  objective: z.string().exactOptional(),
  /** Why an assigned Session stopped: a paused goal's typed cause. */
  pausedBy: z.string().exactOptional(),
  /** Who a waiting Session waits on: an Agent's name, or a person. */
  waitingOn: z.string().exactOptional(),
});
/** Wire schema for `agents.status`. */
const hostedStatusOutput = z.strictObject({
  sessions: z.array(statusRow).max(statusSessionLimit),
  /** True when more Sessions exist than this call read. */
  truncated: z.boolean(),
});
/** A linked Agent has transport and correspondence facts, not hosted Session inventory. */
export const linkedStatusOutput = z.strictObject({
  kind: z.literal("linked"),
  connection: z.enum(["connected", "disconnected", "unknown"]),
  sessionState: z.literal("not_reported"),
  letters: z.array(delegationLetterStatusSchema).max(delegationStatusLimit),
  truncated: z.boolean(),
});
/** Linked transport and sender-local correspondence facts; live Local Session state is not reported. */
export type LinkedAgentControlStatus = z.infer<typeof linkedStatusOutput>;
/** Hosted Session inventory or explicitly linked transport/correspondence facts. */
export const statusOutput = z.union([hostedStatusOutput, linkedStatusOutput]);
/** Bounded, owner-decided state of the Sessions the caller delegated. */
export type AgentControlStatus = z.infer<typeof statusOutput>;
const terminalIdentityOutput = z.strictObject({
  commandId: id,
  outcome: z.enum(["completed", "cancelled", "failed", "interrupted"]),
});
/** Characters of a completed command's final assistant text that wait returns. */
const finalTextLimit = 16_384;
const diagnosticField = { diagnostic: z.string().max(200) };
const finalTextFields = {
  text: z.string().max(finalTextLimit),
  truncated: z.boolean(),
};
type WaitResult = z.input<typeof terminalIdentityOutput> & {
  diagnostic?: string;
  text?: string;
  truncated?: boolean;
  waitingOnYou?: z.input<typeof waitingOnYouField.waitingOnYou>;
};
/** Items the awaited Agent left waiting on the caller; child-authored text. */
const waitingOnYouField = {
  waitingOnYou: z
    .array(
      z.strictObject({
        itemId: id,
        kind: z.string().min(1).max(64),
        summary: z.string().min(1).max(200),
      }),
    )
    .max(8)
    .exactOptional(),
};
const terminalOutput = z.union([
  terminalIdentityOutput.extend(waitingOnYouField),
  terminalIdentityOutput.extend({ ...diagnosticField, ...waitingOnYouField }),
  terminalIdentityOutput.extend({ ...finalTextFields, ...waitingOnYouField }),
  terminalIdentityOutput.extend({
    ...diagnosticField,
    ...finalTextFields,
    ...waitingOnYouField,
  }),
]);
const waitOutput = z.union([
  terminalOutput,
  z.strictObject({ commandId: id, outcome: z.literal("timed_out") }),
]);
const acceptedOutput = z.strictObject({
  status: z.literal("accepted"),
  commandId: id,
});
const heldOutput = z.strictObject({
  status: z.literal("held"),
  reason: z.literal("recipient_offline"),
  message: z.literal("waiting: recipient offline"),
});
const delegationReceiptOutput = z.union([acceptedOutput, heldOutput]);
const cancelOutput = z.discriminatedUnion("status", [
  acceptedOutput,
  z.strictObject({ status: z.literal("unknown") }),
  z.strictObject({ status: z.literal("too_late"), commandId: id }),
]);
const jsonOutput = z.json();

/** Admit an archive refusal as a typed capability failure; rethrow anything else. */
function admitArchiveRefusal(operation: string, cause: unknown): never {
  if (cause instanceof AgentArchiveRefused)
    throw new CapabilityFailed({
      namespace: "agents",
      operation,
      cause: {
        kind: "OperationFailed",
        message: `archive:${cause.reason}: ${cause.message}`,
      },
      rawCause: cause,
    });
  throw cause;
}

/** Preserve the question owner's sanitized failure at the model-tool boundary. */
function admitAnswerFailure(cause: unknown): never {
  if (cause instanceof ShiitakeError)
    throw new CapabilityFailed({
      namespace: "agents",
      operation: "answer",
      cause: {
        kind: "OperationFailed",
        message: `answer:${cause.cause}: ${cause.message}`,
      },
      rawCause: cause,
    });
  return admitArchiveRefusal("answer", cause);
}

/** The address and thinking level a caller reads back for a model choice. */
function modelAnswer(preference: ModelPreference | undefined) {
  if (preference === undefined) return {};
  const answer = {
    model: `${preference.providerId}/${preference.modelId}`,
  };
  return preference.reasoning === undefined
    ? answer
    : { ...answer, reasoning: preference.reasoning };
}

/** One Agent as `list` and `create` report it. */
function agentAnswer(agent: AgentControlAgent) {
  const answer = {
    agentId: agent.agentId,
    name: agent.name,
    ...modelAnswer(agent.model),
  };
  const attributed =
    agent.createdBy === undefined
      ? answer
      : { ...answer, createdBy: agent.createdBy };
  return agent.workingDirectory === undefined
    ? attributed
    : { ...attributed, workingDirectory: agent.workingDirectory };
}

/** The public read options one Agent page request names. */
function pageOptions(limit: number | null, before: string | null): ReadOptions {
  let options: ReadOptions = {};
  if (limit !== null) options = { ...options, limit };
  if (before !== null) options = { ...options, before };
  return options;
}

function wireJson(value: SessionSnapshot): MyceliumJsonValue {
  return jsonOutput.parse(JSON.parse(JSON.stringify(value)));
}

/** One existing Agent visible within the caller's authorized project or Team. */
export type AgentControlAgent = Readonly<{
  agentId: string;
  /** The Agent's display name; hosts without a chosen name use the id. */
  name: string;
  /** Creating Agent, not the human credential owner; absent only when unreadable. */
  createdBy?: string | null;
  /** The model the host reports for this Agent, when it knows one. */
  model?: ModelPreference;
  /** Directory the Agent's tools work in, when the host has one. */
  workingDirectory?: string;
}>;

/** One host-offered model usable as an Agent's create or setModel choice. */
export type AgentControlModel = Readonly<{
  /** `provider/model` address accepted by `agents.create` and `agents.setModel`. */
  address: string;
  /** Provider's display name for the model. */
  name: string;
}>;

/** One host-authorized delegation, with the caller Session supplied by acquisition. */
export type AgentDelegationInput = Readonly<{
  /** Target Agent in the host's authorized scope. */
  agentId: string;
  /** Work to admit with the requested delivery. */
  text: string;
  /** Caller-owned identity reused for retries and request-based recall. */
  requestId: string;
}> &
  (
    | Readonly<{
        /** An existing conversation is required for a live steer. */
        sessionId: string;
        delivery: "steer";
      }>
    | Readonly<{
        /** Omitted to open a new Session when the recipient accepts. */
        sessionId?: string;
        delivery: "followUp";
        /**
         * Only for a send that opens a new Session. An objective sets that
         * Session's goal; false opts out. Omitted, the send's first line is
         * the objective. The host's directory applies it.
         */
        goal?: string | false;
      }>
  );

/** Exact authorized destination and caller's original send identity. */
export type AgentRecallInput = Readonly<{
  /** The authorized target Agent. */
  agentId: string;
  /** The target Session named by the original send. */
  sessionId: string;
  /** The original caller-owned request key, before host scoping. */
  requestId: string;
}>;

/** Host-only identity and admitted command metadata for one delegated send. */
export type AgentDelegationInvocation = Readonly<{
  toolCallId: string;
  sendIndex: number;
  commandId?: string;
  meta?: CapabilitySession["meta"];
  toolCallCode?: string;
}>;

/** Host-owned discovery and per-operation access to ordinary Agents. */
export type AgentControlDirectory = Readonly<{
  /**
   * The Agent whose Sessions call these tools. An Agent whose own record
   * names it as `createdBy` is its child: `status` lists all of that child's
   * Sessions, whichever of the caller's Sessions asks. Read when used.
   */
  callerAgentId?: () => string;
  /**
   * Whether an outsider, such as a website visitor, talks in this calling
   * Session. Its tools then say that work failed, never why. Absent when the
   * host has no such Sessions.
   */
  isOutsideSession?: (sessionId: string) => boolean;
  /**
   * Return Agents authorized by the host's current project or Team scope.
   * Archived Agents are left out unless `archived` asks for only those.
   */
  list: (
    signal: AbortSignal,
    options?: Readonly<{ archived?: boolean }>,
  ) => Promise<readonly AgentControlAgent[]>;
  /** The host's admitted linked-target view; undefined selects ordinary hosted status. */
  linkedStatus?: (
    agentId: string,
    signal: AbortSignal,
  ) => Promise<LinkedAgentControlStatus | undefined>;
  /** Host-scoped sends; follow-up work replies to the invoking Session. */
  send?: (
    input: AgentDelegationInput,
    sourceSessionId: string,
    signal: AbortSignal,
    invocation?: AgentDelegationInvocation,
  ) => Promise<Accepted | Held>;
  /** Recall under the same host-owned request identity as send. Never abort active work. */
  recall?: (
    input: AgentRecallInput,
    sourceSessionId: string,
    signal: AbortSignal,
  ) => Promise<CancelResult>;
  /** Answer a child Session's Ask as the Agent it waits on, from the calling Session. */
  answer?: (
    input: AgentControlAnswerInput,
    senderSessionId: string,
    signal: AbortSignal,
  ) => Promise<AgentControlAnswerOutput>;
  /** Pass a child's waiting item on to whom this Session's own work came from. */
  escalate?: (
    input: AgentControlEscalateInput,
    senderSessionId: string,
    signal: AbortSignal,
  ) => Promise<AgentControlEscalateOutput>;
  /** The delegating or making Agent's goal controls; absent on hosts without this door. */
  goal?: (
    input: AgentControlGoalInput,
    senderSessionId: string,
    signal: AbortSignal,
  ) => Promise<AgentControlGoalOutput>;
  /** Present only when this host authorizes ordinary Agent creation. */
  create?: (
    input: Readonly<{
      requestId: string;
      name?: string;
      /** Project-relative directory for the helper; omitted to inherit its creator's. */
      folder?: string;
      model?: ModelPreference;
      /**
       * Installed extensions to enable on the new Agent. The host refuses any
       * the creating Agent does not itself hold; none are copied implicitly.
       */
      extensions?: readonly string[];
    }>,
    signal: AbortSignal,
  ) => Promise<AgentControlAgent>;
  /** Present only when the host authorizes changing an Agent's future default. */
  setModel?: (
    input: Readonly<{ agentId: string; model: ModelPreference }>,
    signal: AbortSignal,
  ) => Promise<void>;
  /**
   * Present only when the host lets an Agent archive an Agent it created. The
   * host refuses (AgentArchiveRefused) any other target; nothing is deleted.
   */
  archive?: (
    input: Readonly<{ agentId: string }>,
    signal: AbortSignal,
  ) => Promise<void>;
  /** Restore an archived Agent; the same Agent-it-created rule as `archive`. */
  unarchive?: (
    input: Readonly<{ agentId: string }>,
    signal: AbortSignal,
  ) => Promise<void>;
  /** Present only when the host can list models offered by its signed-in providers. */
  models?: (signal: AbortSignal) => Promise<readonly AgentControlModel[]>;
  /** Optional host admission check before accepting a model-backed send. */
  checkModel?: (
    input: Readonly<{ agentId: string; sessionId?: string }>,
    signal: AbortSignal,
  ) => Promise<void>;
  /** Recheck authorization and open one addressed Agent for this operation. */
  open: (
    agentId: string,
    signal: AbortSignal,
  ) => Promise<
    Readonly<{
      agent: SessionAgent;
      /** Release operation access without stopping the target Agent. */
      release: () => Promise<void>;
    }>
  >;
}>;

async function withAgent<Value>(
  directory: AgentControlDirectory,
  operation: string,
  agentId: string,
  signal: AbortSignal,
  use: (agent: SessionAgent) => Promise<Value>,
): Promise<Value> {
  signal.throwIfAborted();
  const opened = await directory
    .open(agentId, signal)
    .catch((cause: unknown) => admitArchiveRefusal(operation, cause));
  try {
    signal.throwIfAborted();
    return await use(opened.agent);
  } catch (cause) {
    return admitArchiveRefusal(operation, cause);
  } finally {
    await opened.release();
  }
}

/** Classify one directed Session from its owner row and snapshot. */
function directedStatus(
  row: Extract<
    Awaited<ReturnType<SessionAgent["listSessions"]>>["sessions"][number],
    { title: string }
  >,
  snapshot: SessionSnapshot,
): z.infer<typeof statusRow> {
  const base = {
    sessionId: row.sessionId,
    title: row.title,
    lastActivityAt: row.lastActivityAt,
  };
  const slot = snapshot.extensions[goalExtensionId];
  const goal =
    slot?.status === "running"
      ? goalSlotValue.safeParse(slot.value).data?.goal
      : undefined;
  const person = snapshot.attention.find((item) => item.inbox !== false);
  const routed = snapshot.attention.find((item) => item.waitingOn);
  if (person === undefined && routed?.waitingOn !== undefined)
    return { ...base, state: "waiting", waitingOn: routed.waitingOn.name };
  if (person !== undefined)
    return { ...base, state: "waiting", waitingOn: "a person" };
  if (row.state === "running") return { ...base, state: "working" };
  if (row.state === "errored") return { ...base, state: "failed" };
  if (row.state === "unknown") return { ...base, state: "unknown" };
  if (goal === null || goal === undefined)
    return { ...base, state: "finished" };
  const assigned = {
    ...base,
    state: "stopped_with_work_assigned" as const,
    objective: goal.objective,
  };
  return goal.state === "paused" && goal.pauseCause !== null
    ? { ...assigned, pausedBy: goal.pauseCause.kind }
    : assigned;
}

/** Read within the original wait budget, including time spent opening the Agent. */
function readAgentSettlement(
  session: Session,
  commandId: string,
  timeoutMs: number,
  signal: AbortSignal,
  startedAt: number,
) {
  return session.readSettlement(commandId, {
    timeoutMs: Math.max(0, timeoutMs - (Date.now() - startedAt)),
    signal,
  });
}

/** Await one exact durable terminal without opening a transcript observation. */
export async function waitForAgentSettlement(
  session: Session,
  commandId: string,
  timeoutMs: number,
  signal: AbortSignal,
  startedAt = Date.now(),
) {
  const settled = await readAgentSettlement(
    session,
    commandId,
    timeoutMs,
    signal,
    startedAt,
  );
  if (settled === undefined)
    throw new CapabilityFailed({
      namespace: "agents",
      operation: "wait",
      cause: {
        kind: "OperationFailed",
        message: "Agent wait timed out; no terminal observed. Call wait again.",
      },
    });
  return settled;
}

/** Admit the host's model refusal as a typed capability failure; rethrow anything else. */
async function admitModelRefusal(
  operation: string,
  cause: unknown,
  models: AgentControlDirectory["models"],
  signal: AbortSignal,
): Promise<never> {
  if (!(cause instanceof ShiitakeError && cause.boundary === "model"))
    throw cause;
  let offered: readonly AgentControlModel[] = [];
  try {
    offered = (await models?.(signal)) ?? [];
  } catch (catalogFailure) {
    // Catalog diagnostics must not replace the original model refusal.
    signal.throwIfAborted();
    reportCatchFailure("agent-control.model-catalog", catalogFailure);
  }
  const addresses = offered.slice(0, 10).map((model) => model.address);
  const suffix =
    addresses.length === 0 ? "" : ` Offered: ${addresses.join(", ")}.`;
  throw new CapabilityFailed({
    namespace: "agents",
    operation,
    cause: {
      kind: "OperationFailed",
      message: `model:${cause.cause}: ${cause.message}${suffix}`,
    },
    rawCause: cause,
  });
}

/** Admit a creation refusal or a model refusal as a typed failure; rethrow anything else. */
function admitCreateFailure(
  cause: unknown,
  models: AgentControlDirectory["models"],
  signal: AbortSignal,
): Promise<never> {
  if (cause instanceof AgentCreateRefused)
    throw new CapabilityFailed({
      namespace: "agents",
      operation: "create",
      cause: {
        kind: "OperationFailed",
        message: `create:${cause.reason}: ${cause.message}`,
      },
      rawCause: cause,
    });
  return admitModelRefusal("create", cause, models, signal);
}

/** Compose one authorized Agent-control projection for a single run lease. */
export function createAgentControlSource(
  directory: AgentControlDirectory,
): CapabilitySource {
  const createSession = (
    operation: "create" | "createSession",
    agentId: string,
    requestId: string,
    signal: AbortSignal,
  ) =>
    withAgent(directory, operation, agentId, signal, (agent) =>
      agent.createSession(requestId),
    );
  const create = directory.create;
  const send = directory.send;
  const recall = directory.recall;
  const answer = directory.answer;
  const escalate = directory.escalate;
  const goal = directory.goal;
  const createOperation =
    create === undefined
      ? undefined
      : Mycelium.operation({
          replay: "unsafe",
          description:
            "Create one ordinary Agent (a subagent to spawn work on) and its first Session in the current authorized scope. Returns agentId and a usable sessionId: immediately agents.send with delivery: steer, then collect the reply with agents.wait; no separate createSession is needed. Reuse requestId when retrying the same creation and first Session. Optional name labels the Agent; model is a host-offered provider/model from agents.models; reasoning (minimal, low, medium, high, xhigh or max) needs model. folder: a project-relative directory for the helper to work in; defaults to yours. The result also returns name, workingDirectory (the helper's directory), and the requested model/reasoning default, absent when inherited. An unoffered model fails with model:rejected and up to ten offered addresses. A new Agent starts with the base roster; extensions may enable only extension ids the creating Agent holds. An unheld extension fails with create:exceeds_creator and creates nothing.",
          input: createInput,
          output: createdAgentOutput,
          execute: async (
            { requestId, name, folder, model, reasoning, extensions },
            context,
          ) => {
            let request: Parameters<typeof create>[0] = { requestId };
            if (name !== undefined) request = { ...request, name };
            if (folder !== undefined) request = { ...request, folder };
            if (extensions !== undefined) request = { ...request, extensions };
            if (model !== undefined) {
              const address = parseModelAddress(model);
              request = {
                ...request,
                model:
                  reasoning === undefined ? address : { ...address, reasoning },
              };
            }
            const created = await create(request, context.signal).catch(
              (cause: unknown) =>
                admitCreateFailure(cause, directory.models, context.signal),
            );
            const sessionId = await createSession(
              "create",
              created.agentId,
              requestId,
              context.signal,
            );
            return createdAgentOutput.parse({
              ...agentAnswer(created),
              sessionId,
            });
          },
        });
  const createOperations =
    createOperation === undefined ? {} : { create: createOperation };
  const setModel = directory.setModel;
  const modelOperations =
    setModel === undefined
      ? {}
      : {
          setModel: Mycelium.operation({
            replay: "unsafe",
            description:
              "Set an authorized Agent's default model, and optionally its thinking level (reasoning: minimal, low, medium, high, xhigh or max), for future inheriting runs. Use a provider/model address from agents.models, for example openai/gpt-6-astra. A model the host does not offer fails with model:rejected and up to ten offered addresses, and changes nothing. Session overrides and running turns stay unchanged.",
            input: setModelInput,
            output: z.null(),
            execute: async ({ agentId, model, reasoning }, context) => {
              const address = parseModelAddress(model);
              await setModel(
                {
                  agentId,
                  model:
                    reasoning === undefined
                      ? address
                      : { ...address, reasoning },
                },
                context.signal,
              ).catch((cause: unknown) =>
                admitModelRefusal(
                  "setModel",
                  cause,
                  directory.models,
                  context.signal,
                ),
              );
              return null;
            },
          }),
        };
  const archive = directory.archive;
  const unarchive = directory.unarchive;
  const archiveOperations =
    archive === undefined
      ? {}
      : {
          archive: Mycelium.operation({
            replay: "unsafe",
            description:
              "Archive an Agent you created, to tidy up once its work is done: it leaves agents.list and can no longer be sent work, but its Sessions and files stay, and agents.unarchive restores it. You cannot archive an Agent you did not create, or yourself (archive:not_creator, archive:self), and an Agent with a running command is refused (archive:running, naming the command); cancel it first.",
            input: agentInput,
            output: z.null(),
            execute: async ({ agentId }, context) => {
              await archive({ agentId }, context.signal).catch(
                (cause: unknown) => admitArchiveRefusal("archive", cause),
              );
              return null;
            },
          }),
        };
  const unarchiveOperations =
    unarchive === undefined
      ? {}
      : {
          unarchive: Mycelium.operation({
            replay: "unsafe",
            description:
              "Restore an archived Agent you created (find it with agents.list and archived: true). It returns to agents.list and can be sent work again.",
            input: agentInput,
            output: z.null(),
            execute: async ({ agentId }, context) => {
              await unarchive({ agentId }, context.signal).catch(
                (cause: unknown) => admitArchiveRefusal("unarchive", cause),
              );
              return null;
            },
          }),
        };
  const models = directory.models;
  const listModelOperations =
    models === undefined
      ? {}
      : {
          models: Mycelium.operation({
            replay: "safe",
            description: `List models offered by this host's signed-in or configured providers, as provider/model addresses for agents.create and agents.setModel. Returns at most ${String(offeredModelLimit)}; truncated reports more.`,
            input: z.strictObject({}),
            output: modelsOutput,
            execute: async (_input, context) => {
              const offered = await models(context.signal);
              return modelsOutput.parse({
                models: offered
                  .slice(0, offeredModelLimit)
                  .map(({ address, name }) => ({ address, name })),
                truncated: offered.length > offeredModelLimit,
              });
            },
          }),
        };
  return {
    id: "shiitake-agent-control",
    acquire: ({ signal, session }) => {
      signal.throwIfAborted();
      const sends = new WeakMap<InvocationContext, number>();
      const requestOperations: Record<string, OperationRegistration> = {};
      const answersOutsider = () =>
        !mayReceiveMemberGuidance({
          commandId: session?.commandId,
          outsideSession:
            session === undefined ||
            directory.isOutsideSession?.(session.sessionId) === true,
          meta: session?.meta,
        });
      if (answer !== undefined)
        requestOperations.answer = Mycelium.operation({
          replay: "unsafe",
          description:
            'Answer a question a sub-agent left waiting on you. A waiting_on_you item in an agent reply names its askId. Supply answers keyed by question id, for example {branch:{selected:["main"]}} or {branch:{selected:[],text:"Use the release branch"}}; answer every question using its offered labels or nonempty text. Any Session of the Agent the item waits on can answer, including from a new Session on the same Agent; other Agents, siblings included, are refused (not_sender). The answer reaches the sub-agent as one follow-up command, returned as commandId: agents.wait on it to collect the continued work. Reuse requestId when retrying the same answer. If it needs more than you can decide, agents.escalate bubbles it to your parent first. An item you leave keeps waiting on you; you are reminded at most twice. A person sees it only after escalation past every Agent or when its waiting Agent is gone.',
          input: answerInput,
          output: answerOutput,
          execute: async (input, context) => {
            if (session === undefined)
              return { status: "refused", reason: "no_provenance" };
            return answerOutput.parse(
              await answer(input, session.sessionId, context.signal).catch(
                admitAnswerFailure,
              ),
            );
          },
        });
      if (escalate !== undefined)
        requestOperations.escalate = Mycelium.operation({
          replay: "unsafe",
          description:
            "Pass a sub-agent's waiting item to your own parent when it needs more than you can decide; only at the root or with a gone parent does it reach a person. Use the itemId from a waiting_on_you entry. Any Session of the Agent it waits on may escalate; other Agents are refused (not_sender). An item you leave keeps waiting on you; you are reminded at most twice. A person is asked only when you escalate past every Agent or the waiting Agent is gone.",
          input: escalateInput,
          output: escalateOutput,
          execute: async (input, context) => {
            if (session === undefined)
              throw new OperationRefused(
                "Escalating requires an invoking Session",
              );
            return escalateOutput.parse(
              await escalate(input, session.sessionId, context.signal).catch(
                (cause: unknown) => admitArchiveRefusal("escalate", cause),
              ),
            );
          },
        });
      if (session !== undefined)
        requestOperations.status = Mycelium.operation({
          replay: "safe",
          description: `For a linked Agent, returns kind: linked, transport connection (not command acceptance), sessionState: not_reported, and at most 32 of your own letters with recorded receipt states; settled is not proof of success. For a hosted Agent, say what each Session of one Agent you are responsible for is doing now: working, waiting (with waitingOn naming the Agent or person), stopped_with_work_assigned (it ended its turn while its goal is still open or paused; objective names the work and pausedBy a paused goal's cause), finished, failed or unknown (a state this version cannot read; never take it as finished). Every Session of an Agent you created is listed, from any of your Sessions; of any other Agent, only Sessions your Agent first delegated to by mail. At most ${String(statusSessionLimit)} among the ${String(statusReadLimit)} most relevant; truncated reports more. Follow a stopped Session up with agents.send or agents.goal.`,
          input: agentInput,
          output: statusOutput,
          execute: async ({ agentId }, context) => {
            const linked = await directory.linkedStatus?.(
              agentId,
              context.signal,
            );
            if (linked !== undefined) return linkedStatusOutput.parse(linked);
            return statusOutput.parse(
              await withAgent(
                directory,
                "status",
                agentId,
                context.signal,
                async (agent) => {
                  const rows: z.infer<typeof statusRow>[] = [];
                  const caller = directory.callerAgentId?.();
                  // createdBy on the child's own record is the parent edge.
                  const created =
                    caller !== undefined &&
                    (await directory.list(context.signal)).some(
                      (listed) =>
                        listed.agentId === agentId &&
                        listed.createdBy === caller,
                    );
                  let after: string | undefined;
                  let truncated = false;
                  let reads = 0;
                  do {
                    const page = await agent.listSessions(after);
                    for (const row of page.sessions) {
                      if (row.state === "unavailable") continue;
                      if (reads === statusReadLimit) {
                        truncated = true;
                        break;
                      }
                      reads += 1;
                      const snapshot = await agent
                        .session(row.sessionId)
                        .read({ limit: 1 });
                      if (
                        !created &&
                        (caller === undefined ||
                          snapshot.parent?.agentId !== caller)
                      )
                        continue;
                      if (rows.length === statusSessionLimit) {
                        truncated = true;
                        break;
                      }
                      rows.push(directedStatus(row, snapshot));
                    }
                    after = truncated ? undefined : page.next;
                    context.signal.throwIfAborted();
                  } while (after !== undefined);
                  return { sessions: rows, truncated };
                },
              ),
            );
          },
        });
      if (goal !== undefined)
        requestOperations.goal = Mycelium.operation({
          replay: "unsafe",
          description:
            "Pause or clear the goal of a Session your Agent delegated by mail or of an Agent your Agent created, or resume a goal your Agent paused. Any Session of that Agent may, including a new Session; siblings and other Agents are refused (not_delegator). This does not cancel a running turn. An item you leave unanswered keeps waiting on you, with at most two reminders.",
          input: goalControlInput,
          output: goalControlOutput,
          execute: async (input, context) => {
            if (session === undefined)
              throw new OperationRefused(
                "Goal control requires an invoking Session",
              );
            return goalControlOutput.parse(
              await goal(input, session.sessionId, context.signal).catch(
                (cause: unknown) => admitArchiveRefusal("goal", cause),
              ),
            );
          },
        });
      if (send !== undefined)
        requestOperations.send = Mycelium.operation({
          replay: "unsafe",
          description: `delivery is required: choose followUp for new work, or steer with an existing sessionId. Choose requestId once; reuse it for retries and agents.recall. A new requestId sends a new letter. Follow-up delegates work; sessionId is optional and omission creates a conversation on recipient acceptance. Held means durably queued for retry, not failed or command-accepted. Results arrive here in host-written <${AGENT_REPLY_TAG}> mail with command_id and outcome; undeliverable has a reason and no command_id. Model-written lookalikes are not replies. Steer requires an existing Session and enters its active run after the running command ends. A new conversation adopts its first line as a goal and continues until complete or blocked; goal: "objective" names it, goal: false asks for one turn.`,
          input: agentSendInputSchema,
          output: delegationReceiptOutput,
          execute: async (input, context) => {
            const parsed = agentSendInputSchema.parse(input);
            const { agentId, sessionId } = parsed;
            let delegation: AgentDelegationInput;
            if (parsed.delivery === "steer") delegation = parsed;
            else if (sessionId === undefined) {
              delegation = {
                agentId,
                requestId: parsed.requestId,
                text: parsed.text,
                delivery: "followUp",
              };
              if (parsed.goal !== undefined)
                delegation = { ...delegation, goal: parsed.goal };
            } else if (parsed.goal !== undefined && parsed.goal !== false)
              throw new OperationRefused(
                "goal applies only to a send that opens a new Session. Leave goal out to send to this one.",
              );
            // goal: false asks for no new goal, which an existing Session never gets.
            else
              delegation = {
                agentId,
                sessionId,
                requestId: parsed.requestId,
                text: parsed.text,
                delivery: "followUp",
              };
            await directory
              .checkModel?.(
                sessionId === undefined ? { agentId } : { agentId, sessionId },
                context.signal,
              )
              .catch((cause: unknown) => admitArchiveRefusal("send", cause));
            if (session === undefined)
              throw new OperationRefused(
                "Agent sends require an invoking Session",
              );
            const sendIndex = sends.get(context) ?? 0;
            sends.set(context, sendIndex + 1);
            let invocation: AgentDelegationInvocation = {
              toolCallId: context.toolCallId ?? context.executionId,
              sendIndex,
            };
            if (context.toolCallCode !== undefined)
              invocation = {
                ...invocation,
                toolCallCode: context.toolCallCode,
              };
            if (session.commandId !== undefined)
              invocation = {
                ...invocation,
                commandId: session.commandId,
              };
            if (session.meta !== undefined)
              invocation = { ...invocation, meta: session.meta };
            const receipt = await send(
              delegation,
              session.sessionId,
              context.signal,
              invocation,
            ).catch((cause: unknown) => {
              if (
                cause instanceof DirectoryError &&
                cause.code === "request_conflict"
              )
                throw new OperationRefused(
                  "This requestId was already used for different work. Retry its original input, or choose a new requestId for new work.",
                );
              return admitArchiveRefusal("send", cause);
            });
            return delegationReceiptOutput.parse(
              receipt.status === "accepted"
                ? { status: receipt.status, commandId: receipt.commandId }
                : receipt,
            );
          },
        });
      if (recall !== undefined)
        requestOperations.recall = Mycelium.operation({
          replay: "unsafe",
          description:
            "Recall your send by its original requestId on the exact authorized Agent and Session. Only still-pending work can be cancelled; active work is never aborted. Repeat the same recall after an uncertain response. An unknown request returns unknown with no commandId; known work that has started or settled returns too_late with its commandId.",
          input: recallInput,
          output: cancelOutput,
          execute: async (input, context) => {
            if (session === undefined)
              throw new OperationRefused("Recall requires an invoking Session");
            return cancelOutput.parse(
              await recall(input, session.sessionId, context.signal).catch(
                (cause: unknown) => admitArchiveRefusal("recall", cause),
              ),
            );
          },
        });
      return Promise.resolve({
        snapshot: {
          version: "shiitake-agent-control-v10",
          modules: [
            Mycelium.module({
              id: "shiitake-agent-control",
              name: "agents",
              description: "Inspect and direct authorized Agents and Sessions.",
              operations: {
                list: Mycelium.operation({
                  replay: "safe",
                  description:
                    archive === undefined
                      ? "List currently authorized Agents (subagents you can send work to) by stable address, each with its display name and, when the host knows them, its model, thinking level and working directory."
                      : "List currently authorized Agents (subagents you can send work to) by stable address, each with its display name and, when the host knows them, its model, thinking level and working directory. Archived Agents are left out; pass archived: true to list only those.",
                  // Only a host that can archive has archived Agents to list.
                  input: archive === undefined ? plainListInput : listInput,
                  output: agentsOutput,
                  execute: async (input, context) =>
                    agentsOutput.parse(
                      (archive === undefined
                        ? await directory.list(context.signal)
                        : await directory.list(context.signal, {
                            archived: listInput.parse(input).archived,
                          })
                      ).map(agentAnswer),
                    ),
                }),
                ...createOperations,
                ...modelOperations,
                ...archiveOperations,
                ...unarchiveOperations,
                ...listModelOperations,
                createSession: Mycelium.operation({
                  replay: "unsafe",
                  description:
                    "Create a Session for one authorized Agent. Reuse requestId when retrying the same creation.",
                  input: createSessionInput,
                  output: z.strictObject({ sessionId: id }),
                  execute: async ({ agentId, requestId }, context) => ({
                    sessionId: await createSession(
                      "createSession",
                      agentId,
                      requestId,
                      context.signal,
                    ),
                  }),
                }),
                sessions: Mycelium.operation({
                  replay: "safe",
                  description:
                    "List bounded saved Sessions for one authorized Agent.",
                  input: sessionsInput,
                  output: sessionsOutput,
                  execute: async (input, context) => {
                    const { agentId, after } = input;
                    const page = await withAgent(
                      directory,
                      "sessions",
                      agentId,
                      context.signal,
                      (agent) => agent.listSessions(after ?? undefined),
                    );
                    return sessionsOutput.parse({
                      sessions: page.sessions.map((row) =>
                        row.state === "unavailable"
                          ? row
                          : { ...row, settledAt: row.settledAt ?? null },
                      ),
                      next: page.next ?? null,
                    });
                  },
                }),
                read: Mycelium.operation({
                  replay: "safe",
                  description:
                    "Read a bounded page of a Session with exact Pi messages, newest first. While hasMore is true, pass the page's oldestCursor as before to read older history, back to the first message.",
                  input: readInput,
                  output: jsonOutput,
                  execute: async (input, context) => {
                    const { agentId, sessionId, limit, before } = input;
                    const page = await withAgent(
                      directory,
                      "read",
                      agentId,
                      context.signal,
                      (agent) =>
                        agent
                          .session(sessionId)
                          .read(pageOptions(limit, before)),
                    );
                    return wireJson(
                      answersOutsider() ? withoutFailureReasons(page) : page,
                    );
                  },
                }),
                ...requestOperations,
                cancel: Mycelium.operation({
                  replay: "unsafe",
                  description:
                    "Cancel exactly one previously accepted command on an authorized Session.",
                  input: cancelInput,
                  output: cancelOutput,
                  execute: async ({ agentId, sessionId, commandId }, context) =>
                    cancelOutput.parse(
                      await withAgent(
                        directory,
                        "cancel",
                        agentId,
                        context.signal,
                        (agent) =>
                          agent.session(sessionId).cancel({ commandId }),
                      ),
                    ),
                }),
                wait: Mycelium.operation({
                  replay: "safe",
                  description: `Wait up to timeoutMs (1 to ${String(maxWaitMs)}, default 15000) for one exact command terminal on an authorized Session, such as a subagent's task. Returns outcome: timed_out when no terminal was observed within that time; this does not cancel the command or mean it failed. Call again with the same commandId to keep waiting. A completed command also returns its final assistant text, at most ${String(finalTextLimit)} characters with truncated set when cut; other outcomes return no text.`,
                  input: waitInput,
                  output: waitOutput,
                  execute: async (
                    { agentId, sessionId, commandId, timeoutMs },
                    context,
                  ) => {
                    const startedAt = Date.now();
                    const settlement = await withAgent(
                      directory,
                      "wait",
                      agentId,
                      context.signal,
                      (agent) =>
                        readAgentSettlement(
                          agent.session(sessionId),
                          commandId,
                          timeoutMs,
                          context.signal,
                          startedAt,
                        ),
                    );
                    if (settlement === undefined)
                      return { commandId, outcome: "timed_out" as const };
                    const { terminal: settled, content: text } = settlement;
                    const result: WaitResult = {
                      commandId: settled.commandId,
                      outcome: settled.outcome,
                    };
                    if (settled.diagnostic !== null)
                      result.diagnostic = answersOutsider()
                        ? visitorFailureLine
                        : settled.diagnostic.slice(0, 200);
                    if (settled.outcome === "completed" && text.length > 0) {
                      result.text = text.slice(0, finalTextLimit);
                      result.truncated = text.length > finalTextLimit;
                    }
                    if (settlement.waitingOnYou.length > 0)
                      result.waitingOnYou = [...settlement.waitingOnYou];
                    return terminalOutput.parse(result);
                  },
                }),
              },
            }),
          ],
        },
        release: () => Promise.resolve(),
      });
    },
  };
}
