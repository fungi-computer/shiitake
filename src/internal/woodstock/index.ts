import type { HostMetaOptions } from "@fungi.computer/session-wire/host-meta";
import type { SandboxFailureEvent } from "@fungi.computer/mycelium";
import { type Json } from "@fungi.computer/session-wire/extensions";
import type {
  MuleError,
  MuleEvent,
  MuleIdentity,
  MuleRetryObservation,
} from "@fungi.computer/mule/effect";
import * as Effect from "effect/Effect";
import type * as Scope from "effect/Scope";

import type {
  ColdSessionPage,
  ColdSessionPageRequest,
} from "../../cold-sessions.js";
import type {
  ReadOptions,
  PromptCommand,
  SessionExtensionSlots,
  SessionSnapshot,
} from "@fungi.computer/session-wire";
import {
  lastAnswerText,
  textWriter,
} from "@fungi.computer/mule/assistant-text";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import {
  decodeClientReadOptions,
  decodeClientSessionCreationRequestId,
  decodeClientSessionId,
} from "@fungi.computer/session-wire/client-boundary";
import type { ShiitakeOptions, SqliteOwner } from "../contracts.js";
import {
  heldCreditReason,
  type CommandSettlement,
} from "@fungi.computer/session-wire";
import { retryFailureReason } from "../run-failure-reason.js";
import { publishOwnerObservation } from "../observation-kernel.js";
import { readColdSessionPageOwned } from "./cold-sessions.js";
import type { ObservedActivity } from "../session-status.js";
import {
  diagnosticsByWorkId,
  projectCommandSettlement,
  readClientReplayPage,
  readClientSnapshot,
  type ClientReplayPage,
} from "./client-projection.js";
import { sessionIds } from "./identities.js";
import { decodeWoodstockCursor } from "./cursor.js";
import { openProgress, openToolProgress } from "./progress.js";
import {
  sameStoredSessionEntry,
  withoutPartial,
  type LiveRetryEvent,
  entryCodec,
  type OutputKind,
  type AgentLinePolicy,
  type PersistableSessionEntry,
  type StoredSessionEntry,
} from "./session-entry.js";
import {
  redactOwned,
  retainedOutput,
  type RedactedOutput,
} from "../redaction.js";
import {
  appendSessionEntry,
  appendCompactionTransitionOwned,
  appendCompactionNoticeOwned,
  placeCompactionTransitionOwned,
  type CompactionNoticeInput,
  acceptSessionAbort,
  acceptSessionCancellation,
  completeSessionLeaf,
  prepareSessionRun,
  prepareSessionStore,
  readRecordedEnding,
  readSessionEntriesForWork,
  readWorkEntriesMatching,
  PermanentSettlementError,
  readSessionCommandAdmission,
  endUnfinishedCalls,
  settleSessionControls,
  takePendingSessionControls,
  readSessionEntryById,
  selectSessionBranch,
  forkSessionAt,
  type AcceptedCommand,
  type EnqueueAcceptedWork,
  type AppendCompactionInput,
  type PreparedSessionRun,
  type RecoveredPartial,
  type RunContract,
  type RecordAcceptedCancellation,
  type SessionQueueHead,
  type StoredSessionRow,
  type WorkEntryMatch,
  readStoredSessionSummary as readSessionSummaryOwned,
  readStoredSessionFactPage,
  createStoredSession,
  createStoredSessionWithinTransaction,
  deleteStoredSession,
  appendOperatorEntry,
  withSessionRead,
} from "./session-store.js";
import {
  readSessionInboxPage,
  recordSessionInboxDeletion,
} from "./session-inbox.js";
import { readSessionAttention } from "./session-attention.js";

export * from "./extension-store.js";
export { boundLoadedPictures, boundsPictures } from "./session-store.js";
export {
  forgetRunStarts,
  recordRunStart,
  restartedMidTask,
  restartedTooOften,
  uncountRunStart,
} from "./run-restarts.js";
export { forgetRunCalls, runModelCalls } from "./run-calls.js";
export {
  PermanentSettlementError,
  type SettlementFault,
  readRecordedReplaySafe,
  readWoodstockStoreProtocol,
  upgradeWoodstockStore,
} from "./session-store.js";
export { decodeWoodstockCursor } from "./cursor.js";
export {
  compactionEntrySequence,
  readLatestPendingPrompt,
} from "./client-projection.js";
export {
  createFleetDirectoryStore,
  createFleetDelegationStore,
} from "./fleet-store.js";
export * from "./session-attention.js";
export * from "./session-writers.js";
export * from "./work-senders.js";
import { readSessionParent } from "./work-senders.js";
export * from "./session-delegator.js";
export {
  deliverSessionGrants,
  prepareSessionGrants,
  readSessionGrants,
  type GrantsDelivery,
  type GrantsDeliveryResult,
} from "./session-grants.js";
export * from "./progress.js";
export * from "./compaction-activity.js";
export * from "./agent-reply.js";
export * from "./session-entry.js";
export * from "./session-store.js";
export * from "./session-controls.js";
import { forgetSentNow } from "./session-controls.js";
export * from "./session-inbox.js";
export { contextMessageIds } from "./run-recovery.js";
export * from "./storage-admission.js";

/** Record one compaction notice and publish it to observers. */
export function appendCompactionNotice(
  owner: SqliteOwner,
  input: CompactionNoticeInput,
): StoredSessionRow {
  const row = appendCompactionNoticeOwned(owner, input);
  publishOwnerObservation(owner, input.sessionId);
  return row;
}

/** Append compaction through Woodstock's ordinary owner-observation boundary. */
export function appendCompactionTransition(
  owner: SqliteOwner,
  input: AppendCompactionInput,
): StoredSessionRow {
  const row = appendCompactionTransitionOwned(owner, input);
  publishOwnerObservation(owner, input.sessionId);
  return row;
}

/** Place a background summary, head-checked in the append transaction. */
export function placeCompactionTransition(
  owner: SqliteOwner,
  input: AppendCompactionInput,
): StoredSessionRow | "stale" {
  const placed = placeCompactionTransitionOwned(owner, input);
  if (placed !== "stale") publishOwnerObservation(owner, input.sessionId);
  return placed;
}

function rejected(message: string): ShiitakeError {
  return new ShiitakeError("store", "rejected", message);
}

function workMissing(message: string): PermanentSettlementError {
  return new PermanentSettlementError(
    "work_missing",
    message,
    "store",
    "rejected",
  );
}

function conflict(message: string): ShiitakeError {
  return new ShiitakeError("store", "conflict", message);
}

function storeEffect<A>(operation: () => A): Effect.Effect<A, ShiitakeError> {
  return Effect.try({
    try: operation,
    catch: (error) =>
      error instanceof ShiitakeError
        ? error
        : new ShiitakeError(
            "store",
            "rejected",
            "Native Session store operation failed",
            undefined,
            error,
          ),
  });
}

/** Prepare Woodstock's retained Session and private admission schema. */
export function prepareWoodstockSchema(
  owner: SqliteOwner,
): Effect.Effect<void, ShiitakeError> {
  return storeEffect(() => {
    prepareSessionStore(owner);
  });
}

/** Atomically cancel one exact owner-issued command. */
export function cancelSession(
  owner: SqliteOwner,
  sessionId: string,
  commandId: string,
  onlyIfPending: boolean | undefined,
  readQueueHead: () => SessionQueueHead,
  record: RecordAcceptedCancellation,
  meta: Json | undefined,
) {
  return storeEffect(() => {
    const cancellation = acceptSessionCancellation(
      owner,
      sessionId,
      commandId,
      readQueueHead,
      record,
      onlyIfPending,
      meta,
    );
    if (cancellation?.delivery === "new")
      publishOwnerObservation(owner, sessionId, "settlement");
    return cancellation;
  });
}

/** Deliver one pending control through an active Mule safe point. */
export function takeSessionControls(
  owner: SqliteOwner,
  input: Readonly<{
    sessionId: string;
    workId: string;
  }>,
): Effect.Effect<
  readonly Readonly<{
    workId: string;
    requestId: string;
    message: import("@fungi.computer/mule/effect").Message;
  }>[],
  ShiitakeError
> {
  return storeEffect(() => {
    const messages = takePendingSessionControls(
      owner,
      input.sessionId,
      input.workId,
    );
    forgetSentNow(
      owner,
      messages.map(({ workId }) => workId),
    );
    if (messages.length > 0) publishOwnerObservation(owner, input.sessionId);
    return messages;
  });
}

/** Record terminals for controls delivered through one settled parent run. */
export function settleControls(
  owner: SqliteOwner,
  input: Readonly<{
    sessionId: string;
    parentWorkId: string;
    outcome: "completed" | "cancelled" | "failed" | "interrupted";
    diagnostic: string | undefined;
    enqueue: EnqueueAcceptedWork;
    hostMeta?: HostMetaOptions | undefined;
  }>,
): Effect.Effect<void, ShiitakeError> {
  return storeEffect(() => {
    settleSessionControls(owner, input);
    publishOwnerObservation(owner, input.sessionId, "settlement");
  });
}

/** Resolve Session-scoped abort to private work and record it atomically. */
export function abortSession(
  owner: SqliteOwner,
  sessionId: string,
  readQueueHead: () => SessionQueueHead,
  record: RecordAcceptedCancellation,
  meta?: Json,
) {
  return storeEffect(() => {
    const cancellation = acceptSessionAbort(
      owner,
      sessionId,
      readQueueHead,
      record,
      meta,
    );
    publishOwnerObservation(owner, sessionId, "settlement");
    return cancellation?.accepted;
  });
}

/** Select one complete entry as the active Session lineage leaf. */
export function branchSession(
  owner: SqliteOwner,
  input: Readonly<{
    sessionId: string;
    type: "branch";
    entryId: string;
    assertIdleSession: (queue: string) => void;
  }>,
): Effect.Effect<void, ShiitakeError> {
  return storeEffect(() => {
    selectSessionBranch(owner, {
      sessionId: input.sessionId,
      entryId: input.entryId,
      assertIdleSession: input.assertIdleSession,
    });
    publishOwnerObservation(owner, input.sessionId);
  });
}

/** Record one operator or party line on an idle Session; false on replay. */
export function recordOperatorLine(
  owner: SqliteOwner,
  input: Readonly<{
    sessionId: string;
    requestId: string;
    author: "operator" | "party";
    meta: Json | undefined;
    hostMeta: HostMetaOptions | undefined;
    text: string;
    images?: PromptCommand["images"];
    assertIdleSession: (queue: string) => void;
  }>,
): Effect.Effect<void, ShiitakeError> {
  return storeEffect(() => {
    if (appendOperatorEntry(owner, input))
      publishOwnerObservation(owner, input.sessionId);
  });
}

/** Fork one complete entry lineage into a new cold-readable Session. */
export function forkSession(
  owner: SqliteOwner,
  input: Readonly<{
    sessionId: string;
    type: "fork";
    entryId: string;
    assertIdleSession: (queue: string) => void;
  }>,
): Effect.Effect<Readonly<{ sessionId: string }>, ShiitakeError> {
  return storeEffect(() => {
    const forkedSessionId = forkSessionAt(owner, {
      sessionId: input.sessionId,
      entryId: input.entryId,
      assertIdleSession: input.assertIdleSession,
    });
    publishOwnerObservation(owner, forkedSessionId);
    return Object.freeze({ sessionId: forkedSessionId });
  });
}

/** Load the exact retained lineage ending at one accepted command. */
export function loadAcceptedRun(
  owner: SqliteOwner,
  input: Readonly<{
    sessionId: string;
    commandFactId: string;
    agentLine?: AgentLinePolicy;
  }>,
): Effect.Effect<PreparedSessionRun, ShiitakeError> {
  return storeEffect(() => {
    const prepared = prepareSessionRun(owner, {
      sessionId: decodeClientSessionId(input.sessionId),
      commandFactId: input.commandFactId,
      agentLine: input.agentLine,
    });
    if (prepared.entryDelivery === "new")
      publishOwnerObservation(owner, input.sessionId);
    return prepared;
  });
}

/**
 * Read the last assistant text produced by accepted work. `answersOnly` leaves
 * out a host's own words, such as a refusal, which are no answer.
 */
export function readSettlementContent(
  owner: SqliteOwner,
  input: Readonly<{
    sessionId: string;
    commandFactId: string;
    answersOnly?: boolean;
  }>,
): Effect.Effect<string, ShiitakeError> {
  return storeEffect(() => {
    const admission = readSessionCommandAdmission(
      owner,
      input.sessionId,
      input.commandFactId,
    );
    if (admission === undefined)
      throw workMissing("Accepted Session command is unavailable");
    const entries = readSessionEntriesForWork(
      owner,
      input.sessionId,
      admission.entry.workId,
    );
    for (let index = entries.length - 1; index >= 0; index -= 1) {
      const entry = entries[index]?.entry;
      if (entry?.kind === "message" && entry.value.role === "assistant") {
        if (input.answersOnly === true && textWriter(entry.value) === "host")
          continue;
        const text = lastAnswerText(
          entries
            .slice(0, index + 1)
            .flatMap(({ entry }) =>
              entry.kind === "message" ? [entry.value] : [],
            ),
        ).trim();
        if (text !== "") return text;
      }
    }
    return "";
  });
}

/** Last non-empty text in an extension stretch, including its initiating work. */
export function readSettlementStretchContent(
  owner: SqliteOwner,
  input: Readonly<{ sessionId: string; commandFactId: string }>,
): Effect.Effect<string, ShiitakeError> {
  return Effect.gen(function* () {
    let commandFactId: string | undefined = input.commandFactId;
    while (commandFactId !== undefined) {
      const content = yield* readSettlementContent(owner, {
        sessionId: input.sessionId,
        commandFactId,
        // An earlier turn's refusal is not what this later turn answered.
        answersOnly: commandFactId !== input.commandFactId,
      });
      if (content !== "") return content;
      const currentId: string = commandFactId;
      commandFactId = yield* storeEffect(() => {
        const admission = readSessionCommandAdmission(
          owner,
          input.sessionId,
          currentId,
        );
        if (admission === undefined)
          throw workMissing("Accepted Session command is unavailable");
        if (
          readExtensionAdmissionOrigin(
            owner,
            input.sessionId,
            currentId,
            admission.entry.workId,
          ) === null
        )
          return undefined;
        let row = readSessionEntryById(owner, currentId);
        if (row === undefined)
          throw new PermanentSettlementError(
            "record_unreadable",
            "Accepted Session command entry is unavailable",
            "store",
            "rejected",
          );
        // Walk only this command's ancestry. Strictly decreasing sequences
        // bound the walk and exclude sibling branches or newer queued work.
        while (row.parentId !== null) {
          const parent = readSessionEntryById(owner, row.parentId);
          if (
            parent?.sessionId !== input.sessionId ||
            parent.sequence >= row.sequence
          )
            throw new PermanentSettlementError(
              "record_unreadable",
              "Session stretch ancestry is unavailable",
              "store",
              "rejected",
            );
          if (parent.entry.kind === "command") return parent.id;
          row = parent;
        }
        return undefined;
      });
    }
    return "";
  });
}

/**
 * The host metadata that settles with one accepted command: the
 * cancellation's when a host-attributed cancel ended it, otherwise the
 * command's own. Absent when the host attached none.
 */
export function readSettlementMeta(
  owner: SqliteOwner,
  input: Readonly<{ sessionId: string; commandFactId: string }>,
  outcome:
    "completed" | "cancelled" | "failed" | "interrupted" | "outcome_unknown",
): Effect.Effect<Json | undefined, ShiitakeError> {
  return storeEffect(() => {
    const admission = readSessionCommandAdmission(
      owner,
      input.sessionId,
      input.commandFactId,
    );
    if (admission === undefined)
      throw workMissing("Accepted Session command is unavailable");
    if (outcome !== "cancelled") return admission.entry.meta;
    const cancellation = readSessionEntriesForWork(
      owner,
      input.sessionId,
      admission.entry.workId,
    ).find(({ entry }) => entry.kind === "cancellation");
    return cancellation?.entry.kind === "cancellation"
      ? cancellation.entry.meta
      : undefined;
  });
}

/**
 * The Session's recorded terminal diagnostic for one accepted command, the
 * same text `agents.wait` and clients see; absent when none was recorded.
 */
export function readSettlementDiagnostic(
  owner: SqliteOwner,
  input: Readonly<{ sessionId: string; commandFactId: string }>,
): Effect.Effect<string | undefined, ShiitakeError> {
  return storeEffect(() => {
    const admission = readSessionCommandAdmission(
      owner,
      input.sessionId,
      input.commandFactId,
    );
    if (admission === undefined)
      throw workMissing("Accepted Session command is unavailable");
    return diagnosticsByWorkId(
      readSessionEntriesForWork(owner, input.sessionId, admission.entry.workId),
    ).get(admission.entry.workId);
  });
}

/** Read one bounded public Session snapshot. */
export function readSession<A>(
  owner: SqliteOwner,
  sessionId: string,
  activity: () => ObservedActivity,
  input: ReadOptions | undefined,
  projectExtensions: () => SessionExtensionSlots,
  complete: (snapshot: SessionSnapshot) => A,
  createdBy?: string,
): Effect.Effect<A, ShiitakeError> {
  return storeEffect(() => {
    const id = decodeClientSessionId(sessionId);
    const options = decodeClientReadOptions(input);
    return withSessionRead(
      owner,
      id,
      () =>
        complete(
          readClientSnapshot(
            owner,
            id,
            options,
            activity(),
            projectExtensions,
            createdBy,
          ),
        ),
      options.before === undefined
        ? undefined
        : decodeWoodstockCursor(options.before)?.sequence,
    );
  });
}

/** Read one bounded folder-resume summary through Woodstock's Effect boundary. */
export function readSessionSummary(
  owner: SqliteOwner,
  sessionId: string,
): Effect.Effect<
  import("./session-store.js").StoredSessionSummary | undefined,
  ShiitakeError
> {
  return storeEffect(() =>
    readSessionSummaryOwned(owner, decodeClientSessionId(sessionId)),
  );
}

/**
 * Persist or replay the Session reserved for a creation request ID.
 * `admitNew` may refuse a new Session; a replayed request is never refused.
 */
export function createSession(
  owner: SqliteOwner,
  requestId: string,
  admitNew: () => void,
): Effect.Effect<string, ShiitakeError> {
  return storeEffect(() =>
    createStoredSession(
      owner,
      decodeClientSessionCreationRequestId({ requestId }),
      admitNew,
    ),
  );
}

/** Reserve or replay a Session inside an enclosing owner transaction. */
export function createSessionWithinTransaction(
  owner: SqliteOwner,
  requestId: string,
  admitNew: () => void,
): string {
  return createStoredSessionWithinTransaction(
    owner,
    decodeClientSessionCreationRequestId({ requestId }),
    admitNew,
  );
}

/** Permanently delete one idle Session; false when it does not exist. */
export function deleteSession(
  owner: SqliteOwner,
  input: Readonly<{
    sessionId: string;
    assertIdleSession: (queue: string) => void;
    deleteSessionReceipts?: ShiitakeOptions["deleteSessionReceipts"];
  }>,
): Effect.Effect<boolean, ShiitakeError> {
  return storeEffect(() =>
    deleteStoredSession(owner, {
      sessionId: decodeClientSessionId(input.sessionId),
      assertIdleSession: input.assertIdleSession,
      deleteSessionReceipts: input.deleteSessionReceipts,
      recordInboxDeletion: (sessionId) => {
        recordSessionInboxDeletion(owner, sessionId);
      },
    }),
  );
}

/** Read a page of stored conversation facts; status needs the Session owner. */
export function readSessionFactPage(
  owner: SqliteOwner,
  after?: string,
): Effect.Effect<
  import("./session-store.js").StoredSessionSummaryPage,
  ShiitakeError
> {
  return storeEffect(() =>
    readStoredSessionFactPage(
      owner,
      after === undefined ? undefined : decodeClientSessionId(after),
    ),
  );
}

/** Read one bounded page of Sessions with stored bytes, coldest first. */
export function readColdSessionPage(
  owner: SqliteOwner,
  request: ColdSessionPageRequest,
): Effect.Effect<ColdSessionPage, ShiitakeError> {
  return storeEffect(() => readColdSessionPageOwned(owner, request));
}

/** Read one bounded inbox page in tier, then newest-activity order. */
export function readSessionInbox(
  owner: SqliteOwner,
  after: string | undefined,
): Effect.Effect<
  import("@fungi.computer/session-wire").SessionSummaryPage,
  ShiitakeError
> {
  return storeEffect(() => readSessionInboxPage(owner, after));
}

/** Read a Session's open attention items from the store alone. */
export function readStoredSessionAttention(
  owner: SqliteOwner,
  sessionId: string,
): Effect.Effect<
  readonly import("@fungi.computer/session-wire").SessionAttention[],
  ShiitakeError
> {
  return storeEffect(() => readSessionAttention(owner, sessionId));
}

/** Exact first-delegator parent from the store, without starting a runtime. */
export function readStoredSessionParent(owner: SqliteOwner, sessionId: string) {
  return storeEffect(() => readSessionParent(owner, sessionId) ?? null);
}

/** Read and complete one strict-after page in the same Session transaction. */
export function readSessionReplayPage<A>(
  owner: SqliteOwner,
  sessionId: string,
  after: string | undefined,
  delivery: "replay" | "live",
  activity: ObservedActivity,
  projectExtensions: () => SessionExtensionSlots,
  includeSandboxFailures: boolean,
  complete: (page: ClientReplayPage) => A,
): Effect.Effect<A, ShiitakeError> {
  return storeEffect(() => {
    const id = decodeClientSessionId(sessionId);
    return withSessionRead(owner, id, () =>
      complete(
        readClientReplayPage(
          owner,
          id,
          after,
          delivery,
          activity,
          projectExtensions,
          includeSandboxFailures,
        ),
      ),
    );
  });
}

function sameIdentity(left: MuleIdentity, right: MuleIdentity): boolean {
  return (
    left.kind === right.kind &&
    left.value === right.value &&
    left.parent?.kind === right.parent?.kind &&
    left.parent?.value === right.parent?.value
  );
}

function sameContract(left: RunContract, right: RunContract): boolean {
  return (
    left.core === right.core &&
    left.extensions.length === right.extensions.length &&
    left.extensions.every(([id, fingerprint], index) => {
      const selected = right.extensions[index];
      return selected?.[0] === id && selected[1] === fingerprint;
    })
  );
}

/** Where an earlier record of this same fact can be. */
function recordedMatch(entry: PersistableSessionEntry): WorkEntryMatch {
  switch (entry.kind) {
    case "work_terminal":
      return { kinds: ["work_terminal", "run_terminal"] };
    case "turn_started":
      return { kinds: [entry.kind], startOf: entry.turn.value };
    case "model_prompt":
    case "tool_intent":
    case "tool_outcome":
      return { kinds: [entry.kind], since: entry.turn.value };
    default:
      return { kinds: [entry.kind] };
  }
}

/** A message's row carries the message's own identity. */
const recordedMessage = (message: MuleIdentity): WorkEntryMatch => ({
  kinds: ["message_start", "message"],
  id: message.value,
});

function appendRecordedEntryOwned(
  owner: SqliteOwner,
  accepted: Pick<AcceptedCommand, "sessionId" | "commandId">,
  entry: PersistableSessionEntry,
  findExisting: (row: StoredSessionRow) => boolean,
): "new" | "replay" {
  const existing = readWorkEntriesMatching(
    owner,
    accepted.sessionId,
    accepted.commandId,
    recordedMatch(entry),
  ).find(findExisting);
  if (existing !== undefined) {
    if (
      entry.kind === "work_terminal" &&
      existing.entry.kind === "run_terminal"
    )
      return "replay" as const;
    if (sameStoredSessionEntry(existing.entry, entry)) return "replay" as const;
    throw new PermanentSettlementError(
      "record_conflict",
      "Mule event identity conflicts",
      "store",
      "conflict",
    );
  }

  for (let attempt = 0; attempt < 3; attempt += 1) {
    const factId = sessionIds.fact.generate();
    if (
      readSessionEntryById(owner, factId) !== undefined ||
      readSessionCommandAdmission(owner, accepted.sessionId, factId) !==
        undefined
    )
      continue;
    appendSessionEntry(owner, {
      sessionId: accepted.sessionId,
      id: factId,
      entry,
    });
    return "new" as const;
  }
  throw rejected("Session fact identity allocation failed");
}

function appendRecordedEntry(
  owner: SqliteOwner,
  accepted: Pick<AcceptedCommand, "sessionId" | "commandId">,
  entry: PersistableSessionEntry,
  findExisting: (row: StoredSessionRow) => boolean,
  /** Returns true when it appended durable history of its own. */
  beforeAppend?: () => boolean,
): void {
  const { delivery, appended } = owner.transactionSync(() => {
    const appended = beforeAppend?.() ?? false;
    return {
      delivery: appendRecordedEntryOwned(owner, accepted, entry, findExisting),
      appended,
    };
  });
  if (delivery === "new")
    publishOwnerObservation(
      owner,
      accepted.sessionId,
      entry.kind === "run_terminal" || entry.kind === "work_terminal"
        ? "settlement"
        : "durable",
    );
  else if (appended) publishOwnerObservation(owner, accepted.sessionId);
}

/**
 * The recorder's one door for output: the host's Vault matcher redacts the
 * entry before the synchronous store write, which takes only redacted output.
 */
function recordRedacted<K extends OutputKind>(
  owner: SqliteOwner,
  entry: Extract<StoredSessionEntry, { kind: K }>,
  kind: K,
  write: (
    redacted: RedactedOutput<Extract<StoredSessionEntry, { kind: K }>>,
  ) => void,
): Effect.Effect<void, ShiitakeError> {
  return redactOwned(owner, entry, entryCodec(kind)).pipe(
    Effect.flatMap((redacted) =>
      storeEffect(() => {
        write(redacted);
      }),
    ),
  );
}

/** Persist an operator-only sandbox diagnostic beside its accepted Session work. */
export function recordSandboxFailure(
  owner: SqliteOwner,
  accepted: Pick<AcceptedCommand, "sessionId" | "commandId">,
  event: SandboxFailureEvent,
): Effect.Effect<void, ShiitakeError> {
  const failure: Extract<StoredSessionEntry, { kind: "sandbox_failure" }> = {
    kind: "sandbox_failure",
    workId: accepted.commandId,
    event,
  };
  return recordRedacted(owner, failure, "sandbox_failure", (redacted) => {
    appendRecordedEntry(
      owner,
      accepted,
      redacted,
      ({ entry }) =>
        entry.kind === "sandbox_failure" && entry.event.ref === event.ref,
    );
  });
}

/** Extension that admitted one accepted command; null for other producers. */
export type ExtensionAdmissionOrigin = Readonly<{
  extensionId: string;
  correlation: string | null;
}> | null;

/** Exact durable facts core joins into one settled run for extensions. */
export type SettledRunFacts = Readonly<{
  toolCalls: number;
  refusedForCredit: boolean;
  asksPerson: boolean;
  /** Latest run or work terminal recorded for the work, if any. */
  terminal: "completed" | "failed" | "cancelled" | "interrupted" | "missing";
  origin: ExtensionAdmissionOrigin;
}>;

/** Read the admitting extension of one accepted command. */
export function readExtensionAdmissionOrigin(
  owner: SqliteOwner,
  sessionId: string,
  commandFactId: string,
  workId: string,
): ExtensionAdmissionOrigin {
  const admission = readSessionCommandAdmission(
    owner,
    sessionId,
    commandFactId,
  );
  if (admission?.entry.workId !== workId)
    throw workMissing("Accepted Session work is unavailable");
  return admission.origin.kind === "extension"
    ? Object.freeze({
        extensionId: admission.origin.extensionId,
        correlation: admission.origin.correlation,
      })
    : null;
}

/** Words that are not the writer's own: links, code and quotations. */
const notOwnWords =
  /https?:\/\/\S+|```[\s\S]*?```|`[^`\n]*`|"[^"\n]*"|“[^”\n]*”|‘[^’\n]*’/gu;

/** Whether a reply asks its reader something in the writer's own words. */
export function asksReader(text: string): boolean {
  return /[?？؟]/u.test(text.replace(notOwnWords, ""));
}

/** Read the terminal and admission origin of one settled accepted command. */
export function readSettledRunFacts(
  owner: SqliteOwner,
  sessionId: string,
  commandFactId: string,
  workId: string,
): SettledRunFacts {
  const origin = readExtensionAdmissionOrigin(
    owner,
    sessionId,
    commandFactId,
    workId,
  );
  const entries = readSessionEntriesForWork(owner, sessionId, workId).map(
    ({ entry }) => entry,
  );
  const toolCalls = new Set(
    entries.flatMap((entry) =>
      entry.kind === "tool_intent" ? [entry.call.id] : [],
    ),
  ).size;
  const terminal = entries
    .filter(
      (entry) =>
        entry.kind === "run_terminal" || entry.kind === "work_terminal",
    )
    .at(-1);
  const reply = entries
    .flatMap((entry) =>
      entry.kind === "message" && entry.value.role === "assistant"
        ? [entry.value]
        : [],
    )
    .at(-1);
  return Object.freeze({
    refusedForCredit: reply?.modelFailure?.cause.code === "insufficient_credit",
    asksPerson: asksReader(
      (reply?.content ?? [])
        .filter((part) => part.type === "text")
        .map((part) => part.text)
        .join(""),
    ),
    terminal:
      terminal?.kind === "run_terminal" || terminal?.kind === "work_terminal"
        ? terminal.outcome
        : "missing",
    origin,
    toolCalls,
  });
}

/** End the background calls of a run that expected to go on and did not. */
export function recordCallsLeftBehind(
  owner: SqliteOwner,
  input: Readonly<{ sessionId: string; workId: string }>,
): Effect.Effect<void, ShiitakeError> {
  return storeEffect(() => {
    const ended = owner.transactionSync(() =>
      endUnfinishedCalls(owner, input.sessionId, input.workId),
    );
    if (ended > 0) publishOwnerObservation(owner, input.sessionId);
  });
}

/**
 * A person stopped a reply they were already reading. Keep the text it had
 * flushed as that turn's aborted message; the model never sees one again. The
 * stream ended without its usage, so the message states none.
 */
function keepStoppedReply(
  owner: SqliteOwner,
  sessionId: string,
  workId: string,
): boolean {
  const placeholder = [...readSessionEntriesForWork(owner, sessionId, workId)]
    .reverse()
    .find(
      ({ state, entry }) =>
        state === "streaming" &&
        entry.kind === "message_start" &&
        entry.role === "assistant" &&
        (entry.partial?.text ?? "").trim() !== "",
    );
  if (placeholder?.entry.kind !== "message_start") return false;
  const { partial, run, turn, message } = placeholder.entry;
  if (partial?.model === undefined) return false;
  completeSessionLeaf(owner, {
    sessionId,
    id: placeholder.id,
    // The placeholder's text passed the redactor when it was flushed.
    entry: retainedOutput({
      kind: "message",
      workId,
      run,
      turn,
      message,
      value: {
        role: "assistant",
        content: [
          {
            type: "text",
            // Only the newest text of a very long reply is flushed.
            text: partial.offset > 0 ? `…${partial.text}` : partial.text,
          },
        ],
        api: partial.model.api,
        provider: partial.model.provider,
        model: partial.model.id,
        usage: {
          input: 0,
          output: 0,
          cacheRead: 0,
          cacheWrite: 0,
          totalTokens: 0,
          cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
        },
        stopReason: "aborted",
        timestamp: placeholder.timestamp,
      },
    }),
  });
  return true;
}

/** Record settlement only when Mule has no matching recorded terminal. */
export function recordWorkSettlement(
  owner: SqliteOwner,
  input: Readonly<{
    sessionId: string;
    commandFactId: string;
    workId: string;
    /** `completed` settles work that runs no Mule turn, such as compaction. */
    outcome: "completed" | "interrupted" | "cancelled" | "failed";
    diagnostic?: string | undefined;
  }>,
): Effect.Effect<void, ShiitakeError> {
  return storeEffect(() => {
    const admission = readSessionCommandAdmission(
      owner,
      input.sessionId,
      input.commandFactId,
    );
    if (admission?.entry.workId !== input.workId)
      throw workMissing("Settled Session work is unavailable");
    // Stopped too often before it settled, yet it ended: that ending stands.
    const ending =
      input.outcome === "interrupted"
        ? readRecordedEnding(owner, input.sessionId, input.workId)
        : undefined;
    const outcome = ending?.kind ?? input.outcome;
    const diagnostic = ending === undefined ? input.diagnostic : ending.reason;
    const entry: Extract<StoredSessionEntry, { kind: "work_terminal" }> = {
      workId: input.workId,
      kind: "work_terminal",
      outcome,
    };
    appendRecordedEntry(
      owner,
      { sessionId: input.sessionId, commandId: input.workId },
      diagnostic === undefined ? entry : { ...entry, diagnostic },
      ({ entry: current }) =>
        current.kind === "work_terminal" ||
        (current.kind === "run_terminal" && current.outcome === outcome),
      () => {
        const kept =
          outcome === "cancelled" &&
          keepStoppedReply(owner, input.sessionId, input.workId);
        owner.sql.exec(
          "DELETE FROM session_entries WHERE session_id = ? AND work_id = ? AND state = 'streaming' AND type = 'message_start'",
          input.sessionId,
          input.workId,
        );
        // Both: a stopped reply does not end the calls in the background.
        const ended =
          outcome !== "completed" &&
          endUnfinishedCalls(owner, input.sessionId, input.workId) > 0;
        return kept || ended;
      },
    );
  });
}

function recordLifecycle(
  owner: SqliteOwner,
  accepted: AcceptedCommand,
  contract: RunContract,
  event: Extract<MuleEvent, { type: "run_start" | "turn_start" | "run_end" }>,
  diagnostic?: string,
): Effect.Effect<void, ShiitakeError> {
  return storeEffect(() => {
    let entry: StoredSessionEntry =
      event.type === "run_start"
        ? {
            kind: "run_started",
            workId: accepted.commandId,
            run: event.run,
            contract,
          }
        : event.type === "turn_start"
          ? {
              kind: "turn_started",
              workId: accepted.commandId,
              run: event.run,
              turn: event.turn,
            }
          : {
              kind: "run_terminal",
              workId: accepted.commandId,
              run: event.run,
              terminal: event.terminal,
              outcome: event.outcome,
            };
    if (entry.kind === "run_terminal" && diagnostic !== undefined)
      entry = { ...entry, diagnostic };
    appendRecordedEntry(
      owner,
      accepted,
      entry,
      ({ entry: current }) => {
        if (current.kind !== entry.kind) return false;
        if (current.kind === "run_started" && entry.kind === "run_started")
          return (
            sameIdentity(current.run, entry.run) &&
            sameContract(current.contract, contract)
          );
        if (current.kind === "turn_started" && entry.kind === "turn_started")
          return sameIdentity(current.turn, entry.turn);
        if (current.kind === "run_terminal" && entry.kind === "run_terminal")
          return sameIdentity(current.terminal, entry.terminal);
        return false;
      },
      // A run that ended mid-tool answers its calls before its terminal.
      event.type === "run_end" && event.outcome !== "completed"
        ? () =>
            endUnfinishedCalls(
              owner,
              accepted.sessionId,
              accepted.commandId,
              event.continues,
            ) > 0
        : undefined,
    );
  });
}

function recordMessageStart(
  owner: SqliteOwner,
  accepted: AcceptedCommand,
  event: Extract<MuleEvent, { type: "message_start" }>,
): Effect.Effect<void, ShiitakeError> {
  const start: Extract<StoredSessionEntry, { kind: "message_start" }> = {
    kind: "message_start",
    workId: accepted.commandId,
    run: event.run,
    turn: event.turn,
    message: event.message,
    role: event.value.role,
  };
  return recordRedacted(owner, start, "message_start", (entry) => {
    const delivery = owner.transactionSync(() => {
      const existing = readWorkEntriesMatching(
        owner,
        accepted.sessionId,
        accepted.commandId,
        recordedMessage(event.message),
      ).find(
        ({ entry: current }) =>
          (current.kind === "message_start" || current.kind === "message") &&
          sameIdentity(current.message, event.message),
      );
      if (existing !== undefined) {
        if (existing.entry.kind === "message") {
          if (
            existing.entry.workId !== entry.workId ||
            !sameIdentity(existing.entry.run, entry.run) ||
            !sameIdentity(existing.entry.turn, entry.turn) ||
            existing.entry.value.role !== entry.role
          )
            throw conflict("Mule message-start identity conflicts");
          return "replay" as const;
        }
        // A flushed partial is progress on the same message, not a new identity.
        if (
          existing.entry.kind !== "message_start" ||
          !sameStoredSessionEntry(withoutPartial(existing.entry), entry)
        )
          throw conflict("Mule message-start identity conflicts");
        return "replay" as const;
      }
      appendSessionEntry(owner, {
        sessionId: accepted.sessionId,
        id: event.message.value,
        entry,
        state: "streaming",
      });
      return "new" as const;
    });
    if (delivery === "new") publishOwnerObservation(owner, accepted.sessionId);
  });
}

/** Persist exactly the system prompt before a provider attempt is sent. */
function recordModelPrompt(
  owner: SqliteOwner,
  accepted: AcceptedCommand,
  contract: RunContract,
  event: Extract<MuleEvent, { type: "model_prompt" }>,
): Effect.Effect<void, ShiitakeError> {
  const prompt: Extract<StoredSessionEntry, { kind: "model_prompt" }> = {
    kind: "model_prompt",
    workId: accepted.commandId,
    run: event.run,
    turn: event.turn,
    attempt: event.attempt,
    contract,
    systemPrompt: event.systemPrompt,
  };
  return recordRedacted(owner, prompt, "model_prompt", (entry) => {
    appendRecordedEntry(
      owner,
      accepted,
      entry,
      ({ entry: current }) =>
        current.kind === "model_prompt" &&
        sameIdentity(current.turn, event.turn) &&
        current.attempt === event.attempt &&
        sameContract(current.contract, contract),
    );
  });
}

function recordMessageEnd(
  owner: SqliteOwner,
  accepted: AcceptedCommand,
  event: Extract<MuleEvent, { type: "message_end" }>,
  model: RetriedModel,
): Effect.Effect<void, ShiitakeError> {
  const message: Extract<StoredSessionEntry, { kind: "message" }> = {
    kind: "message",
    workId: accepted.commandId,
    run: event.run,
    turn: event.turn,
    message: event.message,
    value: event.value,
    ...(event.continues === true && { continues: true }),
  };
  return recordRedacted(
    owner,
    event.data === undefined ? message : { ...message, data: event.data },
    "message",
    (completed) => {
      const delivery = owner.transactionSync(() => {
        const existing = readWorkEntriesMatching(
          owner,
          accepted.sessionId,
          accepted.commandId,
          recordedMessage(event.message),
        ).find(
          ({ entry: current }) =>
            (current.kind === "message_start" || current.kind === "message") &&
            sameIdentity(current.message, event.message),
        );
        if (existing?.entry.kind === "message") {
          if (!sameStoredSessionEntry(existing.entry, completed))
            throw conflict("Mule completed-message identity conflicts");
        } else {
          completeSessionLeaf(owner, {
            sessionId: accepted.sessionId,
            id: event.message.value,
            entry: completed,
          });
        }
        const retryDelivery =
          event.retry === undefined || event.value.role !== "assistant"
            ? "replay"
            : recordLiveRetryEventOwned(
                owner,
                accepted,
                toLiveRetryEvent(event.retry, model),
                event.turn,
              );
        return existing?.entry.kind === "message" && retryDelivery === "replay"
          ? ("replay" as const)
          : ("new" as const);
      });
      if (delivery === "new")
        publishOwnerObservation(owner, accepted.sessionId);
    },
  );
}

function recordToolIntent(
  owner: SqliteOwner,
  accepted: AcceptedCommand,
  contract: RunContract,
  event: Extract<MuleEvent, { type: "tool_execution_start" }>,
): Effect.Effect<void, ShiitakeError> {
  const intent: Extract<StoredSessionEntry, { kind: "tool_intent" }> = {
    kind: "tool_intent",
    replay: event.replay,
    contract,
    workId: accepted.commandId,
    run: event.run,
    turn: event.turn,
    toolCall: event.toolCall,
    call: event.call,
  };
  return recordRedacted(owner, intent, "tool_intent", (entry) => {
    appendRecordedEntry(
      owner,
      accepted,
      entry,
      ({ entry: current }) =>
        current.kind === "tool_intent" &&
        sameIdentity(current.toolCall, event.toolCall) &&
        sameContract(current.contract, contract),
    );
  });
}

function recordToolOutcome(
  owner: SqliteOwner,
  accepted: AcceptedCommand,
  event: Extract<MuleEvent, { type: "tool_execution_end" }>,
): Effect.Effect<void, ShiitakeError> {
  const { data, ...result } = event.result;
  const outcome: Extract<StoredSessionEntry, { kind: "tool_outcome" }> = {
    kind: "tool_outcome",
    workId: accepted.commandId,
    run: event.run,
    turn: event.turn,
    toolCall: event.toolCall,
    call: event.call,
    result,
    ...(event.continues === true && { continues: true }),
  };
  return recordRedacted(
    owner,
    data === undefined ? outcome : { ...outcome, data },
    "tool_outcome",
    (entry) => {
      appendRecordedEntry(
        owner,
        accepted,
        entry,
        ({ entry: current }) =>
          current.kind === "tool_outcome" &&
          sameIdentity(current.toolCall, event.toolCall),
      );
    },
  );
}

/** Record what a background call came to, beside the answer it was given first. */
function recordLateResult(
  owner: SqliteOwner,
  accepted: AcceptedCommand,
  event: Extract<MuleEvent, { type: "tool_late_result" }>,
): Effect.Effect<void, ShiitakeError> {
  const { data, ...result } = event.result;
  const late: Extract<StoredSessionEntry, { kind: "tool_late_result" }> = {
    kind: "tool_late_result",
    workId: accepted.commandId,
    run: event.run,
    turn: event.turn,
    toolCall: event.toolCall,
    call: event.call,
    result,
    timestamp: event.timestamp,
  };
  return recordRedacted(
    owner,
    data === undefined ? late : { ...late, data },
    "tool_late_result",
    (entry) => {
      appendRecordedEntry(
        owner,
        accepted,
        entry,
        ({ entry: current }) =>
          current.kind === "tool_late_result" &&
          sameIdentity(current.toolCall, event.toolCall),
      );
    },
  );
}

/** The model a run asks again, and what its next try waits for. */
export type RetriedModel = Readonly<{
  provider: string;
  id: string;
  /** Set while the next try waits until this run's own calls give credit back. */
  creditWait?: () => Readonly<{ longestMs?: number | undefined }> | undefined;
}>;

/**
 * Map Mule's retry transitions onto Woodstock's retained `live_retry` facts.
 * A started attempt ends the backoff countdown before streaming resumes.
 */
export function toLiveRetryEvent(
  event: MuleRetryObservation,
  model: RetriedModel,
): LiveRetryEvent {
  if (event.type === "retry_attempt_started")
    return {
      type: "auto_retry_attempt",
      run: event.run,
      attempt: event.attempt,
    };
  // Mule's retry text is Pi's private error body. Woodstock's retry journal
  // feeds status and recovery, not the owner's failed-turn conversation.
  const safeReason = retryFailureReason(event.cause, {
    runId: event.run.value,
    provider: model.provider,
    model: model.id,
  });
  const creditWait = model.creditWait?.();
  return event.type === "retry_scheduled"
    ? {
        type: "auto_retry_start",
        run: event.run,
        attempt: event.attempt,
        maxAttempts: event.maxAttempts,
        delayMs: event.delayMs,
        dueAt: event.dueAt,
        errorMessage: creditWait === undefined ? safeReason : heldCreditReason,
        ...(creditWait?.longestMs !== undefined && {
          longestWaitMs: creditWait.longestMs,
        }),
      }
    : event.finalError === undefined
      ? {
          type: "auto_retry_end",
          run: event.run,
          attempt: event.attempt,
          success: event.success,
        }
      : {
          type: "auto_retry_end",
          run: event.run,
          attempt: event.attempt,
          success: event.success,
          finalError: safeReason,
        };
}

function recordLiveRetryEventOwned(
  owner: SqliteOwner,
  accepted: AcceptedCommand,
  event: LiveRetryEvent,
  turn: MuleIdentity,
): "new" | "replay" {
  // Pi numbers retries per assistant turn, not per run. The retained turn
  // boundary scopes replay identity without changing older event payloads.
  const boundary = readWorkEntriesMatching(
    owner,
    accepted.sessionId,
    accepted.commandId,
    { kinds: ["turn_started"], startOf: turn.value },
  ).find(
    ({ entry }) =>
      entry.kind === "turn_started" && sameIdentity(entry.turn, turn),
  );
  if (boundary === undefined) throw conflict("Retry has no recorded turn");
  const entry: Extract<StoredSessionEntry, { kind: "live_retry" }> = {
    kind: "live_retry",
    workId: accepted.commandId,
    event,
  };
  return appendRecordedEntryOwned(
    owner,
    accepted,
    entry,
    ({ entry: current, sequence }) =>
      sequence > boundary.sequence &&
      current.kind === "live_retry" &&
      current.event.type === event.type &&
      current.event.attempt === event.attempt &&
      sameIdentity(current.event.run, event.run),
  );
}

/** Record one standalone live Pi retry observation on the Session lineage. */
export function recordLiveRetryEvent(
  owner: SqliteOwner,
  accepted: AcceptedCommand,
  event: LiveRetryEvent,
  turn: MuleIdentity,
): Effect.Effect<void, MuleError> {
  return storeEffect(() => {
    const delivery = owner.transactionSync(() =>
      recordLiveRetryEventOwned(owner, accepted, event, turn),
    );
    if (delivery === "new") publishOwnerObservation(owner, accepted.sessionId);
  }).pipe(Effect.mapError(listenerFailure));
}

const listenerFailure = (cause: ShiitakeError): MuleError => ({
  _tag: "MuleError",
  phase: "listener",
  message: "Woodstock could not record the Mule event",
  cause,
});

export type MuleRecorder = (
  event: MuleEvent,
  diagnostic?: string,
) => Effect.Effect<void, MuleError>;

/**
 * Open the one scoped listener that projects Mule's exact event stream into
 * retained Session facts and bounded process-local progress.
 */
export function openMuleRecorder(
  owner: SqliteOwner,
  accepted: AcceptedCommand,
  contract: RunContract,
  model: RetriedModel,
  recoveredPartial?: RecoveredPartial,
): Effect.Effect<MuleRecorder, never, Scope.Scope> {
  return Effect.gen(function* () {
    const progress = yield* openProgress(
      owner,
      accepted,
      (event) => recordMessageEnd(owner, accepted, event, model),
      recoveredPartial,
    );
    const toolProgress = yield* openToolProgress(owner, accepted);
    const record = (
      event: MuleEvent,
      diagnostic?: string,
    ): Effect.Effect<void, ShiitakeError> => {
      switch (event.type) {
        case "model_request":
        case "model_first_event":
          return Effect.void;
        case "model_prompt":
          return recordModelPrompt(owner, accepted, contract, event);
        case "run_start":
        case "turn_start":
        case "run_end":
          return recordLifecycle(owner, accepted, contract, event, diagnostic);
        case "message_start":
          if (event.value.role === "user") return Effect.void;
          return recordMessageStart(owner, accepted, event).pipe(
            Effect.andThen(
              event.value.role === "assistant"
                ? progress.started(event)
                : Effect.void,
            ),
          );
        case "message_update":
          return progress.update(event);
        case "message_end":
          if (event.value.role === "user") return Effect.void;
          return event.value.role === "assistant"
            ? progress.terminal(event)
            : recordMessageEnd(owner, accepted, event, model);
        case "tool_execution_start":
          return recordToolIntent(owner, accepted, contract, event).pipe(
            Effect.andThen(toolProgress.started(event)),
          );
        case "tool_execution_end":
          return recordToolOutcome(owner, accepted, event).pipe(
            // The output of a call that goes on stays live.
            Effect.andThen(
              event.continues === true
                ? Effect.void
                : toolProgress.terminal(event),
            ),
          );
        case "tool_late_result":
          return recordLateResult(owner, accepted, event).pipe(
            Effect.andThen(toolProgress.terminal(event)),
          );
        case "tool_execution_update":
          return toolProgress.update(event);
        case "turn_end":
          return Effect.void;
      }
    };
    return (event, diagnostic) =>
      record(event, diagnostic).pipe(Effect.mapError(listenerFailure));
  });
}

export { declareSessionDocument } from "./session-documents.js";

/** Read exact settled work facts through Woodstock's native command/work indexes. */
export function readCommandSettlement(
  owner: SqliteOwner,
  sessionId: string,
  commandId: string,
): Effect.Effect<CommandSettlement | undefined, ShiitakeError> {
  return storeEffect(() =>
    projectCommandSettlement(
      owner,
      decodeClientSessionId(sessionId),
      decodeClientSessionId(commandId),
    ),
  );
}

export {
  turnLeases,
  TurnLeaseLost,
  TurnSlotReclaimed,
  cloudflareTurnLeaseMs,
  cloudflareTurnHeartbeatMs,
  type TurnSlot,
  type TurnLease,
} from "./turn-lease.js";

export {
  continuedWorkMetadata,
  readWorkCause,
  readWorkMetadata,
  recordWorkResumption,
  resolveWorkMetadata,
} from "./work-metadata.js";
