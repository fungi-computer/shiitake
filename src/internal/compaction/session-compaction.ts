import type { TurnObserver } from "../turn-observation.js";
import {
  answerOutputTokens,
  isContextOverflow,
  leftPicturesOut,
  makeMuleBackgroundCalls,
  supplierCause,
  type SupplierCauseKind,
  type MuleBackgroundCalls,
  type Message,
  type Model,
  type Api,
  type MuleRunInput,
  type MuleRunOutcome,
  type MuleStreamFunction,
} from "@fungi.computer/mule/effect";
import { isRecoverableLength } from "@earendil-works/pi-ai/utils/overflow";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";

import type { CompactionHandoffV0 } from "../../extensions.js";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import {
  borrowedView,
  compact,
  goesOnUnshortenedMessage,
  maxSummaryRequests,
  prepareCompaction,
  shorteningStoppedMessage,
  type CompactionCleanup,
  type CompactionPreparation,
  type CompactionResult,
  type RedactPrompt,
  type CompactionSourceEntry,
  type SummaryJournal,
  type SummaryPart,
  type SummaryProgress,
} from "./compaction.js";
import {
  claimSlot,
  releaseSlot,
  slotTaken,
  takeSummary,
  type CompactionSlot,
} from "./compaction-slot.js";
import type { ShorteningState } from "../run-failure-reason.js";
import {
  estimateContextTokens,
  estimateMessageTokens,
} from "@earendil-works/pi-ai/utils/estimate";
import {
  compactionSummaryMessage,
  DEFAULT_COMPACTION_SETTINGS,
  shouldCompact,
  shouldCompactInBackground,
  type CompactionSettings,
} from "./utils.js";
import {
  appendCompactionNotice,
  appendCompactionTransition,
  beginCompactionActivity,
  buildSessionContext,
  lateResultContextMessage,
  CompactionReceiptSchema,
  compactionHeadState,
  endCompactionActivity,
  withdrawnWorkIds,
  contextMessageIds,
  commandContextMessage,
  operatorContextMessage,
  type AgentLinePolicy,
  placeCompactionTransition,
  appendCompactionCheckpointOwned,
  appendCompactionSelectionOwned,
  unsettledCompactionCheckpoint,
  promptCommand,
  readSessionContextPath,
  recordCallsLeftBehind,
  type AppendCompactionInput,
  type CompactionNoticeInput,
  type CompactionTrigger,
  type StoredSessionRow,
} from "../woodstock/index.js";
import type { SqliteOwner } from "../contracts.js";
import type { ModelAcquisitionEffect } from "../effect-contracts.js";
import type { ModelPreference } from "@fungi.computer/session-wire/model-preference";
import {
  redactOwnedText,
  retainedOutput,
  type RedactedText,
} from "../redaction.js";

function runtimeFailure(message: string): ShiitakeError {
  return new ShiitakeError("runtime", "rejected", message);
}

const commitFailures = {
  handoff:
    "The compaction handoff failed; the conversation context is unchanged",
  handoffResult:
    "The compaction handoff failed: it returned an invalid result; the conversation context is unchanged",
  conflict:
    "The Session changed during compaction; the conversation context is unchanged",
} as const;

/**
 * A commit that stopped before its CAS append took effect. The phase is
 * owner-closed, so its diagnostic is safe to record and show.
 */
export class CompactionCommitError extends ShiitakeError {
  constructor(
    readonly phase: keyof typeof commitFailures,
    readonly usage?: CompactionResult["usage"],
  ) {
    super(
      phase === "conflict" ? "store" : "runtime",
      phase === "conflict" ? "conflict" : "rejected",
      commitFailures[phase],
    );
  }

  get diagnostic(): string {
    return commitFailures[this.phase];
  }
}

function sourceEntries(
  path: readonly StoredSessionRow[],
  activeWorkId: string,
  agentLine: AgentLinePolicy,
): CompactionSourceEntry[] {
  const visible = contextMessageIds(path, activeWorkId);
  const withdrawn = withdrawnWorkIds(path);
  const entries: CompactionSourceEntry[] = [];
  for (const row of path) {
    const prompt = promptCommand(row.entry);
    if (prompt !== undefined && !withdrawn.has(prompt.workId)) {
      entries.push({
        id: row.id,
        kind: "message",
        message: commandContextMessage(prompt),
      });
      continue;
    }
    if (row.entry.kind === "operator") {
      entries.push({
        id: row.id,
        kind: "message",
        message: operatorContextMessage(row.entry, agentLine),
      });
      continue;
    }
    if (row.entry.kind === "message") {
      if (visible.has(row.id))
        entries.push({ id: row.id, kind: "message", message: row.entry.value });
      continue;
    }
    if (row.entry.kind === "tool_late_result") {
      if (visible.has(row.id))
        entries.push({
          id: row.id,
          kind: "message",
          message: lateResultContextMessage(row.entry),
        });
      continue;
    }
    if (row.entry.kind === "compaction") {
      const compaction = {
        id: row.id,
        kind: "compaction",
        head: row.entry.head,
        model: row.entry.model[0],
        usage: row.entry.data.usage,
      } as const;
      entries.push(
        row.entry.data.details === undefined
          ? compaction
          : { ...compaction, details: row.entry.data.details },
      );
    }
  }
  return entries;
}

/** The current context rows: the latest kept window, never the whole lineage. */
function readPath(
  store: SqliteOwner,
  sessionId: string,
  workId: string,
): Effect.Effect<readonly StoredSessionRow[], ShiitakeError> {
  return Effect.try({
    try: () => readSessionContextPath(store, { sessionId, workId }),
    catch: () => runtimeFailure("Woodstock selected lineage is unavailable"),
  });
}

/**
 * Replace the context before a running work's next assistant request, or
 * keep it (`undefined`). Run scope hands this to Mule's between-turn point.
 */
export type BetweenTurns = (
  context: readonly Message[],
  newMessageCount: number,
) => Effect.Effect<readonly Message[] | undefined, ShiitakeError>;

/**
 * This run's own background summary, for a call refused because other calls
 * hold the credit: once the summary has ended, that call may go again.
 */
export type OwnSummary = Readonly<{
  /** True while a summary could hold this run's credit and `ended` has not waited for it. */
  mayHaveHeldCredit: () => boolean;
  ended: Effect.Effect<void>;
}>;

export type SessionCompactionInput = Readonly<{
  store: SqliteOwner;
  sessionId: string;
  workId: string;
  model: Model<Api>;
  reasoning?: ModelPreference["reasoning"];
  stream?: MuleStreamFunction | undefined;
  retryable?: ModelAcquisitionEffect["retryable"] | undefined;
  notSent?: ModelAcquisitionEffect["notSent"];
  cleanup?: CompactionCleanup | undefined;
  observeTurn?: TurnObserver | undefined;
  handoff?: CompactionHandoffV0 | undefined;
  /** This model's resolved budgets and the global automatic switch. */
  settings: CompactionSettings;
  /** Which operator lines are the Agent's own words. */
  agentLine?: AgentLinePolicy;
  path: readonly StoredSessionRow[];
  messages: readonly Message[];
  /** Finish the durable assistant/tool boundary before compacting it. */
  resuming?: boolean;
  run: (
    messages: readonly Message[],
    betweenTurns: BetweenTurns,
    ownSummary: OwnSummary,
    /** Background calls go on while this run is shortened and run again. */
    calls: Required<Pick<MuleRunInput, "background" | "runsAgain">>,
  ) => Effect.Effect<MuleRunOutcome, ShiitakeError>;
}>;

type CompactionContext = Readonly<{
  path: readonly StoredSessionRow[];
  messages: readonly Message[];
}>;

/** What one commit needs: the Session, its model, budgets and handoff. */
type CommitInput = Pick<
  SessionCompactionInput,
  | "store"
  | "sessionId"
  | "workId"
  | "model"
  | "reasoning"
  | "stream"
  | "retryable"
  | "notSent"
  | "handoff"
  | "settings"
  | "cleanup"
  | "observeTurn"
  | "agentLine"
>;

type CommitRequest = Readonly<{
  trigger: CompactionTrigger;
  resumesRun: boolean;
  instructions?: string | undefined;
}>;

/** The context the model reads once a compaction row becomes the boundary. */
function tokensAfterCompaction(
  path: readonly StoredSessionRow[],
  expected: StoredSessionRow,
  entry: Extract<StoredSessionRow["entry"], { kind: "compaction" }>,
  workId: string,
  agentLine: AgentLinePolicy,
): number {
  const boundary: StoredSessionRow = {
    ...expected,
    id: `${expected.id}:compaction`,
    parentId: expected.id,
    sequence: expected.sequence + 1,
    timestamp: Date.now(),
    entry,
  };
  return messageTokens([...path, boundary], workId, agentLine);
}

/** The chat's own size, without instructions and tools. */
function messageTokens(
  path: readonly StoredSessionRow[],
  workId: string,
  agentLine: AgentLinePolicy,
): number {
  return buildSessionContext(path, workId, agentLine).reduce(
    (sum, message) => sum + estimateMessageTokens(message),
    0,
  );
}

/**
 * What a shortening must take off to count as one that worked: the room Pi
 * keeps free, or a small share of a window too small for that. With less, each
 * answer could pay for one more without end.
 */
const leastShortened = (contextWindow: number) =>
  contextWindow >= 128_000
    ? DEFAULT_COMPACTION_SETTINGS.reserveTokens
    : contextWindow / 40;

/** The selection or completed summary a crash could leave pinned. */
type CompactionCheckpoint = NonNullable<
  ReturnType<typeof unsettledCompactionCheckpoint>
>;

type SelectionEntry = Extract<
  StoredSessionRow["entry"],
  { kind: "compaction_selection" }
>;

/** A stored history part still names the start of this history. */
function standingHistory(
  progress: SummaryProgress | undefined,
  preparation: CompactionPreparation,
): SummaryPart | undefined {
  const history = progress?.history;
  return history?.through !== undefined &&
    preparation.historyIds[history.done - 1] === history.through
    ? history
    : undefined;
}

/**
 * The history parts an earlier shortening finished before it failed. They hold
 * until the next compaction moves the boundary, so they are not paid for again.
 */
function earlierHistory(
  path: readonly StoredSessionRow[],
  preparation: CompactionPreparation,
  instructions: string | undefined,
): SummaryPart | undefined {
  for (let index = path.length - 1; index >= 0; index -= 1) {
    const entry = path[index]?.entry;
    if (entry?.kind === "compaction") return undefined;
    if (
      entry?.kind !== "compaction_selection" ||
      entry.instructions !== instructions
    )
      continue;
    const history = standingHistory(entry.progress, preparation);
    if (history !== undefined) return history;
  }
  return undefined;
}

/** What this message has paid for summaries since the last that worked. */
function summaryRequests(
  path: readonly StoredSessionRow[],
  workId: string,
): number {
  for (let index = path.length - 1; index >= 0; index -= 1) {
    const entry = path[index]?.entry;
    // One that made the chat hardly shorter counts like one that failed.
    if (entry?.kind === "compaction" && entry.data.shortened === true) return 0;
    if (entry?.kind === "compaction_selection" && entry.workId === workId)
      return entry.progress?.requests ?? 1;
  }
  return 0;
}

/** This message has used up its tries: only a new message may shorten again. */
function shorteningStopped(
  path: readonly StoredSessionRow[],
  workId: string,
): boolean {
  return summaryRequests(path, workId) >= maxSummaryRequests;
}

/**
 * Pi's rule for its one recovery (agent-session.ts:1293): any answer that is
 * neither an error nor cut short makes the next refusal a new one.
 */
function answers(message: Message): boolean {
  return (
    message.role === "assistant" &&
    message.stopReason !== "error" &&
    message.stopReason !== "length"
  );
}

/** This message's last shortening, while no answer has come after it. */
function unansweredShortening(
  path: readonly StoredSessionRow[],
  workId: string,
) {
  for (let index = path.length - 1; index >= 0; index -= 1) {
    const entry = path[index]?.entry;
    if (entry?.kind === "message" && answers(entry.value)) return undefined;
    if (entry?.kind === "compaction" && entry.workId === workId) return entry;
  }
  return undefined;
}

/** What shortening has come to when the model refuses this message's chat. */
export function shorteningState(
  path: readonly StoredSessionRow[],
  workId: string,
): ShorteningState {
  if (shorteningStopped(path, workId)) return "stopped";
  return unansweredShortening(path, workId) === undefined
    ? "open"
    : "not_enough";
}

/** Keeps a selection's progress beside it, redacted like every stored summary. */
function selectionJournal(
  input: CommitInput,
  selection: SelectionEntry,
  start: SummaryJournal["start"],
): SummaryJournal {
  const redactPart = async (part: SummaryPart) => ({
    ...part,
    summary: (
      await Effect.runPromise(redactOwnedText(input.store, part.summary))
    ).text,
  });
  return {
    start,
    notSent: (response) => input.notSent?.(response),
    // The door gives back what a clean supplier refusal held.
    free: (response) =>
      input.notSent?.(response) !== undefined ||
      input.retryable?.(response) === true ||
      isContextOverflow(response),
    save: async ({ requests, history, prefix }) => {
      const progress = {
        requests,
        ...(history && { history: await redactPart(history) }),
        ...(prefix && { prefix: await redactPart(prefix) }),
      };
      appendCompactionSelectionOwned(input.store, {
        sessionId: input.sessionId,
        entry: { ...selection, progress },
      });
    },
  };
}

/** Pin only references and policy; source messages remain in their existing rows. */
function pinSelection(
  input: CommitInput,
  path: readonly StoredSessionRow[],
  preparation: CompactionPreparation,
  request: CommitRequest,
  contextRevision: string,
): Effect.Effect<
  Readonly<{ row: StoredSessionRow; journal: SummaryJournal }>,
  ShiitakeError
> {
  const history = earlierHistory(path, preparation, request.instructions);
  const requests = summaryRequests(path, input.workId) + 1;
  const progress: SummaryProgress =
    history === undefined ? { requests } : { requests, history };
  const entry: SelectionEntry = {
    kind: "compaction_selection",
    workId: input.workId,
    trigger: request.trigger,
    resumesRun: request.resumesRun,
    head: preparation.firstKeptEntryId,
    contextRevision,
    model: {
      providerId: input.model.provider,
      modelId: input.model.id,
      reasoning: input.reasoning,
    },
    prefixMessages: preparation.turnPrefixMessages.length,
    tokensBefore: preparation.tokensBefore,
    settings: preparation.settings,
    progress,
    ...(request.instructions !== undefined && {
      instructions: request.instructions,
    }),
  };
  return Effect.try({
    try: () => ({
      row: appendCompactionSelectionOwned(input.store, {
        sessionId: input.sessionId,
        entry,
      }),
      journal: selectionJournal(input, entry, { ...progress, resumed: false }),
    }),
    catch: () => runtimeFailure("Woodstock compaction selection append failed"),
  });
}

/**
 * Pin a finished summary on the lineage before its handoff and placement, so a
 * crash after the model call is paid cannot lose it. Returns the checkpoint row.
 */
function pinSummary(
  input: CommitInput,
  result: SummarizedResult,
  request: CommitRequest,
  contextRevision: string,
): Effect.Effect<StoredSessionRow, ShiitakeError> {
  return Effect.try({
    try: () =>
      appendCompactionCheckpointOwned(input.store, {
        sessionId: input.sessionId,
        workId: input.workId,
        trigger: request.trigger,
        resumesRun: request.resumesRun,
        head: result.firstKeptEntryId,
        contextRevision,
        summary: result.summary,
        tokensBefore: result.tokensBefore,
        usage: result.usage,
        details: result.details,
      }),
    catch: (error) =>
      error instanceof ShiitakeError
        ? error
        : runtimeFailure("Woodstock compaction checkpoint append failed"),
  });
}

/**
 * Rebuild the pinned range. An unfinished selection requests its summary again;
 * a finished checkpoint proceeds directly to handoff. A cut off the current
 * lineage is dropped as stale.
 */
function recoverCheckpoint(
  input: CommitInput,
  path: readonly StoredSessionRow[],
  checkpoint: CompactionCheckpoint,
  request: CommitRequest,
): Effect.Effect<CompactionContext | undefined, ShiitakeError> {
  const selection =
    checkpoint.kind === "compaction_selection"
      ? checkpoint
      : path
          .map(({ entry }) => entry)
          .reverse()
          .find(
            (entry) =>
              entry.kind === "compaction_selection" &&
              entry.contextRevision === checkpoint.contextRevision &&
              entry.head === checkpoint.head,
          );
  const pinnedSelection =
    selection?.kind === "compaction_selection" ? selection : undefined;
  const seen = path.findIndex(({ id }) => id === checkpoint.contextRevision);
  const preparation =
    seen < 0
      ? undefined
      : prepareCompaction(
          sourceEntries(path.slice(0, seen + 1), input.workId, input.agentLine),
          pinnedSelection?.settings ?? input.settings,
          pinnedSelection,
        );
  return Effect.gen(function* () {
    beginCompactionActivity(input.store, input.sessionId, checkpoint.trigger);
    input.observeTurn?.({
      sessionId: input.sessionId,
      workId: input.workId,
      phase: "compaction_start",
    });
    if (preparation?.firstKeptEntryId !== checkpoint.head) {
      yield* writeNotice(input, {
        sessionId: input.sessionId,
        workId: input.workId,
        trigger: checkpoint.trigger,
        result: "stale",
        usage:
          checkpoint.kind === "compaction_checkpoint"
            ? checkpoint.usage
            : undefined,
      });
      return undefined;
    }
    let result: SummarizedResult;
    if (checkpoint.kind === "compaction_selection") {
      if (
        input.model.provider !== checkpoint.model.providerId ||
        input.model.id !== checkpoint.model.modelId
      )
        return yield* Effect.fail(
          new ShiitakeError(
            "model",
            "rejected",
            "The selected compaction model is unavailable",
          ),
        );
      const { requests = 1, prefix } = checkpoint.progress ?? {};
      const history = standingHistory(checkpoint.progress, preparation);
      // Rows from before progress was stored had sent one request.
      const journal = selectionJournal(input, checkpoint, {
        requests,
        ...(history && { history }),
        ...(prefix && { prefix }),
        resumed: true,
      });
      result = yield* redactedSummary(input.store, (redact) =>
        compact(
          preparation,
          input.model,
          redact,
          input.stream,
          checkpoint.instructions,
          input.cleanup,
          (event) =>
            input.observeTurn?.({
              sessionId: input.sessionId,
              workId: input.workId,
              ...event,
            }),
          journal,
        ),
      );
      yield* pinSummary(input, result, checkpoint, checkpoint.contextRevision);
    } else {
      result = {
        summary: retainedOutput({ text: checkpoint.summary }),
        firstKeptEntryId: checkpoint.head,
        tokensBefore: checkpoint.tokensBefore,
        usage: checkpoint.usage,
        details: checkpoint.details,
      };
    }
    const handedOff = yield* handOffPinned(
      input,
      preparation,
      result,
      checkpoint.contextRevision,
    );
    return handedOff === undefined
      ? undefined
      : yield* appendPlaced(input, handedOff, request);
  }).pipe(
    Effect.ensuring(
      Effect.sync(() => {
        endCompactionActivity(input.store, input.sessionId);
        input.observeTurn?.({
          sessionId: input.sessionId,
          workId: input.workId,
          phase: "compaction_end",
        });
      }),
    ),
  );
}

/** One exact preparation, handoff, CAS append, and authoritative rebuild. */
function commitCompaction(
  input: CommitInput,
  path: readonly StoredSessionRow[],
  request: CommitRequest,
): Effect.Effect<CompactionContext | undefined, ShiitakeError> {
  return Effect.suspend(() => {
    beginCompactionActivity(input.store, input.sessionId, request.trigger);
    input.observeTurn?.({
      sessionId: input.sessionId,
      workId: input.workId,
      phase: "compaction_start",
    });
    return commitCompactionEffect(input, path, request).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          endCompactionActivity(input.store, input.sessionId);
          input.observeTurn?.({
            sessionId: input.sessionId,
            workId: input.workId,
            phase: "compaction_end",
          });
        }),
      ),
    );
  });
}

/** A summary the host's Vault matcher has redacted: the only kind stored. */
type SummarizedResult = Omit<CompactionResult, "summary"> &
  Readonly<{ summary: RedactedText }>;

/**
 * The summarizer's prompts pass the host's Vault matcher before any model
 * sees them, and its summary passes it again before it can be pinned or
 * placed. A matcher that cannot run fails the compaction.
 */
function redactedSummary(
  store: SqliteOwner,
  summarize: (
    redact: RedactPrompt,
  ) => Effect.Effect<CompactionResult, ShiitakeError>,
): Effect.Effect<SummarizedResult, ShiitakeError> {
  const redact: RedactPrompt = (prompt) =>
    Effect.runPromise(
      redactOwnedText(store, prompt).pipe(Effect.map(({ text }) => text)),
    );
  return summarize(redact).pipe(
    Effect.flatMap((result) =>
      redactOwnedText(store, result.summary).pipe(
        Effect.map((summary) => ({ ...result, summary })),
      ),
    ),
  );
}

/** The commit itself; `commitCompaction` wraps it with the live activity fact. */
function commitCompactionEffect(
  input: CommitInput,
  path: readonly StoredSessionRow[],
  request: CommitRequest,
): Effect.Effect<CompactionContext | undefined, ShiitakeError> {
  return Effect.gen(function* () {
    const preparation = prepareCompaction(
      sourceEntries(path, input.workId, input.agentLine),
      input.settings,
    );
    if (preparation === undefined) return undefined;
    const expected = path.at(-1);
    if (expected === undefined) return undefined;
    const selected = yield* pinSelection(
      input,
      path,
      preparation,
      request,
      expected.id,
    );
    const result = yield* redactedSummary(input.store, (redact) =>
      compact(
        preparation,
        input.model,
        redact,
        input.stream,
        request.instructions,
        input.cleanup,
        (event) =>
          input.observeTurn?.({
            sessionId: input.sessionId,
            workId: input.workId,
            ...event,
          }),
        selected.journal,
      ),
    );
    const pinned = yield* pinSummary(input, result, request, expected.id);
    const receipt = yield* handOff(input, preparation, result, expected.id);
    return yield* appendSummary(
      input,
      [...path, selected.row, pinned],
      result,
      request,
      expected.id,
      receipt,
    );
  });
}

/**
 * What a handoff may answer. A JS extension's result arrives untyped, so it is
 * decoded here: an `accepted` receipt must satisfy the entry's own receipt
 * rule, so an invalid one stops the compaction before anything is written.
 */
const HandoffResultSchema = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("accepted"),
    receipt: CompactionReceiptSchema,
  }),
  Schema.Struct({ type: Schema.Literal("discarded_by_policy") }),
]);
const decodeHandoffResult = Schema.decodeUnknownResult(HandoffResultSchema);

/**
 * Zookeeper's handoff with the exact arrays, before the destructive append.
 * Returns the archive receipt to store in the entry that commits, or
 * `undefined` when no handoff is installed or it discarded by policy.
 */
function handOff(
  input: CommitInput,
  preparation: CompactionPreparation,
  result: SummarizedResult,
  contextRevision: string,
): Effect.Effect<string | undefined, ShiitakeError> {
  if (input.handoff === undefined) return Effect.succeed(undefined);
  return input.handoff
    .consume(
      borrowedView(
        preparation,
        { ...result, summary: result.summary.text },
        input.sessionId,
        contextRevision,
      ),
    )
    .pipe(
      // Extensions have no producer-drain contract; an interrupted handoff
      // cannot earn the run's clean-stop exemption.
      Effect.onInterrupt(() => input.cleanup?.onUndrained ?? Effect.void),
      Effect.mapError(() => new CompactionCommitError("handoff", result.usage)),
      Effect.flatMap((handed) => {
        const decoded = decodeHandoffResult(handed);
        if (decoded._tag === "Failure")
          return Effect.fail(
            new CompactionCommitError("handoffResult", result.usage),
          );
        return Effect.succeed(
          decoded.success.type === "accepted"
            ? decoded.success.receipt
            : undefined,
        );
      }),
    );
}

/**
 * The row a compaction appends on the leaf `path` ends at, with its measured
 * `tokensAfter`. `contextRevision` names the last row the summary saw: that leaf
 * for a blocking commit, the selection tail for a background one.
 */
function compactionRow(
  input: CommitInput,
  path: readonly StoredSessionRow[],
  result: SummarizedResult,
  request: CommitRequest,
  contextRevision: string,
  receipt: string | undefined,
): AppendCompactionInput | undefined {
  const expected = path.at(-1);
  if (expected === undefined) return undefined;
  const tokensAfter = tokensAfterCompaction(
    path,
    expected,
    {
      kind: "compaction",
      workId: input.workId,
      head: result.firstKeptEntryId,
      model: [compactionSummaryMessage(result.summary.text, Date.now())],
      data: {
        reason: request.trigger,
        resumesRun: request.resumesRun,
        tokensBefore: result.tokensBefore,
        // This probe row only measures the context; the figure it computes
        // is what the appended row records.
        tokensAfter: 0,
        usage: result.usage,
        contextRevision,
      },
    },
    input.workId,
    input.agentLine,
  );
  const row = {
    sessionId: input.sessionId,
    resumesRun: request.resumesRun,
    trigger: request.trigger,
    tokensAfter,
    shortened:
      messageTokens(path, input.workId, input.agentLine) - tokensAfter >=
      leastShortened(input.model.contextWindow),
    expectedLeafId: expected.id,
    workId: input.workId,
    head: result.firstKeptEntryId,
    summary: result.summary,
    tokensBefore: result.tokensBefore,
    usage: result.usage,
    contextRevision,
    details: result.details,
  };
  return receipt === undefined ? row : { ...row, receipt };
}

/** The context the run continues from once `committed` ends `path`. */
function rebuilt(
  input: CommitInput,
  path: readonly StoredSessionRow[],
  committed: StoredSessionRow,
): CompactionContext {
  const committedPath = [...path, committed];
  return {
    path: committedPath,
    messages: buildSessionContext(committedPath, input.workId, input.agentLine),
  };
}

/** CAS-append a blocking compaction on the leaf `path` ends at and rebuild. */
function appendSummary(
  input: CommitInput,
  path: readonly StoredSessionRow[],
  result: SummarizedResult,
  request: CommitRequest,
  contextRevision: string,
  receipt: string | undefined,
): Effect.Effect<CompactionContext | undefined, ShiitakeError> {
  const row = compactionRow(
    input,
    path,
    result,
    request,
    contextRevision,
    receipt,
  );
  if (row === undefined) return Effect.succeed(undefined);
  return Effect.try({
    try: () => appendCompactionTransition(input.store, row),
    catch: (error) =>
      error instanceof ShiitakeError
        ? error.cause === "conflict"
          ? new CompactionCommitError("conflict")
          : error
        : runtimeFailure("Woodstock compaction append failed"),
  }).pipe(Effect.map((committed) => rebuilt(input, path, committed)));
}

/** A failure's display-safe reason: owner-closed text or the model's message. */
function failureDiagnostic(error: ShiitakeError): string {
  if (error instanceof CompactionCommitError) return error.diagnostic;
  if (error.boundary === "model") return error.message;
  return `Compaction failed (${error.boundary}: ${error.cause})`;
}

/** Append one compaction notice, so clients can show what committed nothing. */
function writeNotice(
  input: CommitInput,
  notice: CompactionNoticeInput,
): Effect.Effect<void, ShiitakeError> {
  return Effect.try({
    try: () => {
      appendCompactionNotice(input.store, notice);
    },
    catch: (error) =>
      error instanceof ShiitakeError
        ? error
        : runtimeFailure("Compaction notice could not be recorded"),
  });
}

/** Record a compaction that found nothing to compact, or failed. */
function recordNotice(
  input: CommitInput,
  trigger: CompactionTrigger,
  failure: ShiitakeError | undefined,
): Effect.Effect<void, ShiitakeError> {
  const common = { sessionId: input.sessionId, workId: input.workId, trigger };
  return writeNotice(
    input,
    failure === undefined
      ? { ...common, result: "nothing_to_compact" }
      : {
          ...common,
          result: "failed",
          diagnostic: failureDiagnostic(failure),
          usage:
            failure instanceof CompactionCommitError
              ? failure.usage
              : undefined,
        },
  );
}

/** Say once that shortening has stopped, when the run goes on without it. */
function noteStopped(
  input: CommitInput,
  path: readonly StoredSessionRow[],
  trigger: CompactionTrigger,
): Effect.Effect<void, ShiitakeError> {
  // Past the limit the run ends, and its own failure says so.
  if (trigger !== "threshold" || !shorteningStopped(path, input.workId))
    return Effect.void;
  for (let index = path.length - 1; index >= 0; index -= 1) {
    const entry = path[index]?.entry;
    if (entry?.workId !== input.workId) continue;
    if (
      entry.kind === "compaction_notice" &&
      entry.result === "failed" &&
      entry.diagnostic === goesOnUnshortenedMessage
    )
      return Effect.void;
    if (entry.kind === "compaction_selection") break;
  }
  return writeNotice(input, {
    sessionId: input.sessionId,
    workId: input.workId,
    trigger,
    result: "failed",
    diagnostic: goesOnUnshortenedMessage,
  });
}

/** Record an automatic compaction that failed, and whether it was the last. */
function recordAutoFailure(
  input: CommitInput,
  trigger: CompactionTrigger,
  failure: ShiitakeError,
): Effect.Effect<void, ShiitakeError> {
  const noted = readPath(input.store, input.sessionId, input.workId).pipe(
    Effect.flatMap((path) => noteStopped(input, path, trigger)),
  );
  return trigger === "threshold" && failure.message === shorteningStoppedMessage
    ? noted
    : recordNotice(input, trigger, failure).pipe(Effect.andThen(noted));
}

/**
 * Run one automatic compaction. A failure is recorded as a notice and the
 * caller keeps its current context; automatic compaction never fails a run.
 * A message that used up its tries starts none.
 */
function autoCompaction(
  input: CommitInput,
  path: readonly StoredSessionRow[],
  request: CommitRequest,
): Effect.Effect<CompactionContext | undefined, ShiitakeError> {
  if (shorteningStopped(path, input.workId))
    return noteStopped(input, path, request.trigger).pipe(Effect.as(undefined));
  return Effect.result(commitCompaction(input, path, request)).pipe(
    Effect.flatMap((result) =>
      result._tag === "Success"
        ? Effect.succeed(result.success)
        : recordAutoFailure(input, request.trigger, result.failure).pipe(
            Effect.as(undefined),
          ),
    ),
  );
}

/** What a background compaction hands back to its run; it writes nothing. */
type BackgroundSummary = Readonly<{
  preparation: CompactionPreparation;
  result: SummarizedResult;
  /** The last row the summary saw: the placed entry's `contextRevision`. */
  selectionTail: string;
}>;

/** What placement still needs once the fork-time arrays are released. */
type HandedOff = Readonly<{
  result: SummarizedResult;
  selectionTail: string;
  /** The archive receipt; stored only if placement commits. */
  receipt: string | undefined;
}>;

type BackgroundSlot = CompactionSlot<BackgroundSummary, ShiitakeError>;

/**
 * One run's background compaction: the run's scope (the fiber's lifetime),
 * its slot while a summary is in flight or awaiting placement, and whether
 * this run has stopped starting them. A settled attempt that failed, found
 * nothing to compact, or went stale stops further starts in this run (a
 * stale summary means the conversation moved under it; retrying would spend
 * again on the same race), leaving the blocking threshold as the backstop.
 * Stopping is Shiitake policy, not Pi parity: Pi may start another later.
 */
type BackgroundCompaction = {
  readonly scope: Scope.Scope;
  slot: BackgroundSlot | undefined;
  /** The summary a refused call has already waited for: once is enough. */
  waitedFor: BackgroundSlot | undefined;
  stopped: boolean;
  /** A summary a crash left pinned: placed without another model call. */
  recovered: CompactionCheckpoint | undefined;
};

const thresholdRequest: CommitRequest = {
  trigger: "threshold",
  resumesRun: false,
};

/**
 * Start a background compaction when the context crossed the background
 * threshold (tokens only), the owner's slot is free and this run has not
 * stopped trying. `readContext` is the one context read, taken at fork time;
 * the fiber keeps only the preparation and hands it back with its summary.
 */
function startBackground(
  input: SessionCompactionInput,
  background: BackgroundCompaction,
  contextTokens: number,
  readContext: Effect.Effect<readonly StoredSessionRow[], ShiitakeError>,
): Effect.Effect<void, ShiitakeError> {
  if (
    background.stopped ||
    slotTaken(input.store) ||
    !shouldCompactInBackground(
      contextTokens,
      input.model.contextWindow,
      input.settings,
    )
  )
    return Effect.void;
  return readContext.pipe(
    Effect.flatMap((path) => forkBackground(input, background.scope, path)),
    Effect.map((slot) => {
      if (slot === undefined) background.stopped = true;
      else background.slot = slot;
    }),
  );
}

/**
 * Claim the owner's slot and fork the summary into the run's scope:
 * interrupting the run interrupts it, aborts the provider call and frees the
 * slot (a deliberate Shiitake difference: Pi's background compaction
 * outlives an abort). Nothing to compact forks nothing and stays silent, as
 * automatic compaction does.
 */
function forkBackground(
  input: SessionCompactionInput,
  scope: Scope.Scope,
  path: readonly StoredSessionRow[],
): Effect.Effect<BackgroundSlot | undefined, ShiitakeError> {
  const tail = path.at(-1);
  const preparation = prepareCompaction(
    sourceEntries(path, input.workId, input.agentLine),
    input.settings,
  );
  if (
    tail === undefined ||
    preparation === undefined ||
    shorteningStopped(path, input.workId)
  )
    return Effect.succeed(undefined);
  return pinSelection(input, path, preparation, thresholdRequest, tail.id).pipe(
    Effect.flatMap(({ journal }) =>
      claimSlot<BackgroundSummary, ShiitakeError>(
        input.store,
        scope,
        (handBack) => summarize(input, preparation, journal, tail.id, handBack),
      ),
    ),
  );
}

/** The fiber's work: the summary call, handed back through the slot. */
function summarize(
  input: SessionCompactionInput,
  preparation: CompactionPreparation,
  journal: SummaryJournal,
  selectionTail: string,
  handBack: (summary: BackgroundSummary) => void,
): Effect.Effect<void, ShiitakeError> {
  return Effect.suspend(() => {
    beginCompactionActivity(input.store, input.sessionId, "threshold");
    input.observeTurn?.({
      sessionId: input.sessionId,
      workId: input.workId,
      phase: "compaction_start",
    });
    return redactedSummary(input.store, (redact) =>
      compact(
        preparation,
        input.model,
        redact,
        input.stream,
        undefined,
        input.cleanup,
        (event) =>
          input.observeTurn?.({
            sessionId: input.sessionId,
            workId: input.workId,
            ...event,
          }),
        journal,
      ),
    ).pipe(
      Effect.map((result) => {
        handBack({ preparation, result, selectionTail });
      }),
      Effect.ensuring(
        Effect.sync(() => {
          endCompactionActivity(input.store, input.sessionId);
          input.observeTurn?.({
            sessionId: input.sessionId,
            workId: input.workId,
            phase: "compaction_end",
          });
        }),
      ),
    );
  });
}

/**
 * Settle this run's background compaction and place it: at a between-turn
 * point only once it has finished (`join: false`), or by waiting for it
 * when the blocking threshold, an overflow or the end of the run arrives.
 * Joining instead of starting a second compaction is Shiitake's
 * single-flight policy; Pi does not join.
 * Undefined while it still runs, or when it settled failed or stale; a
 * summary or handoff failure becomes the ordinary `failed` notice. Background
 * notices (`failed`, `stale`) always record trigger `threshold`, the start that
 * made them; a placed entry takes `request`, standing in for the compaction
 * the run would have made at that point.
 */
function settleBackground(
  input: SessionCompactionInput,
  background: BackgroundCompaction,
  request: CommitRequest,
  join: boolean,
): Effect.Effect<CompactionContext | undefined, ShiitakeError> {
  return Effect.suspend(() => {
    const recovered = background.recovered;
    if (recovered !== undefined && background.slot === undefined) {
      background.recovered = undefined;
      return readPath(input.store, input.sessionId, input.workId).pipe(
        Effect.flatMap((path) =>
          recoverCheckpoint(input, path, recovered, request),
        ),
        Effect.result,
        Effect.flatMap((placed) => {
          if (placed._tag === "Success") return Effect.succeed(placed.success);
          background.stopped = true;
          return recordAutoFailure(
            input,
            recovered.trigger,
            placed.failure,
          ).pipe(Effect.as(undefined));
        }),
      );
    }
    const slot = background.slot;
    const fiber = slot?.fiber;
    if (
      slot === undefined ||
      fiber === undefined ||
      (!join && fiber.pollUnsafe() === undefined)
    )
      return Effect.succeed(undefined);
    background.slot = undefined;
    return Effect.result(
      Fiber.join(fiber).pipe(
        Effect.flatMap(() => handOffSummary(input, slot)),
        Effect.flatMap((handedOff) =>
          handedOff === undefined
            ? Effect.succeed(undefined)
            : appendPlaced(input, handedOff, request),
        ),
      ),
    ).pipe(
      Effect.flatMap((placed) => {
        if (placed._tag === "Success" && placed.success !== undefined)
          return Effect.succeed(placed.success);
        background.stopped = true;
        return placed._tag === "Success"
          ? Effect.succeed(undefined)
          : recordAutoFailure(input, "threshold", placed.failure).pipe(
              Effect.as(undefined),
            );
      }),
      Effect.ensuring(
        Effect.sync(() => {
          releaseSlot(input.store, slot);
        }),
      ),
    );
  });
}

/**
 * Record a finished summary dropped unplaced: no entry, only its spend.
 * `stale`: its head moved. `insufficient`: placed, the context would still be
 * over the limit.
 */
function recordDropped(
  input: CommitInput,
  result: SummarizedResult,
  reason: "stale" | "insufficient",
): Effect.Effect<undefined, ShiitakeError> {
  return writeNotice(input, {
    sessionId: input.sessionId,
    workId: input.workId,
    trigger: "threshold",
    result: reason,
    usage: result.usage,
  }).pipe(Effect.as(undefined));
}

/**
 * Placement steps 1-3 (design §3): take the summary out of the slot, check
 * its head, hand the fork-time arrays to Zookeeper, then release the slot.
 * Only the result and the selection tail come back, so the summarized prefix
 * is unreachable before placement reads the context again. A stale summary
 * never reaches the handoff.
 *
 * A summary handed off here can still fail to commit (stale inside the
 * append, insufficient, or a CAS conflict). Its accepted archive is then
 * unreferenced and Z5 sweeps it, at most one per run: see the "view" steps
 * of wiki/3-resources/shiitake-v0.0.1/zookeeper-compaction-handoff.md.
 */
function handOffSummary(
  input: SessionCompactionInput,
  slot: BackgroundSlot,
): Effect.Effect<HandedOff | undefined, ShiitakeError> {
  const summary = takeSummary(slot);
  if (summary === undefined) return Effect.succeed(undefined);
  const { result, selectionTail } = summary;
  return pinSummary(input, result, thresholdRequest, selectionTail).pipe(
    Effect.flatMap(() =>
      handOffPinned(input, summary.preparation, result, selectionTail),
    ),
    Effect.ensuring(
      Effect.sync(() => {
        releaseSlot(input.store, slot);
      }),
    ),
  );
}

/** Head check, then the archive handoff, of a summary already pinned. */
function handOffPinned(
  input: CommitInput,
  preparation: CompactionPreparation,
  result: SummarizedResult,
  selectionTail: string,
): Effect.Effect<HandedOff | undefined, ShiitakeError> {
  return Effect.try({
    try: () =>
      compactionHeadState(input.store, {
        sessionId: input.sessionId,
        head: result.firstKeptEntryId,
      }),
    catch: (error) =>
      error instanceof ShiitakeError
        ? error
        : runtimeFailure("Woodstock compaction head is unavailable"),
  }).pipe(
    Effect.flatMap((head) =>
      head === "stale"
        ? recordDropped(input, result, "stale")
        : handOff(input, preparation, result, selectionTail).pipe(
            Effect.map((receipt) => ({ result, selectionTail, receipt })),
          ),
    ),
  );
}

/**
 * Placement steps 4-5: one fresh read, then the append on the leaf as it is
 * now, head-checked again inside the append transaction because the handoff
 * ran in between. Rows added after the selection tail stay verbatim after
 * the head; a head that moved meanwhile drops the summary as stale.
 *
 * Decided before appending (fix 3, option A): when the placed context would
 * still be over the limit, the summary is not placed. It is recorded as
 * `insufficient` and the caller's ordinary path (the blocking compaction, or the
 * overflow recovery) runs on a fresh read. Placing it would leave a
 * compaction at the tip, where Pi's preparation finds nothing to compact
 * (compaction.ts:282), so that ordinary path could never help.
 */
function appendPlaced(
  input: CommitInput,
  handedOff: HandedOff,
  request: CommitRequest,
): Effect.Effect<CompactionContext | undefined, ShiitakeError> {
  return readPath(input.store, input.sessionId, input.workId).pipe(
    Effect.flatMap((path) => {
      const row = compactionRow(
        input,
        path,
        handedOff.result,
        request,
        handedOff.selectionTail,
        handedOff.receipt,
      );
      if (row === undefined) return Effect.succeed(undefined);
      // A person's own /compact places its summary however little it helps.
      if (
        request.trigger !== "manual" &&
        shouldCompact(
          row.tokensAfter,
          input.model.contextWindow,
          input.settings,
        )
      )
        return recordDropped(input, handedOff.result, "insufficient");
      return Effect.try({
        try: () => placeCompactionTransition(input.store, row),
        catch: (error) =>
          error instanceof ShiitakeError
            ? error.cause === "conflict"
              ? new CompactionCommitError("conflict")
              : error
            : runtimeFailure("Woodstock compaction append failed"),
      }).pipe(
        Effect.flatMap((placed) =>
          placed === "stale"
            ? recordDropped(input, handedOff.result, "stale")
            : Effect.succeed(rebuilt(input, path, placed)),
        ),
      );
    }),
  );
}

/**
 * Apply the pre-run threshold check, preserving unchanged input on failure.
 * Below it, the claimed context path may start a background compaction.
 */
function preRunMessages(
  input: SessionCompactionInput,
  background: BackgroundCompaction,
): Effect.Effect<CompactionContext, ShiitakeError> {
  const unchanged = { path: input.path, messages: input.messages };
  if (input.resuming === true) return Effect.succeed(unchanged);
  if (background.recovered !== undefined)
    return settleBackground(input, background, thresholdRequest, true).pipe(
      Effect.flatMap((placed) =>
        placed === undefined
          ? // It wrote its progress and its notice since this run read the chat.
            readPath(input.store, input.sessionId, input.workId).pipe(
              Effect.flatMap((path) =>
                preRunMessages({ ...input, path }, background),
              ),
            )
          : Effect.succeed(placed),
      ),
    );
  const tokens = estimateContextTokens(input.messages).tokens;
  if (!shouldCompact(tokens, input.model.contextWindow, input.settings))
    return startBackground(
      input,
      background,
      tokens,
      Effect.succeed(input.path),
    ).pipe(Effect.as(unchanged));
  return autoCompaction(input, input.path, thresholdRequest).pipe(
    Effect.map((compacted) => compacted ?? unchanged),
  );
}

/** Supplier failures that say nothing about the size of the request. */
const notAboutSize: ReadonlySet<SupplierCauseKind> = new Set([
  "model_retired",
  "auth",
  "payment",
  "rate_limited",
  "upstream_error",
  "timeout",
  "network",
]);

/** A request this large in bytes, mostly pictures, can be refused for it. */
const largeRequestBytes = 4_000_000;

/**
 * Overflow words alone do not shorten a chat: an outage page can carry them.
 * The supplier's typed refusal of this request, or the chat's own size, has to
 * agree. The token count may be short, so half the window is near enough.
 */
function overflowed(
  message: MuleRunOutcome["message"],
  model: Model<Api>,
  messages: readonly Message[],
): boolean {
  if (!isContextOverflow(message, model.contextWindow)) return false;
  // Without an error, Pi judged this from the usage itself.
  if (message.stopReason !== "error") return true;
  const cause = message.modelFailure?.cause;
  if (cause !== undefined) {
    const { kind } = supplierCause(cause);
    if (notAboutSize.has(kind)) return false;
    if (kind === "bad_request") return true;
  }
  return (
    estimateContextTokens(messages).tokens >= model.contextWindow / 2 ||
    JSON.stringify(messages).length >= largeRequestBytes
  );
}

type RecoveryDecision = Readonly<{
  triggered: boolean;
  overflow: boolean;
  retry: boolean;
}>;

function classifyRecovery(
  outcome: Pick<MuleRunOutcome, "message">,
  model: Model<Api>,
  messages: readonly Message[],
): RecoveryDecision {
  const overflow = overflowed(outcome.message, model, messages);
  // An answer the credit cut in parts is as long as all of them together. At
  // the model's own maximum it is finished, and nothing is there to recover.
  const recoverableLength = isRecoverableLength(
    {
      ...outcome.message,
      usage: {
        ...outcome.message.usage,
        output: answerOutputTokens(messages),
      },
    },
    model.maxTokens,
  );
  return {
    triggered: overflow || recoverableLength,
    overflow,
    retry:
      (overflow || recoverableLength) && outcome.message.stopReason !== "stop",
  };
}

function removeFailedAssistant(messages: readonly Message[]) {
  const last = messages.at(-1);
  return last?.role === "assistant" &&
    !leftPicturesOut(last) &&
    (last.stopReason === "error" || last.stopReason === "length")
    ? messages.slice(0, -1)
    : messages;
}

/**
 * The run's working context: the messages it started from, replaced when a
 * mid-run compaction rebuilt them after `newMessageCount` run messages.
 */
type WorkingContext = {
  path: readonly StoredSessionRow[];
  messages: readonly Message[];
  newMessageCount: number;
};

/** The working context with the messages the run added to it. */
const messagesAfter = (
  working: WorkingContext,
  outcome: Pick<MuleRunOutcome, "messages">,
) => [...working.messages, ...outcome.messages.slice(working.newMessageCount)];

function postRunPath(
  input: SessionCompactionInput,
  working: WorkingContext,
  outcome: MuleRunOutcome,
  recovery: RecoveryDecision,
): Effect.Effect<readonly StoredSessionRow[] | undefined, ShiitakeError> {
  if (!input.settings.enabled) return Effect.succeed(undefined);
  const threshold = shouldCompact(
    estimateContextTokens(messagesAfter(working, outcome)).tokens,
    input.model.contextWindow,
    input.settings,
  );
  return recovery.triggered || threshold
    ? readPath(input.store, input.sessionId, input.workId)
    : Effect.succeed(undefined);
}

/**
 * Pi's between-turn point, where Mule is paused and the run is the only
 * writer. A finished background summary is placed here; past the blocking
 * threshold a running one is joined, and only if that placed nothing does
 * the blocking compaction run. Below it, a background compaction may start.
 */
function betweenTurns(
  input: SessionCompactionInput,
  working: WorkingContext,
  background: BackgroundCompaction,
): BetweenTurns {
  return (context, newMessageCount) =>
    Effect.gen(function* () {
      const replace = (compacted: CompactionContext) => {
        working.path = compacted.path;
        working.messages = compacted.messages;
        working.newMessageCount = newMessageCount;
        return compacted.messages;
      };
      const tokens = estimateContextTokens(context).tokens;
      const blocking = shouldCompact(
        tokens,
        input.model.contextWindow,
        input.settings,
      );
      const placed = yield* settleBackground(
        input,
        background,
        thresholdRequest,
        blocking,
      );
      if (placed !== undefined) return replace(placed);
      const readContext = readPath(input.store, input.sessionId, input.workId);
      if (!blocking) {
        yield* startBackground(input, background, tokens, readContext);
        return undefined;
      }
      const compacted = yield* autoCompaction(
        input,
        yield* readContext,
        thresholdRequest,
      );
      return compacted === undefined ? undefined : replace(compacted);
    });
}

function ownSummary(background: BackgroundCompaction): OwnSummary {
  return {
    // The slot stays until the next between-turn point, so a summary that
    // ended just after the refusal still counts.
    mayHaveHeldCredit: () => {
      const { slot } = background;
      return slot !== undefined && slot !== background.waitedFor;
    },
    // It is placed at the next between-turn point, as if nobody had waited.
    ended: Effect.suspend(() => {
      const { slot } = background;
      const waited = Effect.sync(() => {
        background.waitedFor = slot;
      });
      return slot?.fiber === undefined
        ? waited
        : Fiber.await(slot.fiber).pipe(Effect.andThen(waited));
    }),
  };
}

/** Run terminal outcomes through post-threshold and one-time recovery policy. */
function postRunOutcome(
  input: SessionCompactionInput,
  initial: CompactionContext,
  background: BackgroundCompaction,
  /** One set for every run below: shortening the chat ends no command. */
  calls: MuleBackgroundCalls,
): Effect.Effect<MuleRunOutcome, ShiitakeError, Scope.Scope> {
  return Effect.gen(function* () {
    let current = initial;
    let recoveryAttempted =
      unansweredShortening(initial.path, input.workId)?.data.resumesRun ===
      true;
    for (;;) {
      const working: WorkingContext = {
        path: current.path,
        messages: current.messages,
        newMessageCount: 0,
      };
      const attempted = recoveryAttempted;
      const retries = ({
        message,
        messages,
      }: Pick<MuleRunOutcome, "message" | "messages">) =>
        input.settings.enabled &&
        classifyRecovery(
          { message },
          input.model,
          messagesAfter(working, { messages }),
        ).retry &&
        (!attempted || messages.some(answers));
      const outcome = yield* input.run(
        working.messages,
        betweenTurns(input, working, background),
        ownSummary(background),
        { background: calls, runsAgain: retries },
      );
      const recovery = classifyRecovery(
        outcome,
        input.model,
        messagesAfter(working, outcome),
      );
      if (outcome.messages.some(answers)) recoveryAttempted = false;
      const retry = retries(outcome);
      // A summary still running when the run ends is waited for and placed
      // first; it then stands in for the post-run compaction.
      const placed = yield* settleBackground(
        input,
        background,
        {
          trigger: recovery.overflow ? "overflow" : "threshold",
          resumesRun: retry,
        },
        true,
      );
      if (placed !== undefined) {
        if (!retry) return outcome;
        current = {
          path: placed.path,
          messages: removeFailedAssistant(placed.messages),
        };
        recoveryAttempted = true;
        continue;
      }
      const path = yield* postRunPath(input, working, outcome, recovery);
      if (path === undefined) return outcome;

      if (recovery.retry && recoveryAttempted) return outcome;

      const compacted = yield* autoCompaction(input, path, {
        trigger: recovery.overflow ? "overflow" : "threshold",
        resumesRun: recovery.retry,
      });
      if (compacted === undefined || !recovery.retry) return outcome;

      current = {
        path: compacted.path,
        messages: removeFailedAssistant(compacted.messages),
      };
      recoveryAttempted = true;
    }
  });
}

/**
 * Compose the retained pre-run, between-turn and post-run compaction phases.
 * A background compaction is a child fiber in the run's own scope.
 */
export function runWithCompaction(
  input: SessionCompactionInput,
): Effect.Effect<MuleRunOutcome, ShiitakeError, Scope.Scope> {
  return Effect.gen(function* () {
    const background: BackgroundCompaction = {
      scope: yield* Effect.scope,
      slot: undefined,
      waitedFor: undefined,
      stopped: false,
      recovered: unsettledCompactionCheckpoint(input.path, input.workId),
    };
    const initial = input.settings.enabled
      ? yield* preRunMessages(input, background)
      : input;
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const calls = yield* makeMuleBackgroundCalls;
        const outcome = yield* postRunOutcome(
          input,
          initial,
          background,
          calls,
        );
        // The chat could not be shortened, so no further run takes them.
        if (calls.running.size > 0)
          yield* recordCallsLeftBehind(input.store, input);
        return outcome;
      }),
    );
  });
}

/** What a manual compaction did; a failure is the Effect's error. */
export type ManualCompactionOutcome = "compacted" | "nothing_to_compact";

/**
 * Compact one Session now, as accepted work: the same commit the automatic
 * triggers use, with `resumesRun: false`, the user's optional focus and no
 * model turn. "Nothing to compact" and a failure are each recorded as a
 * notice. A retried claim of the same work never compacts twice; it ends as the
 * recorded result did.
 */
export function compactSession(
  input: Pick<
    SessionCompactionInput,
    | "store"
    | "sessionId"
    | "workId"
    | "model"
    | "reasoning"
    | "stream"
    | "retryable"
    | "notSent"
    | "cleanup"
    | "observeTurn"
    | "agentLine"
    | "handoff"
    | "settings"
    | "path"
  > &
    Readonly<{ instructions?: string | undefined }>,
): Effect.Effect<ManualCompactionOutcome, ShiitakeError> {
  // `stale` only says that one saved summary was dropped.
  const recorded = input.path
    .filter(
      ({ entry }) =>
        entry.workId === input.workId &&
        (entry.kind === "compaction" ||
          (entry.kind === "compaction_notice" &&
            (entry.result === "failed" ||
              entry.result === "nothing_to_compact"))),
    )
    .at(-1)?.entry;
  if (recorded?.kind === "compaction") return Effect.succeed("compacted");
  if (recorded?.kind === "compaction_notice")
    return recorded.result === "failed"
      ? // The recorded text is already display-safe; "model" keeps it shown.
        Effect.fail(
          new ShiitakeError(
            "model",
            "rejected",
            recorded.diagnostic ?? "Compaction failed",
          ),
        )
      : Effect.succeed("nothing_to_compact");
  const manual: CommitRequest = { trigger: "manual", resumesRun: false };
  const pinned = unsettledCompactionCheckpoint(input.path, input.workId);
  if (pinned?.workId === input.workId)
    return recoverCheckpoint(input, input.path, pinned, manual).pipe(
      Effect.tapError((error) => recordNotice(input, "manual", error)),
      Effect.flatMap((committed) =>
        committed === undefined
          ? recordNotice(input, "manual", undefined).pipe(
              Effect.as("nothing_to_compact" as const),
            )
          : Effect.succeed("compacted" as const),
      ),
    );
  const commit = (path: readonly StoredSessionRow[]) =>
    commitCompaction(input, path, {
      ...manual,
      instructions: input.instructions,
    });
  // An earlier message's saved summary is already paid for. Instructions ask
  // for a different one; a saved one that no longer fits the chat is replaced.
  const compacted =
    pinned === undefined || input.instructions !== undefined
      ? commit(input.path)
      : recoverCheckpoint(input, input.path, pinned, manual).pipe(
          Effect.flatMap((placed) =>
            placed === undefined
              ? readPath(input.store, input.sessionId, input.workId).pipe(
                  Effect.flatMap(commit),
                )
              : Effect.succeed(placed),
          ),
        );
  return compacted.pipe(
    Effect.tapError((error) => recordNotice(input, "manual", error)),
    Effect.flatMap((committed) =>
      committed === undefined
        ? recordNotice(input, "manual", undefined).pipe(
            Effect.as("nothing_to_compact" as const),
          )
        : Effect.succeed("compacted" as const),
    ),
  );
}
