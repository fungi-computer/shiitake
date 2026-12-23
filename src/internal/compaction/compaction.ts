import type { NotSentReason } from "../contracts.js";
import type { TurnPhase } from "../turn-observation.js";
/** Content-free observations from one summary provider attempt. */
export type SummaryObserver = (
  event: Pick<TurnPhase, "phase" | "attempt">,
) => void;
import { normalizeContext } from "@earendil-works/pi-ai/utils/transcript";
import { isContextOverflow, streamModel } from "@fungi.computer/mule/effect";
/**
 * Pi v0.84.4 semantic compaction, adapted only at Woodstock's entry boundary.
 * The retained preparation/result vocabulary is intentionally visible here;
 * Shiitake supplies native Message values and its selected model stream.
 * Range selection follows Pi Durable spec §8.7 (`earendil-works/pi` at
 * 8efd314f) and token estimates are pi-ai's own.
 */
import type {
  Api,
  AssistantMessage,
  Context,
  Model,
  RetryPolicy,
  SimpleStreamOptions,
  Usage,
} from "@fungi.computer/mule/effect";
// Leaf helpers, not Pi's root entry, which also evaluates its validators.
import {
  estimateContextTokens,
  estimateTextTokens,
  estimateMessageTokens,
} from "@earendil-works/pi-ai/utils/estimate";
import { retryAssistantCall } from "@earendil-works/pi-ai/utils/retry";
import { contentText } from "@earendil-works/pi-ai/utils/text";
import { uuidv7 } from "@earendil-works/pi-ai/utils/uuid";
import type { MuleStreamFunction } from "@fungi.computer/mule/effect";
import * as Effect from "effect/Effect";

import type { BorrowedCompactionViewV0 } from "../../extensions.js";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import {
  computeFileLists,
  createFileOps,
  extractFileOpsFromMessage,
  formatFileOperations,
  serializeConversation,
  SUMMARIZATION_PROMPT,
  SUMMARIZATION_SYSTEM_PROMPT,
  TURN_PREFIX_SUMMARIZATION_PROMPT,
  UPDATE_SUMMARIZATION_PROMPT,
  compactionSummaryText,
  type CompactionSettings,
  summaryFailure,
} from "./utils.js";

export type CompactionSourceEntry =
  | Readonly<{
      id: string;
      kind: "message";
      message: import("@fungi.computer/mule/effect").Message;
    }>
  | Readonly<{
      id: string;
      kind: "compaction";
      /** Pi's entry head: the first entry the summary keeps. */
      head: string;
      /** Pi's entry model message: the summary the model reads. */
      model: import("@fungi.computer/mule/effect").UserMessage;
      usage: Usage;
      details?: Readonly<{
        readFiles: readonly string[];
        modifiedFiles: readonly string[];
      }>;
    }>;

export type CompactionPreparation = Readonly<{
  firstKeptEntryId: string;
  messagesToSummarize: readonly import("@fungi.computer/mule/effect").Message[];
  /** The entry of each message to summarize, so a stored part names its end. */
  historyIds: readonly string[];
  turnPrefixMessages: readonly import("@fungi.computer/mule/effect").Message[];
  isSplitTurn: boolean;
  tokensBefore: number;
  previousSummary?: string;
  fileOps: ReturnType<typeof createFileOps>;
  settings: CompactionSettings;
}>;

export type CompactionResult = Readonly<{
  summary: string;
  firstKeptEntryId: string;
  tokensBefore: number;
  usage: Usage;
  details: Readonly<{
    readFiles: readonly string[];
    modifiedFiles: readonly string[];
  }>;
}>;

/** A summary uses the stream failure diagnostic, never failed-turn provider prose. */
function failure(message: string): ShiitakeError {
  return new ShiitakeError("model", "rejected", message);
}

function combineUsage(first: Usage, second: Usage): Usage {
  const combined: Usage = {
    input: first.input + second.input,
    output: first.output + second.output,
    cacheRead: first.cacheRead + second.cacheRead,
    cacheWrite: first.cacheWrite + second.cacheWrite,
    totalTokens: first.totalTokens + second.totalTokens,
    cost: {
      input: first.cost.input + second.cost.input,
      output: first.cost.output + second.cost.output,
      cacheRead: first.cost.cacheRead + second.cost.cacheRead,
      cacheWrite: first.cost.cacheWrite + second.cost.cacheWrite,
      total: first.cost.total + second.cost.total,
    },
  };
  if (first.cacheWrite1h !== undefined || second.cacheWrite1h !== undefined)
    combined.cacheWrite1h =
      (first.cacheWrite1h ?? 0) + (second.cacheWrite1h ?? 0);
  if (first.reasoning !== undefined || second.reasoning !== undefined)
    combined.reasoning = (first.reasoning ?? 0) + (second.reasoning ?? 0);
  return combined;
}

function contextMessages(entries: readonly CompactionSourceEntry[]) {
  let latest: (CompactionSourceEntry & { kind: "compaction" }) | undefined;
  for (const entry of entries) {
    if (entry.kind === "compaction") latest = entry;
  }
  const latestCompaction = latest;
  const keptIndex =
    latestCompaction === undefined
      ? 0
      : Math.max(
          0,
          entries.findIndex(({ id }) => id === latestCompaction.head),
        );
  const messages = entries.flatMap((entry, index) =>
    entry.kind === "message" && index >= keptIndex ? [entry.message] : [],
  );
  if (latestCompaction === undefined) return messages;
  return [latestCompaction.model, ...messages];
}

function extractFileOperations(
  messages: readonly import("@fungi.computer/mule/effect").Message[],
  entries: readonly CompactionSourceEntry[],
  previousIndex: number,
) {
  const fileOps = createFileOps();
  const previous = entries[previousIndex];
  if (previous?.kind === "compaction" && previous.details !== undefined) {
    for (const file of previous.details.readFiles) fileOps.read.add(file);
    for (const file of previous.details.modifiedFiles) fileOps.edited.add(file);
  }
  for (const message of messages) extractFileOpsFromMessage(message, fileOps);
  return fileOps;
}

type CutClassification = Readonly<{
  isSplitTurn: boolean;
  turnStartIndex: number;
}>;

/**
 * Whether a result for one of `calls` follows `from` before the next assistant
 * message, so a user message there sits between a tool call and its result.
 */
function resultFollows(
  entries: readonly CompactionSourceEntry[],
  from: number,
  endIndex: number,
  calls: ReadonlySet<string>,
): boolean {
  for (let index = from; index < endIndex; index += 1) {
    const entry = entries[index];
    if (entry?.kind !== "message") continue;
    if (entry.message.role === "assistant") return false;
    if (
      entry.message.role === "toolResult" &&
      calls.has(entry.message.toolCallId)
    )
      return true;
  }
  return false;
}

/**
 * Pi Durable §8.7 rule 1: cut candidates are user and assistant messages.
 * Tool results and system messages never are, so a kept assistant message
 * keeps its tool results; a user message is not one while a result for a call
 * of the assistant before it still follows it.
 */
function cutPoints(
  entries: readonly CompactionSourceEntry[],
  startIndex: number,
  endIndex: number,
): readonly number[] {
  const points: number[] = [];
  let openCalls: ReadonlySet<string> = new Set();
  for (let index = startIndex; index < endIndex; index += 1) {
    const entry = entries[index];
    if (entry?.kind !== "message") continue;
    const message = entry.message;
    if (message.role === "assistant") {
      points.push(index);
      openCalls = new Set(
        message.content.flatMap((block) =>
          block.type === "toolCall" ? [block.id] : [],
        ),
      );
    } else if (
      message.role === "user" &&
      !resultFollows(entries, index + 1, endIndex, openCalls)
    )
      points.push(index);
  }
  return points;
}

/**
 * Pi Durable §8.7 rules 2-3: walk newest to oldest adding each message's
 * estimate; where the sum reaches `keepRecentTokens`, cut at the first
 * candidate at or after that entry, or the newest candidate when none
 * follows. Nothing is compacted while the sum never reaches it.
 */
function selectCutIndex(
  entries: readonly CompactionSourceEntry[],
  startIndex: number,
  endIndex: number,
  keepRecentTokens: number,
): number | undefined {
  const points = cutPoints(entries, startIndex, endIndex);
  let accumulated = 0;
  for (let index = endIndex - 1; index >= startIndex; index -= 1) {
    const entry = entries[index];
    if (entry?.kind !== "message") continue;
    accumulated += estimateMessageTokens(entry.message);
    if (accumulated >= keepRecentTokens)
      return points.find((candidate) => candidate >= index) ?? points.at(-1);
  }
  return undefined;
}

function classifyCut(
  entries: readonly CompactionSourceEntry[],
  startIndex: number,
  cut: number,
): CutClassification {
  const cutEntry = entries[cut];
  const startsTurn =
    cutEntry?.kind === "message" && cutEntry.message.role === "user";
  let turnStartIndex = -1;
  if (!startsTurn) {
    for (let index = cut; index >= startIndex; index -= 1) {
      const entry = entries[index];
      if (entry?.kind === "message" && entry.message.role === "user") {
        turnStartIndex = index;
        break;
      }
    }
  }
  return {
    isSplitTurn: !startsTurn && turnStartIndex >= 0,
    turnStartIndex,
  };
}

function findCutPoint(
  entries: readonly CompactionSourceEntry[],
  startIndex: number,
  endIndex: number,
  keepRecentTokens: number,
) {
  const cut = selectCutIndex(entries, startIndex, endIndex, keepRecentTokens);
  if (cut === undefined)
    return {
      firstKeptEntryIndex: startIndex,
      isSplitTurn: false,
      turnStartIndex: -1,
    };
  return { firstKeptEntryIndex: cut, ...classifyCut(entries, startIndex, cut) };
}

/** Mechanically retained Pi preparation, using only context-visible Woodstock entries. */
export function prepareCompaction(
  entries: readonly CompactionSourceEntry[],
  settings: CompactionSettings,
  selection?: Readonly<{
    head: string;
    prefixMessages: number;
    tokensBefore: number;
  }>,
): CompactionPreparation | undefined {
  const last = entries.at(-1);
  if (last?.kind === "compaction") return undefined;
  let previousSummary: string | undefined;
  let previousIndex = -1;
  let boundaryStart = 0;
  for (let index = entries.length - 1; index >= 0; index -= 1) {
    const entry = entries[index];
    if (entry?.kind === "compaction") {
      previousSummary = compactionSummaryText(entry.model);
      previousIndex = index;
      const kept = entries.findIndex(
        (candidate) => candidate.id === entry.head,
      );
      boundaryStart = kept >= 0 ? kept : index + 1;
      break;
    }
  }
  const visible = entries.flatMap((entry, index) =>
    entry.kind === "message" && index >= boundaryStart ? [entry] : [],
  );
  const tokensBefore =
    selection?.tokensBefore ??
    estimateContextTokens(contextMessages(entries)).tokens;
  const pinnedIndex =
    selection === undefined
      ? -1
      : visible.findIndex(({ id }) => id === selection.head);
  const cut =
    selection === undefined
      ? findCutPoint(visible, 0, visible.length, settings.keepRecentTokens)
      : {
          firstKeptEntryIndex: pinnedIndex,
          isSplitTurn: selection.prefixMessages > 0,
          turnStartIndex: pinnedIndex - selection.prefixMessages,
        };
  if (selection !== undefined && cut.turnStartIndex < 0) return undefined;
  const firstKept = visible[cut.firstKeptEntryIndex];
  if (firstKept?.kind !== "message") return undefined;
  const historyEnd = cut.isSplitTurn
    ? cut.turnStartIndex
    : cut.firstKeptEntryIndex;
  const messagesToSummarize = Object.freeze(
    visible.slice(0, historyEnd).map(({ message }) => message),
  );
  const turnPrefixMessages = Object.freeze(
    cut.isSplitTurn
      ? visible
          .slice(cut.turnStartIndex, cut.firstKeptEntryIndex)
          .map(({ message }) => message)
      : [],
  );
  if (messagesToSummarize.length === 0 && turnPrefixMessages.length === 0)
    return undefined;
  const fileOps = extractFileOperations(
    messagesToSummarize,
    entries,
    previousIndex,
  );
  for (const message of turnPrefixMessages)
    extractFileOpsFromMessage(message, fileOps);
  const base = {
    firstKeptEntryId: firstKept.id,
    messagesToSummarize,
    historyIds: visible.slice(0, historyEnd).map(({ id }) => id),
    turnPrefixMessages,
    isSplitTurn: cut.isSplitTurn,
    tokensBefore,
    fileOps,
    settings,
  };
  return previousSummary === undefined ? base : { ...base, previousSummary };
}

// Pi v0.84.4's compaction retry defaults; retryAssistantCall owns the retry policy.
const RETRY_POLICY: RetryPolicy = {
  enabled: true,
  maxRetries: 3,
  baseDelayMs: 2000,
};

async function completeSummarization(
  model: Model<Api>,
  context: Context,
  options: SimpleStreamOptions,
  streamFn: MuleStreamFunction | undefined,
  observe: SummaryObserver | undefined,
  ledger: SummaryLedger,
) {
  const input = normalizeContext(context);
  // Loaded with the first summary: it brings Pi's model code, which must stay
  // out of a Worker's startup.
  const { clampMaxTokensToContext } =
    await import("@earendil-works/pi-ai/api/simple-options");
  const requestOptions = {
    ...options,
    // The output Pi asks for: the model's own limit, or what the prompt leaves
    // of the window. A smaller one cuts off a thinking model, and that summary
    // is paid for and thrown away (Pi #9512).
    maxTokens: clampMaxTokensToContext(model, input, model.maxTokens),
    cacheRetention: "none" as const,
    sessionId: options.sessionId ?? uuidv7(),
  };
  let attempt = 0;
  return retryAssistantCall(
    async () => {
      await ledger.beforeRequest(requestOptions.signal);
      observe?.({ phase: "model_request", attempt: ++attempt });
      const stream = await (streamFn ?? streamModel)(
        model,
        input,
        requestOptions,
      );
      let first = true;
      for await (const event of stream) {
        if (first) {
          observe?.({ phase: "first_event", attempt });
          first = false;
        }
        // Pi owns result accumulation; no model content enters the observation.
        if (event.type === "done" || event.type === "error") break;
      }
      const response = await stream.result();
      ledger.answered(response);
      return response;
    },
    RETRY_POLICY,
    requestOptions.signal,
    {
      onRetryScheduled: (retry) =>
        observe?.({ phase: "retry", attempt: retry }),
    },
  );
}

function buildContext(promptText: string): Context {
  return {
    systemPrompt: SUMMARIZATION_SYSTEM_PROMPT,
    messages: [
      {
        role: "user",
        content: [{ type: "text", text: promptText }],
        timestamp: Date.now(),
      },
    ],
  };
}

type Messages = CompactionPreparation["messagesToSummarize"];

function historyPrompt(
  messages: Messages,
  previousSummary: string,
  maxMessageTokens: number,
  instructions: string | undefined,
): string {
  const hasPreviousSummary = previousSummary.length > 0;
  const basePrompt = hasPreviousSummary
    ? UPDATE_SUMMARIZATION_PROMPT
    : SUMMARIZATION_PROMPT;
  const focused =
    instructions === undefined
      ? basePrompt
      : `${basePrompt}\n\nAdditional focus: ${instructions}`;
  return `<conversation>\n${serializeConversation(messages, maxMessageTokens)}\n</conversation>\n\n${hasPreviousSummary ? `<previous-summary>\n${previousSummary}\n</previous-summary>\n\n` : ""}${focused}`;
}

function prefixPrompt(
  messages: Messages,
  previousSummary: string,
  maxMessageTokens: number,
  instructions: string | undefined,
): string {
  const earlier =
    previousSummary.length > 0
      ? `# Checkpoint of the messages before these\n${previousSummary}\n\n`
      : "";
  return `${earlier}# Conversation\n${serializeConversation(messages, maxMessageTokens)}\n\n# Instructions\n${TURN_PREFIX_SUMMARIZATION_PROMPT}${instructions === undefined ? "" : `\n\nAdditional focus: ${instructions}`}`;
}

/** The host's Vault redaction of one summary prompt, before any model sees it. */
export type RedactPrompt = (prompt: string) => Promise<string>;

/** The messages to summarize are themselves more than the model accepts. */
class SummaryInputTooLong extends Error {}

/** What the first `done` messages came to, already paid for. */
export type SummaryPart = Readonly<{
  done: number;
  /** The entry of the last of them; a turn prefix has none. */
  through?: string;
  summary: string;
  usage: Usage;
}>;

/** One shortening's stored state: what it has asked for and what it has. */
export type SummaryProgress = Readonly<{
  /** Requests that may have cost something for nothing, since the last shortening
   * that worked. */
  requests: number;
  history?: SummaryPart;
  prefix?: SummaryPart;
}>;

/** The stored progress this shortening goes on from, and where it is kept. */
export type SummaryJournal = Readonly<{
  /** `resumed`: its last counted request was already sent by an earlier pass. */
  start: SummaryProgress & Readonly<{ resumed: boolean }>;
  save: (progress: SummaryProgress) => Promise<void>;
  /** Why the model's door sent nothing for this answer, if it did not. */
  notSent: (response: AssistantMessage) => NotSentReason | undefined;
  /** Refused before it was sent, or by the supplier before any output. */
  free: (response: AssistantMessage) => boolean;
}>;

/**
 * Summary requests one message of the person may pay for in a row for nothing:
 * without a finished part, or for a summary that made the chat hardly shorter.
 * Restarts, retries and further shortenings of it share them.
 */
export const maxSummaryRequests = 3;
export const shorteningStoppedMessage = `This chat could not be shortened in ${String(maxSummaryRequests)} tries, so it stopped to save credit. Send a message to try again, or start a new chat.`;

/** The same moment while the message's own work goes on. */
export const goesOnUnshortenedMessage = `This chat could not be shortened in ${String(maxSummaryRequests)} tries. The Agent goes on, but answers cost more as the chat grows. Send a message to try again, or start a new chat.`;

/** Counts every request before it is sent, and takes it back if it was free. */
function summaryLedger(journal: SummaryJournal | undefined) {
  let progress: SummaryProgress = {
    requests: 1,
    ...journal?.start,
  };
  // The first request is counted by the selection row itself.
  let counted = journal?.start.resumed !== true;
  let unsaved = false;
  const save = async () => {
    unsaved = false;
    await journal?.save(progress);
  };
  return {
    finished: (kind: "history" | "prefix") => progress[kind],
    finish: (kind: "history" | "prefix", part: SummaryPart) => {
      // It was worth its cost; what failed before it still counts.
      const requests = Math.max(0, progress.requests - 1);
      progress = { ...progress, requests, [kind]: part };
    },
    beforeRequest: async (signal: AbortSignal | undefined) => {
      signal?.throwIfAborted();
      if (counted) {
        counted = false;
        return;
      }
      const spent = progress.requests >= maxSummaryRequests;
      if (!spent) progress = { ...progress, requests: progress.requests + 1 };
      await save();
      if (spent) throw new Error(shorteningStoppedMessage);
    },
    answered: (response: AssistantMessage) => {
      if (journal?.free(response) !== true) return;
      progress = { ...progress, requests: Math.max(0, progress.requests - 1) };
      unsaved = true;
    },
    notSent: (response: AssistantMessage) => journal?.notSent(response),
    /** Shortening ended without a result: keep what its last answer changed. */
    failed: async () => {
      if (unsaved) await save();
    },
  };
}

type SummaryLedger = ReturnType<typeof summaryLedger>;

/** The smallest a message is cut to before its refusal is final. */
const minMessageTokens = 2_000;

/**
 * Summarize in one request, or in several when that is too long: each part
 * continues from the summary before it. Without this, a chat that outgrew the
 * limit could never be shortened again. The first refusal, which costs
 * nothing, also cuts any message too long to fit by itself, so no part is paid
 * for and then lost to it.
 */
async function summarizeInParts(
  kind: "history" | "prefix",
  source: Readonly<{ messages: Messages; ids: readonly string[] }>,
  previousSummary: string,
  contextWindow: number,
  ledger: SummaryLedger,
  request: (
    messages: Messages,
    previousSummary: string,
    maxMessageTokens: number,
  ) => Promise<AssistantMessage>,
): Promise<Pick<SummaryPart, "summary" | "usage"> | undefined> {
  const { messages, ids } = source;
  let part = ledger.finished(kind);
  let take = messages.length;
  let maxMessageTokens = Number.POSITIVE_INFINITY;
  while ((part?.done ?? 0) < messages.length) {
    const from = part?.done ?? 0;
    const chosen = messages.slice(from, from + take);
    let response: AssistantMessage;
    try {
      response = await request(
        chosen,
        part?.summary ?? previousSummary,
        maxMessageTokens,
      );
    } catch (error) {
      if (!(error instanceof SummaryInputTooLong)) throw error;
      /** Cut longer messages shorter; false when none was long enough. */
      const cutTo = (tokens: number) => {
        const before = serializeConversation(chosen, maxMessageTokens);
        maxMessageTokens = Math.max(minMessageTokens, Math.floor(tokens));
        return serializeConversation(chosen, maxMessageTokens) !== before;
      };
      // A quarter of the window leaves room for the earlier summary.
      if (
        maxMessageTokens === Number.POSITIVE_INFINITY &&
        cutTo(contextWindow / 4)
      )
        continue;
      if (chosen.length > 1) take = Math.ceil(chosen.length / 2);
      else if (
        !cutTo(
          Math.min(
            maxMessageTokens,
            estimateTextTokens(serializeConversation(chosen)),
          ) / 2,
        )
      )
        throw error;
      continue;
    }
    const done = from + chosen.length;
    const through = ids[done - 1];
    const finished = {
      done,
      summary: contentText(response.content),
      usage:
        part === undefined
          ? response.usage
          : combineUsage(part.usage, response.usage),
    };
    part = through === undefined ? finished : { ...finished, through };
    ledger.finish(kind, part);
  }
  return part;
}

/** Each fits a notice. */
const noCreditMessages = {
  credit_on_hold:
    "This chat was not shortened, because calls that are still running hold your credit. Nothing was charged for it. Try again in a few minutes.",
  credit_short:
    "The credit that is left does not cover shortening this chat. Nothing was charged for it. Add credit, switch to a cheaper model, or start a new chat.",
  // No model is cheaper.
  credit_short_smallest:
    "The credit that is left does not cover shortening this chat. Nothing was charged for it. Add credit, or start a new chat.",
} satisfies Record<Exclude<NotSentReason, "refused">, string>;

async function summarize(
  model: Model<Api>,
  signal: AbortSignal | undefined,
  prompt: string,
  label: string,
  redact: RedactPrompt,
  streamFn: MuleStreamFunction | undefined,
  observe: SummaryObserver | undefined,
  ledger: SummaryLedger,
): Promise<AssistantMessage> {
  const options: SimpleStreamOptions = signal === undefined ? {} : { signal };
  const response = await completeSummarization(
    model,
    buildContext(await redact(prompt)),
    options,
    streamFn,
    observe,
    ledger,
  );
  const notSent = ledger.notSent(response);
  if (notSent !== undefined && notSent !== "refused")
    throw new Error(noCreditMessages[notSent]);
  const failureMessage = summaryFailure(response, label);
  if (failureMessage !== undefined)
    throw isContextOverflow(response)
      ? new SummaryInputTooLong(failureMessage)
      : new Error(failureMessage);
  return response;
}

function historySummary(
  preparation: CompactionPreparation,
  model: Model<Api>,
  signal: AbortSignal | undefined,
  instructions: string | undefined,
  redact: RedactPrompt,
  streamFn: MuleStreamFunction | undefined,
  observe: SummaryObserver | undefined,
  ledger: SummaryLedger,
) {
  return summarizeInParts(
    "history",
    { messages: preparation.messagesToSummarize, ids: preparation.historyIds },
    preparation.previousSummary ?? "",
    model.contextWindow,
    ledger,
    (messages, previousSummary, maxMessageTokens) =>
      summarize(
        model,
        signal,
        historyPrompt(
          messages,
          previousSummary,
          maxMessageTokens,
          instructions,
        ),
        "Summarization",
        redact,
        streamFn,
        observe,
        ledger,
      ),
  );
}

function prefixSummary(
  preparation: CompactionPreparation,
  model: Model<Api>,
  signal: AbortSignal | undefined,
  instructions: string | undefined,
  redact: RedactPrompt,
  streamFn: MuleStreamFunction | undefined,
  observe: SummaryObserver | undefined,
  ledger: SummaryLedger,
) {
  return summarizeInParts(
    "prefix",
    { messages: preparation.turnPrefixMessages, ids: [] },
    "",
    model.contextWindow,
    ledger,
    (messages, previousSummary, maxMessageTokens) =>
      summarize(
        model,
        signal,
        prefixPrompt(messages, previousSummary, maxMessageTokens, instructions),
        "Turn prefix summarization",
        redact,
        streamFn,
        observe,
        ledger,
      ),
  );
}

function composeCompactionResult(
  preparation: CompactionPreparation,
  historyResult: Pick<SummaryPart, "summary" | "usage"> | undefined,
  turnPrefixResult: Pick<SummaryPart, "summary" | "usage"> | undefined,
): CompactionResult {
  let summary: string;
  let usage: Usage;
  if (preparation.isSplitTurn) {
    if (turnPrefixResult === undefined)
      throw new Error("Split-turn compaction did not produce a prefix summary");
    // With no new history to summarize, the previous summary still stands.
    const historyText =
      historyResult === undefined
        ? (preparation.previousSummary ?? "No prior history.")
        : historyResult.summary;
    summary = `${historyText}\n\n---\n\n**Turn Context (split turn):**\n\n${turnPrefixResult.summary}`;
    usage =
      historyResult === undefined
        ? turnPrefixResult.usage
        : combineUsage(historyResult.usage, turnPrefixResult.usage);
  } else {
    if (historyResult === undefined)
      throw new Error("Compaction did not produce a history summary");
    summary = historyResult.summary;
    usage = historyResult.usage;
  }
  const files = computeFileLists(preparation.fileOps);
  return {
    summary:
      summary + formatFileOperations(files.readFiles, files.modifiedFiles),
    firstKeptEntryId: preparation.firstKeptEntryId,
    tokensBefore: preparation.tokensBefore,
    usage,
    details: files,
  };
}

async function compactPromise(
  preparation: CompactionPreparation,
  model: Model<Api>,
  signal: AbortSignal | undefined,
  instructions: string | undefined,
  redact: RedactPrompt,
  streamFn: MuleStreamFunction | undefined,
  observe: SummaryObserver | undefined,
  journal: SummaryJournal | undefined,
): Promise<CompactionResult> {
  const ledger = summaryLedger(journal);
  try {
    // Pi runs the two summaries one after the other: in order, and never two
    // concurrent calls against a single-concurrency provider (Pi #5536).
    const historyResult = await historySummary(
      preparation,
      model,
      signal,
      instructions,
      redact,
      streamFn,
      observe,
      ledger,
    );
    const turnPrefixResult =
      preparation.isSplitTurn && preparation.turnPrefixMessages.length > 0
        ? await prefixSummary(
            preparation,
            model,
            signal,
            instructions,
            redact,
            streamFn,
            observe,
            ledger,
          )
        : undefined;
    return composeCompactionResult(
      preparation,
      historyResult,
      turnPrefixResult,
    );
  } catch (error) {
    await ledger.failed();
    throw error;
  }
}

/** Run scope owns both the release budget and the incomplete-cleanup observation. */
export type CompactionCleanup = Readonly<{
  graceMs: number;
  onUndrained: Effect.Effect<void>;
}>;

/** Generate Pi's history and optional split-turn summaries, in order. */
export function compact(
  preparation: CompactionPreparation,
  model: Model<Api>,
  redact: RedactPrompt,
  streamFn?: MuleStreamFunction,
  /** A manual compaction's focus, appended to the history summary prompt. */
  instructions?: string,
  cleanup?: CompactionCleanup,
  observe?: SummaryObserver,
  journal?: SummaryJournal,
): Effect.Effect<CompactionResult, ShiitakeError> {
  return Effect.suspend(() => {
    let pending: Promise<CompactionResult> | undefined;
    return Effect.tryPromise({
      try: (effectSignal) => {
        const result = compactPromise(
          preparation,
          model,
          effectSignal,
          instructions,
          redact,
          streamFn,
          observe,
          journal,
        );
        pending = result;
        return result;
      },
      catch: (error) =>
        failure(error instanceof Error ? error.message : String(error)),
    }).pipe(
      Effect.onInterrupt(() => {
        const result = pending;
        if (result === undefined || cleanup === undefined) return Effect.void;
        // The summary's foreign Promise, not Effect interruption, proves drain.
        // Retain the run owner's one-second grace for an abort-aware producer.
        return Effect.promise(
          () =>
            new Promise<boolean>((resolve) => {
              const timer = setTimeout(() => {
                resolve(false);
              }, cleanup.graceMs);
              const settled = () => {
                clearTimeout(timer);
                resolve(true);
              };
              void result.then(settled, settled);
            }),
        ).pipe(
          Effect.flatMap((drained) =>
            drained ? Effect.void : cleanup.onUndrained,
          ),
        );
      }),
    );
  });
}

export function borrowedView(
  preparation: CompactionPreparation,
  result: CompactionResult,
  sessionId: string,
  contextRevision: string,
): BorrowedCompactionViewV0 {
  return {
    sessionId,
    messagesToSummarize: preparation.messagesToSummarize,
    turnPrefixMessages: preparation.turnPrefixMessages,
    result,
    contextRevision,
  };
}
