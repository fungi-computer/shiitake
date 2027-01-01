import type {
  MuleResume,
  MuleToolCheckpoint,
  ToolResultMessage,
} from "@fungi.computer/mule/effect";
import type { StoredSessionEntry } from "./session-entry.js";
import { leftPicturesOut } from "@fungi.computer/mule/effect";
import { isContextOverflow } from "@earendil-works/pi-ai/utils/overflow";
import type { StoredSessionRow } from "./session-store.js";

export type BackgroundCallEntry = Extract<
  StoredSessionEntry,
  { kind: "tool_outcome" }
>;

/** Derive continuation from facts, without introducing a second checkpoint store. */
export function recoverAssistantTurn(
  rows: readonly StoredSessionRow[],
): MuleResume | undefined {
  const assistant = [...rows]
    .reverse()
    .find(
      ({ entry }) =>
        entry.kind === "message" && entry.value.role === "assistant",
    );
  const retry = recoverModelRetry(rows, assistant);
  if (retry !== undefined) return retry;
  if (
    assistant?.entry.kind !== "message" ||
    assistant.entry.value.role !== "assistant"
  )
    return undefined;
  const after = rows.filter(({ sequence }) => sequence > assistant.sequence);
  // A later request was already dispatched. Resend that request from the
  // completed transcript, not the previous assistant turn.
  if (
    !hasFailedRetryDecision(rows) &&
    after.some(
      ({ entry }) =>
        entry.kind === "turn_started" ||
        // It follows the whole step and has yet to be read.
        entry.kind === "tool_late_result" ||
        (entry.kind === "compaction" && entry.data.resumesRun) ||
        (entry.kind === "live_retry" &&
          entry.event.type === "auto_retry_start"),
    )
  )
    return undefined;
  const toolResults: ToolResultMessage[] = after.flatMap(({ entry }) =>
    entry.kind === "message" && entry.value.role === "toolResult"
      ? [entry.value]
      : [],
  );
  const tools: MuleToolCheckpoint[] =
    assistant.entry.value.content.flatMap<MuleToolCheckpoint>((call) => {
      if (call.type !== "toolCall") return [];
      const outcome = [...after]
        .reverse()
        .find(
          ({ entry }) =>
            entry.kind === "tool_outcome" && entry.call.id === call.id,
        )?.entry;
      if (outcome?.kind === "tool_outcome")
        return [
          {
            call,
            state: "completed",
            result:
              outcome.data === undefined
                ? outcome.result
                : { ...outcome.result, data: outcome.data },
            continues: outcome.continues,
            message: toolResults.find(
              (result) => result.toolCallId === call.id,
            ),
          },
        ];
      const intent = [...after]
        .reverse()
        .find(
          ({ entry }) =>
            entry.kind === "tool_intent" && entry.call.id === call.id,
        )?.entry;
      return [
        intent?.kind === "tool_intent"
          ? { call, state: "started", replay: intent.replay }
          : { call, state: "pending" },
      ];
    });
  return { kind: "assistant", message: assistant.entry.value, tools };
}

/** The background calls these rows leave without a late result. */
export function unfinishedBackgroundCalls(
  rows: readonly StoredSessionRow[],
): readonly BackgroundCallEntry[] {
  const calls = new Map<string, BackgroundCallEntry>();
  for (const { entry } of rows) {
    if (entry.kind === "tool_outcome" && entry.continues === true)
      calls.set(entry.call.id, entry);
    if (entry.kind === "tool_late_result") calls.delete(entry.call.id);
  }
  return [...calls.values()];
}

type RetryResume = Extract<MuleResume, { kind: "retry" }>;

/** Only the same attempt's host-attested non-admission makes it ready again. */
function unsentModelAttempt(
  wait: StoredSessionRow | undefined,
  prompt: StoredSessionRow | undefined,
): RetryResume | undefined {
  if (
    wait?.entry.kind === "model_wait" &&
    prompt?.entry.kind === "model_prompt" &&
    wait.sequence > prompt.sequence &&
    wait.entry.turn.value === prompt.entry.turn.value &&
    wait.entry.attempt === prompt.entry.attempt
  )
    return { kind: "retry", phase: "ready", attempt: wait.entry.attempt - 1 };
  return undefined;
}

/** Read the attempt's state; a later retry ending still takes precedence. */
function readModelAttemptState(
  rows: readonly StoredSessionRow[],
): RetryResume | undefined {
  const reversed = [...rows].reverse();
  const retry = reversed.find(({ entry }) => entry.kind === "live_retry");
  const prompt = reversed.find(({ entry }) => entry.kind === "model_prompt");
  if (
    retry?.entry.kind === "live_retry" &&
    retry.entry.event.type === "auto_retry_end" &&
    (prompt === undefined || prompt.sequence < retry.sequence)
  )
    return undefined;
  const unsent = unsentModelAttempt(
    reversed.find(({ entry }) => entry.kind === "model_wait"),
    prompt,
  );
  if (unsent !== undefined) return unsent;
  if (retry?.entry.kind === "live_retry") {
    const event = retry.entry.event;
    if (
      event.type === "auto_retry_start" &&
      (prompt === undefined || prompt.sequence < retry.sequence)
    )
      return {
        kind: "retry",
        phase: "waiting",
        attempt: event.attempt,
        dueAt: event.dueAt,
      };
    if (event.type === "auto_retry_attempt")
      return { kind: "retry", phase: "dispatched", attempt: event.attempt };
  }
  if (prompt?.entry.kind === "model_prompt")
    return {
      kind: "retry",
      phase: "dispatched",
      attempt: prompt.entry.attempt - 1,
    };
  return undefined;
}

/** Recover only this transcript boundary, retaining its error and retry policy. */
function recoverModelRetry(
  rows: readonly StoredSessionRow[],
  assistant: StoredSessionRow | undefined,
): RetryResume | undefined {
  const boundary = Math.max(
    assistant?.sequence ?? 0,
    ...rows
      .filter(({ entry }) => entry.kind === "compaction")
      .map(({ sequence }) => sequence),
  );
  const after = rows.filter(({ sequence }) => sequence > boundary);
  let recovered = readModelAttemptState(after);
  if (recovered === undefined) return undefined;
  if (
    assistant?.entry.kind === "message" &&
    assistant.entry.value.role === "assistant" &&
    assistant.entry.value.stopReason === "error"
  )
    recovered = { ...recovered, message: assistant.entry.value };
  const scheduled = [...after]
    .reverse()
    .find(
      ({ entry }) =>
        entry.kind === "live_retry" && entry.event.type === "auto_retry_start",
    );
  if (
    scheduled?.entry.kind === "live_retry" &&
    scheduled.entry.event.type === "auto_retry_start"
  )
    recovered = {
      ...recovered,
      maxAttempts: scheduled.entry.event.maxAttempts,
    };
  return recovered;
}

/**
 * One visibility rule for model context and compaction, including recovered
 * runs. A failed answer is no context, except one that left refused pictures
 * out: no request carries it, but it keeps those pictures out of all of them.
 */
export function contextMessageIds(
  path: readonly StoredSessionRow[],
  activeWorkId?: string,
): ReadonlySet<string> {
  const terminalWork = new Set(
    path.flatMap(({ entry }) =>
      entry.kind === "run_terminal" ? [entry.workId] : [],
    ),
  );
  const messages = new Set<string>();
  const lastWorkAssistant = new Map<string, string>();
  for (const row of path) {
    const entry = row.entry;
    if (entry.kind === "message") {
      if (entry.value.role === "assistant") {
        if (leftPicturesOut(entry.value))
          lastWorkAssistant.delete(entry.workId);
        else lastWorkAssistant.set(entry.workId, row.id);
      }
      if (
        (terminalWork.has(entry.workId) || entry.workId === activeWorkId) &&
        (entry.value.role !== "assistant" ||
          (entry.value.stopReason !== "error" &&
            entry.value.stopReason !== "aborted") ||
          leftPicturesOut(entry.value))
      )
        messages.add(row.id);
    }
    if (
      entry.kind === "tool_late_result" &&
      (terminalWork.has(entry.workId) || entry.workId === activeWorkId)
    )
      messages.add(row.id);
    if (
      (entry.kind === "compaction" && entry.data.resumesRun) ||
      (entry.kind === "live_retry" && entry.event.type === "auto_retry_start")
    ) {
      const failed = lastWorkAssistant.get(entry.workId);
      if (failed !== undefined) messages.delete(failed);
    }
  }
  return messages;
}

/** An inert reopen cannot erase a failed retry decision; a new request can. */
function hasFailedRetryDecision(rows: readonly StoredSessionRow[]): boolean {
  const retry = [...rows]
    .reverse()
    .find(({ entry }) => entry.kind === "live_retry");
  return (
    retry?.entry.kind === "live_retry" &&
    retry.entry.event.type === "auto_retry_end" &&
    !retry.entry.event.success &&
    !rows.some(
      ({ sequence, entry }) =>
        sequence > retry.sequence &&
        (entry.kind === "model_prompt" ||
          (entry.kind === "compaction" && entry.data.resumesRun)),
    )
  );
}

/** An ending a restart settles as it was recorded, without opening the run again. */
export type RecordedEnding = Readonly<{
  kind: "completed" | "failed" | "cancelled";
  /** Why a failed run ended. */
  reason?: string;
}>;

/**
 * How this work already ended, when nothing but its settlement is missing.
 * Undefined while the run itself still goes on: an answer cut at a length
 * limit and a chat the model refused as too long are first shortened.
 */
export function recordedEnding(
  rows: readonly StoredSessionRow[],
): RecordedEnding | undefined {
  const reversed = [...rows].reverse();
  const terminal = reversed.find(({ entry }) => entry.kind === "run_terminal");
  const latest = reversed.find(
    ({ entry }) => entry.kind === "message" && entry.value.role === "assistant",
  )?.entry;
  const answer =
    latest?.kind === "message" && latest.value.role === "assistant"
      ? latest.value
      : undefined;
  // Exhaustion may have no assistant at all (the first request never returned).
  // An error or aborted response still follows ordinary assistant recovery.
  const retryFailure =
    hasFailedRetryDecision(rows) &&
    answer?.stopReason !== "error" &&
    answer?.stopReason !== "aborted"
      ? ({ kind: "failed" } as const)
      : undefined;
  if (terminal?.entry.kind !== "run_terminal") return retryFailure;
  if (
    rows.some(
      ({ sequence, entry }) =>
        sequence > terminal.sequence &&
        (entry.kind === "run_started" ||
          (entry.kind === "compaction" && entry.data.resumesRun)),
    )
  )
    return retryFailure;
  const { outcome, diagnostic } = terminal.entry;
  if (outcome === "cancelled") return { kind: "cancelled" };
  if (outcome === "completed")
    return answer?.stopReason === "length" ? undefined : { kind: "completed" };
  const turn = reversed.find(({ entry }) => entry.kind === "turn_started");
  const assistant = reversed.find(
    ({ sequence, entry }) =>
      entry.kind === "message" &&
      entry.value.role === "assistant" &&
      sequence > (turn?.sequence ?? 0),
  );
  if (
    assistant?.entry.kind === "message" &&
    assistant.entry.value.role === "assistant" &&
    isContextOverflow(assistant.entry.value) &&
    !rows.some(
      ({ sequence, entry }) =>
        sequence > assistant.sequence &&
        entry.kind === "live_retry" &&
        entry.event.type === "auto_retry_start",
    )
  )
    return undefined;
  return diagnostic === undefined
    ? { kind: "failed" }
    : { kind: "failed", reason: diagnostic };
}
