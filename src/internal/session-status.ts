import type { WatchdogQueueHead } from "@fungi.computer/watchdog/effect";

import type {
  AgentRunningWork,
  SessionActivity,
  SessionProgress,
  SessionToolOutput,
} from "@fungi.computer/session-wire";
import type { SqliteOwner } from "./contracts.js";
import {
  readProcessProgressForWork,
  readProcessToolOutputForWork,
  readProcessCompaction,
  readLatestLiveRetryForWork,
  readActiveToolForWork,
  readLastModelChoiceSequence,
  readSessionAttention,
  hasProcessTextForWork,
} from "./woodstock/index.js";

/** Activity facts plus an explicit, on-demand bounded progress read. */
export type ObservedActivity = Readonly<{
  facts: SessionActivity;
  readProgress: () => SessionProgress | null;
  toolOutput: readonly SessionToolOutput[];
}>;

/** Project only the occupying Session's activity, without disclosing its data. */
export function readSessionPhase(
  owner: SqliteOwner,
  sessionId: string,
  head: WatchdogQueueHead,
): AgentRunningWork["phase"] {
  const { facts } = readSessionActivity(owner, sessionId, head, null);
  if (facts.cancellationRequested) return "cancelling";
  if (
    readSessionAttention(owner, sessionId).some(
      (item) => item.inbox !== false && item.waitingOn === undefined,
    )
  )
    return "waiting_on_you";
  if (facts.compaction !== null || facts.retry !== null) return "thinking";
  if (facts.activeTool !== null) return "running_tool";
  if (
    head.state === "running" &&
    hasProcessTextForWork(owner, sessionId, head.jobId)
  )
    return "streaming";
  return "thinking";
}

/** Join Watchdog authority with Woodstock facts and process-local progress. */
export function readSessionActivity(
  owner: SqliteOwner,
  sessionId: string,
  head: WatchdogQueueHead,
  runningWork: AgentRunningWork | null,
  previous?: SessionActivity,
): ObservedActivity {
  // Only progress-only callers supply prior facts. Keep Watchdog authority
  // fresh, and discard stored facts if occupancy or cancellation changed.
  const stored =
    head.state === "running" &&
    previous?.queue.state === "running" &&
    previous.queue.commandId === head.jobId &&
    previous.cancellationRequested === head.cancellationRequested
      ? previous
      : undefined;
  const lastModelChoiceSequence =
    stored === undefined
      ? readLastModelChoiceSequence(owner, sessionId)
      : stored.lastModelChoiceSequence;
  if (head.state === "idle")
    return {
      facts: {
        queue: { state: "idle" },
        cancellationRequested: false,
        retry: null,
        activeTool: null,
        lastModelChoiceSequence,
        compaction: null,
      },
      readProgress: () => null,
      toolOutput: [],
    };
  if (head.state === "queued")
    // The queue job id is the admitted command id: the one identity a person
    // may cancel while this Session's work waits for the Agent.
    return {
      facts: {
        queue: { state: "queued", commandId: head.jobId, runningWork },
        cancellationRequested: head.cancellationRequested,
        retry: null,
        activeTool: null,
        lastModelChoiceSequence,
        compaction: null,
      },
      readProgress: () => null,
      toolOutput: [],
    };

  const latestRetry =
    stored === undefined
      ? readLatestLiveRetryForWork(owner, sessionId, head.jobId)
      : undefined;
  const retry =
    stored !== undefined
      ? stored.retry
      : latestRetry?.event.type === "auto_retry_start"
        ? {
            attempt: latestRetry.event.attempt,
            maxAttempts: latestRetry.event.maxAttempts,
            delayMs: latestRetry.event.delayMs,
            errorMessage: latestRetry.event.errorMessage,
            scheduledAt: latestRetry.timestamp,
            ...(latestRetry.event.longestWaitMs !== undefined && {
              longestWaitMs: latestRetry.event.longestWaitMs,
            }),
          }
        : null;
  return {
    facts: {
      queue: { state: "running", commandId: head.jobId },
      cancellationRequested: head.cancellationRequested,
      retry,
      activeTool:
        stored === undefined
          ? (readActiveToolForWork(owner, sessionId, head.jobId) ?? null)
          : stored.activeTool,
      lastModelChoiceSequence,
      compaction: readProcessCompaction(owner, sessionId),
    },
    // Only baselines need a flattened bounded tail. Live subscribers read
    // appends directly and must not materialize it on every token.
    readProgress: () =>
      readProcessProgressForWork(owner, sessionId, head.jobId),
    toolOutput: readProcessToolOutputForWork(owner, sessionId, head.jobId),
  };
}
