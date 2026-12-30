import type { HostMetaOptions } from "@fungi.computer/session-wire/host-meta";
import {
  type SettleReason,
  TurnObservation,
  type TurnObserver,
} from "./turn-observation.js";
import {
  agentJobFromInput,
  decodeAgentJob,
  type BirdDogEffect,
} from "@fungi.computer/bird-dog/effect";
import type {
  BirdDogDelegator,
  BirdDogSettlement,
} from "@fungi.computer/bird-dog";
import type { WatchdogSettledJob } from "@fungi.computer/watchdog";
import { pruneSettledJobs } from "@fungi.computer/watchdog";
import type {
  WatchdogRuntimeEffect,
  WatchdogSettledRecord,
} from "@fungi.computer/watchdog/effect";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Schema from "effect/Schema";

import { agentTurnRecovery } from "./accepted-run-executor.js";
import {
  ReplyFanOutError,
  settledFailureSentence,
} from "./run-failure-reason.js";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import type { SettledRunV0 } from "../extensions.js";
import { ExtensionId } from "@fungi.computer/session-wire/extension-contract";
import type { SqliteOwner } from "./contracts.js";
import {
  coreConsumer,
  reportConsumer,
  type ExtensionRuntime,
} from "./extension-runtime.js";
import { publishOwnerObservation } from "./observation-kernel.js";
import {
  advanceCursor,
  readCursor,
  readMinimumSettledCursor,
  readExtensionAdmissionOrigin,
  readSettledRunFacts,
  readSettlementContent,
  readSettlementStretchContent,
  readSettlementDiagnostic,
  readSessionDelegator,
  readSettlementMeta,
  readWaitingOn,
  readWaitingOnSender,
  readWorksSentBy,
  type WaitingOnYou,
  recordWorkSettlement,
  PermanentSettlementError,
  type SettlementFault,
  settlementSessionState,
  sessionWorkUnsettled,
  settleControls,
  restartedTooOften,
  forgetRunStarts,
  forgetRunCalls,
} from "./woodstock/index.js";

const pageSize = 64;

function runtimeFailure(message: string, cause?: unknown): ShiitakeError {
  return new ShiitakeError("runtime", "rejected", message, undefined, cause);
}

/** A store read that keeps the owner's own typed failure. */
function storeRead<A>(
  read: () => A,
  unavailable: string,
): Effect.Effect<A, ShiitakeError> {
  return Effect.try({
    try: read,
    catch: (cause) =>
      cause instanceof ShiitakeError
        ? cause
        : runtimeFailure(unavailable, cause),
  });
}

/** Run one settlement step; a fault no retry can change is kept, not thrown. */
function unlessPermanent(
  faults: SettlementFault[],
  step: Effect.Effect<void, ShiitakeError>,
): Effect.Effect<boolean, ShiitakeError> {
  return step.pipe(
    Effect.as(true),
    Effect.catch((error) =>
      error instanceof PermanentSettlementError
        ? Effect.sync(() => {
            faults.push(error.fault);
            return false;
          })
        : Effect.fail(error),
    ),
  );
}

/** BirdDog's settlement facts for one settled job, without its correspondents. */
function settlementFacts(
  store: SqliteOwner,
  job: WatchdogSettledJob,
  /** The open items this settlement names as waiting on its recipient. */
  waitingOnYou: Effect.Effect<readonly WaitingOnYou[], ShiitakeError>,
): Effect.Effect<BirdDogSettlement, ShiitakeError> {
  return Effect.gen(function* () {
    const payload = yield* decodeJob(job);
    const content =
      job.outcome === "cancelled"
        ? ""
        : yield* readSettlementContent(store, payload.work);
    const meta = yield* readSettlementMeta(store, payload.work, job.outcome);
    const diagnostic =
      job.outcome === "completed" || job.outcome === "cancelled"
        ? undefined
        : yield* readSettlementDiagnostic(store, payload.work);
    let settled: BirdDogSettlement = { job, content };
    if (diagnostic !== undefined) settled = { ...settled, diagnostic };
    // A cancelled run names nothing; what it left open is the canceller's to see.
    const waiting = job.outcome === "cancelled" ? [] : yield* waitingOnYou;
    if (waiting.length > 0) settled = { ...settled, waitingOnYou: waiting };
    return meta === undefined ? settled : { ...settled, meta };
  });
}

function decodeJob(job: Parameters<typeof decodeAgentJob>[0]) {
  return Effect.try({
    try: () => decodeAgentJob(job),
    catch: (cause) =>
      new PermanentSettlementError(
        "work_payload_invalid",
        "Agent work payload is invalid",
        "runtime",
        "rejected",
        cause,
      ),
  });
}

/** Core has already given up, by name, on a payload nobody can decode. */
function readableJob(job: WatchdogSettledJob): boolean {
  return Exit.isSuccess(Effect.runSyncExit(decodeJob(job)));
}

function fanOut(
  mailRoom: BirdDogEffect,
  settled: BirdDogSettlement,
): Effect.Effect<void, ShiitakeError> {
  return mailRoom.fanOut(settled).pipe(
    Effect.mapError((error) =>
      // A mail room that names no step failed while staging.
      error.cause instanceof ReplyFanOutError
        ? error.cause
        : new ReplyFanOutError("reply_staging_unavailable", error),
    ),
  );
}

/** Reply to the delegating mail that admitted this work, if it asked for one. */
function replyToMail(
  store: SqliteOwner,
  mailRoom: BirdDogEffect | undefined,
  job: WatchdogSettledJob,
): Effect.Effect<void, ShiitakeError> {
  if (mailRoom === undefined) return Effect.void;
  return Effect.gen(function* () {
    const payload = yield* decodeJob(job);
    if ((payload.mail?.replyTo.length ?? 0) === 0) return;
    // The reply goes to the mail's sender: name what waits on that sender.
    const waiting = storeRead(
      () =>
        readWaitingOnSender(
          store,
          payload.work.sessionId,
          payload.work.commandFactId,
        ),
      "Session attention is unavailable",
    );
    yield* fanOut(mailRoom, yield* settlementFacts(store, job, waiting));
  });
}

/**
 * Report work no delegating mail answered to the Session's delegator of
 * record. It runs after the extensions have seen the settlement, so a goal
 * or loop that admitted the next turn keeps the Session busy and the stretch
 * of turns reports once, when the Session finally rests. Another Agent's
 * original mail is that Agent's correspondence and never reported here. A
 * Session no mail delegated reports to the Agent that made this one, as a
 * report on that Agent's latest mail to this Session.
 */
function reportToDelegator(
  store: SqliteOwner,
  watchdog: WatchdogRuntimeEffect,
  mailRoom: BirdDogEffect | undefined,
  job: WatchdogSettledJob,
  createdBy: string | undefined,
): Effect.Effect<void, ShiitakeError> {
  if (mailRoom === undefined) return Effect.void;
  return Effect.gen(function* () {
    const payload = yield* decodeJob(job);
    const mail = payload.mail;
    if (mail !== undefined && mail.replyTo.length > 0) return;
    const head = yield* watchdog
      .readQueueHead(job.queue)
      .pipe(
        Effect.mapError(() =>
          runtimeFailure("Session queue head is unavailable"),
        ),
      );
    if (head.state !== "idle") return;
    const recorded = yield* storeRead(
      () => readSessionDelegator(store, payload.work.sessionId),
      "Session delegator is unavailable",
    );
    const delegator =
      recorded ??
      (yield* makerDelegator(
        store,
        watchdog,
        payload.work.sessionId,
        createdBy,
      ));
    if (delegator === undefined) return;
    const from = mail?.reply === undefined ? mail?.from : undefined;
    const anotherAgentsMail =
      from !== undefined &&
      !(
        from.kind === "agent" &&
        delegator.replyTo.some(({ agentId }) => agentId === from.agentId)
      );
    if (anotherAgentsMail) return;
    // The report goes to the delegator: name what waits on it.
    const waiting = storeRead(
      () => readWaitingOn(store, payload.work.sessionId, delegator.replyTo),
      "Session attention is unavailable",
    );
    const settled = yield* settlementFacts(store, job, waiting);
    const content =
      job.outcome === "cancelled"
        ? ""
        : yield* readSettlementStretchContent(store, payload.work);
    yield* fanOut(mailRoom, { ...settled, content, delegator });
  });
}

/** How many of the maker's latest works a report looks through for its mail. */
const makerMailSearch = 16;

/**
 * The maker's latest mail into this Session, as a delegator: the report then
 * answers mail the maker itself sent, which its host can authenticate. Work
 * its own Session continued carries no mail and is skipped.
 */
function makerDelegator(
  store: SqliteOwner,
  watchdog: WatchdogRuntimeEffect,
  sessionId: string,
  createdBy: string | undefined,
): Effect.Effect<BirdDogDelegator | undefined, ShiitakeError> {
  if (createdBy === undefined) return Effect.succeed(undefined);
  return Effect.gen(function* () {
    const works = yield* storeRead(
      () => readWorksSentBy(store, sessionId, createdBy, makerMailSearch),
      "Session senders are unavailable",
    );
    for (const workId of works) {
      const read = yield* watchdog
        .read(workId)
        .pipe(
          Effect.mapError(() => runtimeFailure("Agent work is unavailable")),
        );
      if (read.status !== "found") continue;
      const mail = (yield* decodeJob(read.job)).mail;
      if (
        mail?.from.kind === "agent" &&
        mail.from.agentId === createdBy &&
        mail.reply === undefined &&
        mail.replyTo.length > 0
      )
        return {
          key: mail.key,
          agentId: mail.to.agentId,
          replyTo: mail.replyTo,
        };
    }
    return undefined;
  });
}

/**
 * The `core-report` settled consumer: after the extensions' turn, report each
 * Session's last settled job in the page, one record at a time.
 */
function reportSettled(
  store: SqliteOwner,
  watchdog: WatchdogRuntimeEffect,
  mailRoom: BirdDogEffect | undefined,
  records: readonly WatchdogSettledRecord[],
  createdBy: string | undefined,
): Effect.Effect<void, ShiitakeError> {
  return Effect.forEach(
    records,
    (record, index) =>
      Effect.gen(function* () {
        const later = records
          .slice(index + 1)
          .some(({ job }) => job.queue === record.job.queue);
        const faults: SettlementFault[] = [];
        if (!later)
          yield* unlessPermanent(
            faults,
            Effect.gen(function* () {
              const state = yield* settledSessionState(store, record.job);
              if (state === "open")
                yield* reportToDelegator(
                  store,
                  watchdog,
                  mailRoom,
                  record.job,
                  createdBy,
                );
            }),
          );
        if (faults[0] !== undefined)
          yield* Effect.logWarning("shiitake_report_abandoned").pipe(
            Effect.annotateLogs({
              workId: record.job.jobId,
              reason: faults[0],
            }),
          );
        yield* Effect.try({
          try: () => {
            forgetRunStarts(store, record.job.queue, record.job.jobId);
            forgetRunCalls(store, record.job.queue, record.job.jobId);
            advanceCursor(store, reportConsumer, record.sequence);
          },
          catch: () => runtimeFailure("Settled cursor is unavailable"),
        });
      }),
    { discard: true },
  );
}

/** The Watchdog's own ending of a run that used all its restarts, in words. */
const jobDiagnostic = (job: WatchdogSettledJob) =>
  job.outcome === "interrupted" && job.recovery !== undefined
    ? restartedTooOften
    : job.failureReason;

function repairWorkSettlement(
  store: SqliteOwner,
  job: WatchdogSettledJob,
): Effect.Effect<void, ShiitakeError> {
  const outcome = job.outcome;
  if (
    outcome !== "interrupted" &&
    outcome !== "cancelled" &&
    outcome !== "failed"
  )
    return Effect.void;
  return Effect.gen(function* () {
    const payload = yield* decodeJob(job);
    yield* recordWorkSettlement(store, {
      sessionId: payload.work.sessionId,
      commandFactId: payload.work.commandFactId,
      workId: job.jobId,
      outcome,
      diagnostic: jobDiagnostic(job),
    });
  });
}

function settleTargetedControls(
  store: SqliteOwner,
  watchdog: WatchdogRuntimeEffect,
  job: WatchdogSettledJob,
  hostMeta: HostMetaOptions | undefined,
): Effect.Effect<void, ShiitakeError> {
  return Effect.gen(function* () {
    const payload = yield* decodeJob(job);
    const outcome =
      job.outcome === "outcome_unknown" ? "interrupted" : job.outcome;
    yield* settleControls(store, {
      sessionId: payload.work.sessionId,
      parentWorkId: job.jobId,
      hostMeta,
      outcome,
      diagnostic: jobDiagnostic(job),
      enqueue: (work) => {
        // This repair may have queued it before the host stopped, perhaps
        // under an older restart limit; the queued job stands.
        if (watchdog.transactional.readJob(work.jobId) !== undefined) return;
        watchdog.transactional.enqueueAcceptedJob(
          agentJobFromInput({
            work: { ...work, recovery: agentTurnRecovery },
            delivery: work.delivery,
          }),
        );
      },
    });
  });
}

/** Whether the settled work's Session can still record anything. */
function settledSessionState(
  store: SqliteOwner,
  job: WatchdogSettledJob,
): Effect.Effect<ReturnType<typeof settlementSessionState>, ShiitakeError> {
  return Effect.gen(function* () {
    const payload = yield* decodeJob(job);
    return yield* storeRead(
      () => settlementSessionState(store, payload.work.sessionId),
      "Session lineage state is unavailable",
    );
  });
}

/** Run one owner read, answering `unreadable` when no retry could read it. */
function readOr<A>(
  read: () => A,
  unreadable: Effect.Effect<A, ShiitakeError>,
): Effect.Effect<A, ShiitakeError> {
  return storeRead(read, "Settled run facts are unavailable").pipe(
    Effect.catchIf(
      (error) => error instanceof PermanentSettlementError,
      () => unreadable,
    ),
  );
}

/**
 * What core can still say about one ended run when its Session cannot be
 * read: no terminal and no tool calls, and the admission origin only while
 * the admission itself survives.
 */
function runFacts(
  store: SqliteOwner,
  job: WatchdogSettledJob,
): Effect.Effect<ReturnType<typeof readSettledRunFacts>, ShiitakeError> {
  return Effect.gen(function* () {
    const { work } = yield* decodeJob(job);
    const nothing = Object.freeze({
      terminal: "missing" as const,
      toolCalls: 0,
      refusedForCredit: false,
      asksPerson: false,
      origin: null,
    });
    const unread = readOr<ReturnType<typeof readSettledRunFacts>>(
      () => ({
        ...nothing,
        origin: readExtensionAdmissionOrigin(
          store,
          work.sessionId,
          work.commandFactId,
          job.jobId,
        ),
      }),
      Effect.succeed(nothing),
    );
    const state = yield* settledSessionState(store, job);
    if (state === "session_missing") return nothing;
    if (state === "session_refused") return yield* unread;
    return yield* readOr(
      () =>
        readSettledRunFacts(
          store,
          work.sessionId,
          work.commandFactId,
          job.jobId,
        ),
      unread,
    );
  });
}

/** Join one core-processed settled record with its exact Woodstock facts. */
function settledRun(
  record: WatchdogSettledRecord,
  facts: ReturnType<typeof readSettledRunFacts>,
): SettledRunV0 {
  const payload = decodeAgentJob(record.job);
  const settled = {
    sequence: record.sequence,
    sessionId: payload.work.sessionId,
    workId: record.job.jobId,
    outcome: record.job.outcome,
    terminal: facts.terminal,
    toolCalls: facts.toolCalls,
    refusedForCredit: facts.refusedForCredit,
    asksPerson: facts.asksPerson,
    origin:
      facts.origin === null
        ? null
        : Object.freeze({
            extensionId: Schema.decodeUnknownSync(ExtensionId)(
              facts.origin.extensionId,
            ),
            correlation: facts.origin.correlation,
          }),
  };
  return Object.freeze(
    record.job.outcome === "failed"
      ? {
          ...settled,
          failureReason: settledFailureSentence(
            record.job.failureReason,
            record.job.jobId,
          ),
        }
      : settled,
  );
}

const unrecordedEnding = "This turn's ending could not be recorded.";

/**
 * Close work whose settlement can never be recorded: end it as failed where
 * its Session still takes that, and tell a delegator that waits on it.
 */
function closeUnrecordable(
  store: SqliteOwner,
  mailRoom: BirdDogEffect | undefined,
  job: WatchdogSettledJob,
  replied: boolean,
): Effect.Effect<void, ShiitakeError> {
  return Effect.gen(function* () {
    const faults: SettlementFault[] = [];
    const payload = yield* decodeJob(job);
    const { sessionId, commandFactId } = payload.work;
    yield* unlessPermanent(
      faults,
      Effect.gen(function* () {
        // A recorded ending stands: never settle the same work twice.
        const unsettled = yield* storeRead(
          () => sessionWorkUnsettled(store, sessionId, job.jobId),
          "Session work state is unavailable",
        );
        if (unsettled)
          yield* recordWorkSettlement(store, {
            sessionId,
            commandFactId,
            workId: job.jobId,
            outcome: "failed",
            diagnostic: unrecordedEnding,
          });
      }),
    );
    if (!replied) yield* replyWithoutSession(mailRoom, job);
  });
}

/** Answer delegating mail from Watchdog's facts alone. */
function replyWithoutSession(
  mailRoom: BirdDogEffect | undefined,
  job: WatchdogSettledJob,
): Effect.Effect<void, ShiitakeError> {
  if (mailRoom === undefined) return Effect.void;
  return Effect.gen(function* () {
    const payload = yield* decodeJob(job);
    if ((payload.mail?.replyTo.length ?? 0) === 0) return;
    yield* fanOut(mailRoom, {
      job: job.outcome === "completed" ? { ...job, outcome: "failed" } : job,
      content: "",
      diagnostic: jobDiagnostic(job) ?? unrecordedEnding,
    });
  });
}

/**
 * Record one ended run: repair terminals, settle targeted controls and fan out
 * mail. A transient failure fails the whole record for a later pass; a
 * permanent one closes it and names why.
 */
function settleRecord(
  store: SqliteOwner,
  watchdog: WatchdogRuntimeEffect,
  mailRoom: BirdDogEffect | undefined,
  job: WatchdogSettledJob,
  hostMeta: HostMetaOptions | undefined,
): Effect.Effect<SettleReason, ShiitakeError> {
  return Effect.gen(function* () {
    const faults: SettlementFault[] = [];
    const state = yield* settledSessionState(store, job).pipe(
      Effect.catchIf(
        (error) => error instanceof PermanentSettlementError,
        (error) =>
          Effect.sync(() => {
            faults.push(error.fault);
            return "open" as const;
          }),
      ),
    );
    if (state !== "open") {
      // Nothing can be recorded in a refused or deleted Session: the
      // Watchdog settlement is the whole terminal. A deleted one can no
      // longer answer its delegator, so Watchdog's facts do.
      if (state === "session_missing")
        yield* unlessPermanent(faults, replyWithoutSession(mailRoom, job));
      return state;
    }
    yield* unlessPermanent(faults, repairWorkSettlement(store, job));
    yield* unlessPermanent(
      faults,
      settleTargetedControls(store, watchdog, job, hostMeta),
    );
    const replied = yield* unlessPermanent(
      faults,
      replyToMail(store, mailRoom, job),
    );
    const fault = faults[0];
    if (fault === undefined) return "recorded";
    yield* unlessPermanent(
      faults,
      closeUnrecordable(store, mailRoom, job, replied),
    );
    return fault;
  });
}

/**
 * The `core` settled consumer: publish the idle owner observation, record the
 * ending, then advance the durable core cursor, one record at a time. Every
 * step is idempotent, so a crash before the cursor advance repeats work
 * without duplicating a reply.
 */
function settleCore(
  store: SqliteOwner,
  watchdog: WatchdogRuntimeEffect,
  mailRoom: BirdDogEffect | undefined,
  records: readonly WatchdogSettledRecord[],
  observeTurn: TurnObserver | undefined,
  observations: Map<string, TurnObservation>,
  hostMeta: HostMetaOptions | undefined,
): Effect.Effect<void, ShiitakeError> {
  return Effect.forEach(
    records,
    (record) =>
      Effect.gen(function* () {
        // Watchdog has durably settled the work: its queue head is idle now.
        // Announce that before any Session repair, so a repair failure cannot
        // leave live watchers reporting the finished run as active. A replay
        // after a crash repeats the same announcement.
        publishOwnerObservation(store, record.job.queue);
        const userStop =
          observeTurn !== undefined && record.job.outcome === "cancelled"
            ? yield* watchdog.read(record.job.jobId).pipe(
                Effect.map(
                  (read) =>
                    read.status === "found" &&
                    read.cancellation.status === "present",
                ),
                Effect.orElseSucceed(() => false),
              )
            : false;
        const observe = (reason: SettleReason) =>
          Effect.sync(() => {
            if (!observeTurn) return;
            const facts =
              observations.get(record.job.jobId) ?? new TurnObservation(true);
            observations.set(record.job.jobId, facts);
            observeTurn({
              ...facts.settlement(record.job, reason, userStop),
              sessionId: record.job.queue,
              workId: record.job.jobId,
              phase: "settle",
              outcome: record.job.outcome,
              reason,
            });
          });
        const reason = yield* settleRecord(
          store,
          watchdog,
          mailRoom,
          record.job,
          hostMeta,
        ).pipe(Effect.tapError(() => observe("retrying")));
        yield* observe(reason);
        yield* Effect.try({
          try: () => {
            advanceCursor(store, coreConsumer, record.sequence);
            observations.delete(record.job.jobId);
          },
          catch: () => runtimeFailure("Settled cursor is unavailable"),
        });
        // Said once: the advanced cursor never offers this record again.
        if (reason !== "recorded")
          yield* Effect.logWarning("shiitake_settlement_unrecorded").pipe(
            Effect.annotateLogs({ workId: record.job.jobId, reason }),
          );
      }),
    { discard: true },
  );
}

/**
 * One reconcile tick. Each step is its own Exit boundary: a failed extension
 * stops only itself. Delivery progresses through Watchdog. Only a core failure fails the
 * tick, so the host backs off only for core.
 */
export function reconcileRuntime(
  input: Readonly<{
    watchdog: WatchdogRuntimeEffect;
    store: SqliteOwner;
    observeTurn?: TurnObserver | undefined;
    observations?: Map<string, TurnObservation> | undefined;
    hostMeta?: HostMetaOptions | undefined;
    /** The `createdBy` on this Agent's own record, when another Agent made it. */
    createdBy?: string | undefined;
    mailRoom: BirdDogEffect | undefined;
    extensions: ExtensionRuntime;
    requestWake: Effect.Effect<void, ShiitakeError>;
  }>,
): Effect.Effect<void, ShiitakeError> {
  const observations = input.observations ?? new Map<string, TurnObservation>();
  return Effect.gen(function* () {
    const result = yield* input.watchdog.tick();
    if (result.status === "stopped") return;
    if (result.status === "busy")
      return yield* Effect.fail(
        runtimeFailure("Runtime reconciliation is already active"),
      );
    const coreCursor = yield* Effect.try({
      try: () => readCursor(input.store, coreConsumer) ?? 0,
      catch: () => runtimeFailure("Settled cursor is unavailable"),
    });
    const storedReportCursor = yield* Effect.try({
      try: () => readCursor(input.store, reportConsumer),
      catch: () => runtimeFailure("Settled cursor is unavailable"),
    });
    // Keep reporting's existing bootstrap semantics separate from retention.
    // An absent report cursor cannot authorize deletion of historical rows.
    const reportCursor = storedReportCursor ?? coreCursor;
    const consumers = input.extensions.settledConsumers();
    const after = Math.min(
      coreCursor,
      reportCursor,
      ...consumers.map(({ cursor }) => cursor),
    );
    const retentionThrough = yield* Effect.try({
      try: () =>
        Math.min(
          after,
          storedReportCursor ?? 0,
          readMinimumSettledCursor(input.store),
        ),
      catch: () => runtimeFailure("Settled cursor is unavailable"),
    });
    if (retentionThrough > 0) {
      const deleted = yield* Effect.try({
        try: () => {
          const cutoff = {
            lane: "default",
            throughSequence: retentionThrough,
          };
          // A refused Session cannot append its terminal. Keep its failure
          // diagnostic until its owner deletes that broken Session.
          const refused = `SELECT watchdog_jobs.job_id FROM session_lineage_damage
            WHERE session_id=watchdog_jobs.queue_name`;
          if (input.createdBy === undefined)
            return pruneSettledJobs(input.store, {
              ...cutoff,
              retainFromSelect: { text: refused, values: [] },
            });
          // makerDelegator still reads its bounded readWorksSentBy window.
          return pruneSettledJobs(input.store, {
            ...cutoff,
            retainFromSelect: {
              text: `${refused} UNION ALL SELECT work_id FROM (
                SELECT work_id FROM session_work_senders
              WHERE session_id=watchdog_jobs.queue_name AND agent_id=?
              ORDER BY rowid DESC LIMIT ?)`,
              values: [input.createdBy, makerMailSearch],
            },
          });
        },
        catch: () => runtimeFailure("Settled retention is unavailable"),
      });
      if (deleted === 500) yield* input.requestWake;
    }
    const page = yield* input.watchdog.readSettled(pageSize, after, "default");
    const core = yield* Effect.exit(
      settleCore(
        input.store,
        input.watchdog,
        input.mailRoom,
        page.filter(({ sequence }) => sequence > coreCursor),
        input.observeTurn,
        observations,
        input.hostMeta,
      ),
    );
    const processed = yield* Effect.try({
      try: () => readCursor(input.store, coreConsumer) ?? 0,
      catch: () => runtimeFailure("Settled cursor is unavailable"),
    });
    const runs = yield* Effect.forEach(
      page.filter(
        ({ sequence, job }) => sequence <= processed && readableJob(job),
      ),
      (record) =>
        runFacts(input.store, record.job).pipe(
          Effect.flatMap((facts) =>
            Effect.try({
              try: () => settledRun(record, facts),
              catch: () => runtimeFailure("Settled run facts are unavailable"),
            }),
          ),
        ),
    );
    yield* input.extensions.deliverSettled(runs, processed);
    const reports = yield* Effect.exit(
      reportSettled(
        input.store,
        input.watchdog,
        input.mailRoom,
        page.filter(
          ({ sequence }) => sequence > reportCursor && sequence <= processed,
        ),
        input.createdBy,
      ),
    );
    if (page.length === pageSize) yield* input.requestWake;
    if (Exit.isFailure(core)) return yield* Effect.failCause(core.cause);
    if (Exit.isFailure(reports)) return yield* Effect.failCause(reports.cause);
  }).pipe(
    Effect.mapError((failure) =>
      failure instanceof ShiitakeError
        ? failure
        : runtimeFailure("Runtime reconciliation failed"),
    ),
  );
}
