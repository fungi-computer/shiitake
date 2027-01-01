import { TurnObservation } from "./turn-observation.js";
import {
  agentJobFromInput,
  type BirdDogEffect,
} from "@fungi.computer/bird-dog/effect";
import { WatchdogError } from "@fungi.computer/watchdog";
import {
  makeRuntime as makeWatchdogRuntime,
  type WatchdogQueueHead,
  type EffectWatchdogOptions,
} from "@fungi.computer/watchdog/effect";
import * as Effect from "effect/Effect";
import * as Latch from "effect/Latch";
import * as Exit from "effect/Exit";
import * as Cause from "effect/Cause";
import {
  PassEnded,
  runFinalizerGraceMs,
  type RunCustody,
} from "./run-scope.js";

import type { AgentRunningWork } from "@fungi.computer/session-wire";
import { readSessionPhase } from "./session-status.js";
import { readOutstandingDelegationSync } from "../fleet.js";
import type { GrantsDelivery } from "./contracts.js";
import { publishAgentExecutionChange } from "./observation-kernel.js";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import {
  agentTurnRecovery,
  executeAcceptedRun,
} from "./accepted-run-executor.js";
import { openAdmissionDoor, type AdmissionDoor } from "./admission-door.js";
import { openCompactionSettings } from "./compaction/settings.js";
import type { ShiitakeEffectOptions } from "./effect-contracts.js";
import {
  admitExtensionRosterV0,
  type AdmittedExtensionV0,
} from "./extension-roster.js";
import {
  coreConsumer,
  reportConsumer,
  openExtensionRuntime,
  type ExtensionRuntime,
} from "./extension-runtime.js";
import { describeFailureChain } from "@fungi.computer/mycelium/sandbox-failure";
import { reconcileRuntime } from "./runtime-reconciliation.js";
import { bindSessionRedaction } from "./redaction.js";
import {
  advanceCursor,
  createSessionWithinTransaction,
  deliverSessionGrants,
  extensionTimerLane,
  prepareExtensionStore,
  recordSessionDelegator,
  projectSessionRun,
  openStorageAdmission,
  readCursor,
  readRecordedReplaySafe,
  readSessionInboxPage,
  restartedMidTask,
  type RecordAcceptedCancellation,
  type RunContract,
  type StorageAdmission,
} from "./woodstock/index.js";

/** Owner-local archive blocker read within the caller's SQLite transaction. */
export type OwnerBusy =
  | Readonly<{ kind: "session"; sessionId: string; commandId: string }>
  | Readonly<{
      kind: "delegation";
      agentId: string;
      sessionId: string;
      commandId: string;
    }>;

/** Bound lifecycle and owner-transaction doors used by the public coordinator. */
export type RuntimeCoordinator = Readonly<{
  prepareConfiguration: import("./effect-contracts.js").ShiitakeEffectOwner["prepareConfiguration"];
  activeSessions: Effect.Effect<readonly string[]>;
  /** No awaits: use inside the same transaction as the host's archive flag. */
  busySync: () => OwnerBusy | undefined;
  runningWork: (
    jobId: string,
  ) => Effect.Effect<AgentRunningWork | null, ShiitakeError>;
  assertOpen: Effect.Effect<void, ShiitakeError>;
  /** Rostered v1 extensions bound to core's doors and tables. */
  extensions: ExtensionRuntime;
  beginClose: Effect.Effect<void>;
  /** The one accepted-command door every prompt producer admits through. */
  door: AdmissionDoor;
  /** Reserve a Session within the admission door's enclosing transaction. */
  createSessionWithinTransaction: (requestId: string) => string;
  recordCreatedSessionDelegatorWithinTransaction: (
    sessionId: string,
    mail: import("@fungi.computer/bird-dog").BirdDogMail,
  ) => void;
  /** Write new-Session grants through the enclosing admission transaction. */
  stageSessionGrantsWithinTransaction: (
    sessionId: string,
    delivery: GrantsDelivery,
  ) => void;
  /** Storage-pressure check for new Sessions and new prompts. */
  storage: StorageAdmission;
  recordAcceptedCancellation: RecordAcceptedCancellation;
  assertIdleSession: (queue: string) => void;
  signalCancellation: (
    jobId: string,
    cancellationId: string,
  ) => Effect.Effect<void, ShiitakeError>;
  commit: <A>(
    mutation: Effect.Effect<A, ShiitakeError>,
  ) => Effect.Effect<A, ShiitakeError>;
  requestWake: Effect.Effect<void, ShiitakeError>;
  readQueueHead: (
    queue: string,
  ) => Effect.Effect<WatchdogQueueHead, ShiitakeError>;
  /** Transactional queue-head projection used by owner-atomic cancellation. */
  readQueueHeadTransactional: (queue: string) => WatchdogQueueHead;
  close: Effect.Effect<void, ShiitakeError>;
}>;

type CoordinatorLifecycleState = "open" | "closing" | "closed";

/** Executor identity stays private to the owner; snapshots expose only phase. */
type ExecutorWork =
  | Readonly<{ kind: "session"; sessionId: string; commandId: string }>
  | Readonly<{ kind: "host"; lane: string; jobId: string }>;

type HostExecutorCell = {
  current:
    | ReturnType<NonNullable<ShiitakeEffectOptions["hostJobs"]>["open"]>
    | undefined;
};

type BoundRuntimeSelfReference = {
  requestWake?: Effect.Effect<void, ShiitakeError>;
  commit?: <A>(
    mutation: Effect.Effect<A, ShiitakeError>,
  ) => Effect.Effect<A, ShiitakeError>;
};

type ExtensionRuntimeCell = { current: ExtensionRuntime | undefined };

function runtimeFailure(message: string, cause?: unknown): ShiitakeError {
  return new ShiitakeError("runtime", "rejected", message, undefined, cause);
}

/** Construct Watchdog once and bind its deep tick to the host wake door. */
export function openRuntimeCoordinator(
  options: ShiitakeEffectOptions,
  coreDigest: string,
  admitted: readonly AdmittedExtensionV0[],
  mailRoom: BirdDogEffect | undefined,
  runningAfterRestart: "resume" | "fail",
): Effect.Effect<RuntimeCoordinator, ShiitakeError> {
  return Effect.gen(function* () {
    if (
      options.hostJobs?.lane === "default" ||
      options.hostJobs?.lane === extensionTimerLane
    )
      return yield* Effect.fail(
        runtimeFailure("Host lane conflicts with Agent work"),
      );
    // Bound before recovery, so no recovered write can skip the host's Vault.
    if (options.redaction !== undefined)
      bindSessionRedaction(options.store, options.redaction.load);
    let lifecycleState: CoordinatorLifecycleState = "open";
    let retainedFailure: ShiitakeError | undefined;
    let retainedBeforeClose: ShiitakeError | undefined;
    const closing = Latch.makeUnsafe(false);
    const retainFailure = (failure: ShiitakeError) =>
      Effect.sync(() => {
        if (lifecycleState === "open") retainedFailure ??= failure;
      });
    const beginClose = Effect.suspend(() => {
      if (lifecycleState !== "open") return Effect.void;
      lifecycleState = "closing";
      retainedBeforeClose = retainedFailure;
      return closing.open;
    }).pipe(Effect.uninterruptible);
    const boundRuntime: BoundRuntimeSelfReference = {};
    // An extension may begin a transaction while it starts, before the host
    // binds; that transaction waits for the binding instead of failing.
    const hostBound = Latch.makeUnsafe(false);
    const extensionsRef: ExtensionRuntimeCell = { current: undefined };
    let turnOptions = options;
    let pendingConfiguration:
      | Readonly<{
          configuration: Pick<ShiitakeEffectOptions, "extensions" | "tools">;
          apply: Effect.Effect<void, ShiitakeError>;
        }>
      | undefined;
    let preparing = false;
    let applying = false;
    const requestBoundWake = Effect.suspend(
      () =>
        boundRuntime.requestWake ??
        Effect.fail(runtimeFailure("Runtime host is unavailable")),
    );
    const hostExecutor: HostExecutorCell = { current: undefined };
    const activeSessions = new Set<string>();
    const runningSlots = new Map<"serial" | "host", ExecutorWork>();
    const observations = new Map<string, TurnObservation>();
    const runCustody = new Map<string, RunCustody>();
    const watchdogOptions: EffectWatchdogOptions = {
      owner: options.store,
      // Each Watchdog slot serializes ticks and inspects only its partition. A claim
      // found on a new owner has no surviving execution (including DO eviction).
      // Hosts must keep one runtime per SQLite owner, never two live coordinators.
      isAlive: () => Effect.succeed(false),
      executor: {
        replaySafe: (job) => {
          if (job.lane === extensionTimerLane) return true;
          if (job.lane !== "default") return false;
          try {
            return readRecordedReplaySafe(options.store, job.queue, job.jobId);
          } catch (cause) {
            // Watchdog's predicate is synchronous: report through the logger,
            // but an unreadable journal is never proof of safe replay.
            Effect.runSync(
              Effect.logError(
                "recorded_replay_unreadable",
                describeFailureChain(cause),
              ),
            );
            return false;
          }
        },
        retryPolicy: (job) =>
          job.lane === options.hostJobs?.lane
            ? (hostExecutor.current?.retryPolicy?.(job) ??
              Effect.succeed(undefined))
            : Effect.succeed(undefined),
        isDrained: (job) =>
          Effect.suspend(() => {
            if (job.lane === extensionTimerLane) return Effect.succeed(true);
            const custody = runCustody.get(job.jobId);
            runCustody.delete(job.jobId);
            // Only a Session run registers custody, as its executor starts and
            // before it acquires anything foreign. A job with none (a host job,
            // or a Session run interrupted before its executor started) owns
            // nothing the interruption could have left behind: its execution
            // has ended. A started run has custody, released until a foreign
            // acquisition or release fails to drain.
            if (custody === undefined) return Effect.succeed(true);
            if (!custody.released) return Effect.succeed(false);
            // A foreign load the interruption left pending proves a drain only
            // once it settles, within the same grace a finalizer gets.
            return custody.pending.length === 0
              ? Effect.succeed(true)
              : Effect.raceFirst(
                  Effect.promise(() => Promise.all(custody.pending)).pipe(
                    Effect.as(true),
                  ),
                  Effect.sleep(runFinalizerGraceMs).pipe(Effect.as(false)),
                );
          }),
        execute: (job, attempt) =>
          job.lane === extensionTimerLane
            ? Effect.suspend(
                () =>
                  extensionsRef.current?.executeTimer(job) ??
                  Effect.fail(
                    runtimeFailure("Extension runtime is unavailable"),
                  ),
              ).pipe(
                Effect.as({ kind: "completed" as const }),
                Effect.mapError(
                  (error) => new WatchdogError("execution_failed", error),
                ),
              )
            : Effect.acquireUseRelease(
                Effect.map(PassEnded, (passEnded) => {
                  const runningWork: ExecutorWork =
                    job.lane === options.hostJobs?.lane
                      ? { kind: "host", lane: job.lane, jobId: job.jobId }
                      : {
                          kind: "session",
                          sessionId: job.queue,
                          commandId: job.jobId,
                        };
                  runningSlots.set(
                    runningWork.kind === "host" ? "host" : "serial",
                    runningWork,
                  );
                  const custody: RunCustody = {
                    isStopping: () => lifecycleState !== "open" || passEnded(),
                    pending: [],
                    // A run owns nothing foreign until it acquires it, so an
                    // interruption before then leaves nothing undrained. Each
                    // foreign acquisition (instructions, model, tools) and
                    // finalizer reports its own failure to drain.
                    released: true,
                  };
                  if (runningWork.kind === "session") {
                    if (options.observeTurn !== undefined) {
                      custody.observation = new TurnObservation();
                      observations.set(job.jobId, custody.observation);
                    }
                    activeSessions.add(job.queue);
                    runCustody.set(job.jobId, custody);
                  }
                  // A different Session's wait changes when this executor changes.
                  publishAgentExecutionChange(options.store);
                  return custody;
                }),
                (custody) =>
                  job.lane === options.hostJobs?.lane
                    ? (hostExecutor.current?.execute(job, attempt) ??
                      Effect.fail(new WatchdogError("execution_failed")))
                    : Effect.gen(function* () {
                        const pending = pendingConfiguration;
                        // One being prepared builds on this one, so it
                        // waits for the next turn.
                        if (pending !== undefined && !preparing) {
                          applying = true;
                          yield* pending.apply.pipe(
                            Effect.ensuring(
                              Effect.sync(() => {
                                applying = false;
                              }),
                            ),
                          );
                          const { tools: oldTools, ...base } = options;
                          void oldTools;
                          turnOptions = { ...base, ...pending.configuration };
                          pendingConfiguration = undefined;
                        }
                        const observation = custody.observation;
                        return yield* executeAcceptedRun(
                          observation === undefined
                            ? turnOptions
                            : {
                                ...turnOptions,
                                observeTurn: (event) =>
                                  options.observeTurn?.(
                                    observation.phase(event),
                                  ),
                              },
                          coreDigest,
                          job,
                          extensionsRef.current,
                          custody,
                        );
                      }).pipe(
                        Effect.tapError((error) =>
                          Effect.logError(
                            "configuration_apply_failed",
                            describeFailureChain(error),
                          ),
                        ),
                        Effect.mapError(() => {
                          if (custody.observation)
                            custody.observation.failure = "configuration";
                          return new WatchdogError("execution_failed");
                        }),
                      ),
                () =>
                  Effect.sync(() => {
                    if (job.lane !== options.hostJobs?.lane)
                      activeSessions.delete(job.queue);
                    runningSlots.delete(
                      job.lane === options.hostJobs?.lane ? "host" : "serial",
                    );
                    publishAgentExecutionChange(options.store);
                  }),
              ).pipe(
                Effect.onExit((exit) =>
                  Effect.sync(() => {
                    // Only an interrupted execution needs a subsequent drain answer.
                    if (
                      lifecycleState === "open" ||
                      Exit.isSuccess(exit) ||
                      !Cause.hasInterrupts(exit.cause)
                    )
                      runCustody.delete(job.jobId);
                  }),
                ),
              ),
      },
      wake: {
        recompute: () =>
          requestBoundWake.pipe(
            Effect.mapError(() => new WatchdogError("wake_unavailable")),
          ),
      },
      // Inbox rows change in the same transaction as the queue they project.
      project: (transition) => {
        projectSessionRun(options.store, transition, Date.now());
      },
    };
    let tickHostJobs: Effect.Effect<void, ShiitakeError> = Effect.void;
    const openWatchdog =
      options.hostJobs === undefined
        ? makeWatchdogRuntime(watchdogOptions)
        : makeWatchdogRuntime({
            ...watchdogOptions,
            concurrentLane: options.hostJobs.lane,
          }).pipe(
            Effect.tap((runtime) =>
              Effect.sync(() => {
                hostExecutor.current = options.hostJobs?.open(runtime);
                tickHostJobs = runtime.tickConcurrent().pipe(
                  Effect.asVoid,
                  Effect.mapError(() =>
                    runtimeFailure("Host delivery is unavailable"),
                  ),
                );
              }),
            ),
          );
    const watchdog = yield* openWatchdog.pipe(
      Effect.mapError(() => runtimeFailure("Watchdog is unavailable")),
    );
    const contract = (): RunContract => ({
      core: coreDigest,
      extensions: [...(extensionsRef.current?.runParticipants() ?? [])],
    });
    // Refuse invalid compaction budgets when the owner opens, not mid-run.
    yield* Effect.try({
      try: () => openCompactionSettings(options.compaction),
      catch: (error) =>
        error instanceof ShiitakeError
          ? error
          : runtimeFailure("Compaction settings are unavailable"),
    });
    const storage = yield* Effect.try({
      try: () => openStorageAdmission(options.storagePressure),
      catch: (error) =>
        error instanceof ShiitakeError
          ? error
          : runtimeFailure("Storage budget is unavailable"),
    });
    const admitNew = () => {
      options.admission?.assertOpen();
      storage.admitNew();
    };
    const busySync = (): OwnerBusy | undefined => {
      let after: string | undefined;
      do {
        const page = readSessionInboxPage(options.store, after);
        for (const session of page.sessions) {
          if (session.state === "unavailable")
            throw new ShiitakeError(
              "store",
              "unavailable",
              `Session ${session.sessionId} is unreadable`,
            );
          const head = watchdog.transactional.readQueueHead(session.sessionId);
          if (head.state !== "idle")
            return {
              kind: "session",
              sessionId: session.sessionId,
              commandId: head.jobId,
            };
        }
        after = page.next;
      } while (after !== undefined);
      const outstanding = readOutstandingDelegationSync(options.store);
      return outstanding === undefined
        ? undefined
        : { kind: "delegation", ...outstanding };
    };
    const door = openAdmissionDoor({
      owner: options.store,
      createdBy: options.createdBy,
      admitNew,
      hostMeta: options.meta,
      contract,
      enqueue: (work, mail) => {
        const input = {
          work: { ...work, recovery: agentTurnRecovery },
          delivery: work.delivery,
        };
        watchdog.transactional.enqueueAcceptedJob(
          agentJobFromInput(mail === undefined ? input : { ...input, mail }),
        );
      },
      withdrawJob: (jobId) => watchdog.transactional.withdrawQueuedJob(jobId),
      readQueueHead: (queue) => watchdog.transactional.readQueueHead(queue),
      commit: (mutation) =>
        hostBound.await.pipe(
          Effect.andThen(
            Effect.suspend(() =>
              boundRuntime.commit === undefined
                ? Effect.fail(runtimeFailure("Runtime host is unavailable"))
                : boundRuntime.commit(mutation),
            ),
          ),
        ),
      requestWake: requestBoundWake,
    });
    yield* Effect.try({
      try: () => {
        prepareExtensionStore(options.store);
        if (readCursor(options.store, coreConsumer) === undefined)
          options.store.transactionSync(() => {
            advanceCursor(options.store, coreConsumer, 0);
          });
        // A store that predates reports starts them at the core cursor
        // instead of reporting its history.
        if (readCursor(options.store, reportConsumer) === undefined)
          options.store.transactionSync(() => {
            advanceCursor(
              options.store,
              reportConsumer,
              readCursor(options.store, coreConsumer) ?? 0,
            );
          });
      },
      catch: () =>
        new ShiitakeError(
          "store",
          "unavailable",
          "Extension store is unavailable",
        ),
    });
    const extensions = yield* openExtensionRuntime({
      owner: options.store,
      watchdog: watchdog.transactional,
      readQueueHead: (sessionId) =>
        watchdog.transactional.readQueueHead(sessionId),
      door,
      admitted,
      requestWake: requestBoundWake,
      recipientStatus: options.recipientStatus,
      recipientParent: options.recipientParent,
      createdBy: options.createdBy,
      hostMeta: options.meta,
      holdRepeat: options.holdRepeat,
    });
    extensionsRef.current = extensions;
    const reconcile = reconcileRuntime({
      hostMeta: options.meta,
      observeTurn: options.observeTurn,
      observations,
      watchdog,
      store: options.store,
      createdBy: options.createdBy,
      extensions,
      requestWake: requestBoundWake,
      mailRoom,
    }).pipe(Effect.tapError(retainFailure));
    const pendingWork = Effect.gen(function* () {
      const now = Date.now();
      const watchdogWake = yield* watchdog.wakeState(now);
      const cursors = yield* Effect.try({
        try: () => [
          readCursor(options.store, coreConsumer) ?? 0,
          readCursor(options.store, reportConsumer) ?? 0,
          ...extensions.settledConsumers().map(({ cursor }) => cursor),
        ],
        catch: () => runtimeFailure("Settled cursor is unavailable"),
      });
      const settledLag =
        (yield* watchdog.readSettled(1, Math.min(...cursors), "default"))
          .length > 0;
      return {
        pending: watchdogWake.pending || settledLag,
        queued: watchdogWake.pending,
        nextWakeAt: watchdogWake.nextWakeAt,
      };
    });
    const bound = yield* options.runtime
      .bind({
        reconcile,
        reconcileHost:
          options.hostJobs === undefined
            ? undefined
            : tickHostJobs.pipe(Effect.tapError(retainFailure)),
        pendingWork: pendingWork.pipe(
          Effect.mapError(() => runtimeFailure("Pending work is unavailable")),
        ),
      })
      .pipe(Effect.onError(() => extensions.close.pipe(Effect.orDie)));
    const requestWake = Effect.suspend(() =>
      lifecycleState === "open"
        ? Effect.raceFirst(
            bound.requestWake.pipe(Effect.catch(retainFailure)),
            closing.await,
          )
        : Effect.void,
    );
    boundRuntime.requestWake = requestWake;
    boundRuntime.commit = bound.commit;
    yield* hostBound.open;
    if (runningAfterRestart === "fail") {
      // A fresh actor has no live executor. Fail lost claims before startup
      // dispatch; queued inputs and already-decided completions remain intact.
      // Work whose ending is recorded only misses its settlement: Watchdog's
      // recovery runs it again, and its executor returns that ending.
      const running = yield* Effect.try({
        try: () => watchdog.transactional.readRunningJobs("default"),
        catch: (cause) => runtimeFailure("Running work is unavailable", cause),
      });
      const except: string[] = [];
      for (const job of running) {
        const replaySafe = yield* Effect.try({
          try: () =>
            readRecordedReplaySafe(options.store, job.queue, job.jobId),
          catch: (cause) => cause,
        }).pipe(
          // One unreadable Session fails its own work, not the opening Agent.
          Effect.catch((cause) =>
            Effect.logError(
              "recorded_replay_unreadable",
              describeFailureChain(cause),
            ).pipe(Effect.as(false)),
          ),
        );
        if (replaySafe) except.push(job.jobId);
      }
      let more = true;
      while (more) {
        const result = yield* watchdog
          .failLane({
            lane: "default",
            state: "running",
            except,
            reason: restartedMidTask,
          })
          .pipe(
            Effect.mapError(
              (cause) =>
                new ShiitakeError(
                  "runtime",
                  "unavailable",
                  "Interrupted Agent turn recovery failed",
                  undefined,
                  cause,
                ),
            ),
          );
        more = result.more;
        if (more) yield* Effect.yieldNow;
      }
    }
    // Every host must get one post-bind tick to recover durable work after a cold reopen.
    yield* bound.requestWake.pipe(
      Effect.onError(() =>
        Effect.all([bound.close, extensions.close]).pipe(Effect.orDie),
      ),
    );

    return Object.freeze({
      prepareConfiguration: (configuration) =>
        Effect.gen(function* () {
          if (lifecycleState !== "open" || preparing || applying)
            return yield* Effect.fail(
              runtimeFailure(
                "A configuration change is already pending, or the Agent is closing",
              ),
            );
          preparing = true;
          const staged = yield* admitExtensionRosterV0(
            configuration.extensions,
          ).pipe(
            Effect.flatMap((next) => extensions.stage(next)),
            Effect.onError(() =>
              Effect.sync(() => {
                preparing = false;
              }),
            ),
          );
          let settled = false;
          return {
            commit: Effect.try({
              try: () => {
                if (settled || lifecycleState !== "open")
                  throw runtimeFailure(
                    "Configuration preparation is no longer available",
                  );
                pendingConfiguration = { configuration, apply: staged.apply };
                settled = true;
                preparing = false;
              },
              catch: (cause) =>
                cause instanceof ShiitakeError
                  ? cause
                  : runtimeFailure("Configuration commit failed"),
            }),
            discard: Effect.suspend(() => {
              if (settled) return Effect.void;
              settled = true;
              preparing = false;
              return staged.discard;
            }),
          };
        }),
      activeSessions: Effect.sync(() => [...activeSessions]),
      busySync,
      runningWork: (jobId) =>
        watchdog.read(jobId).pipe(
          Effect.flatMap(
            (result): Effect.Effect<AgentRunningWork | null, ShiitakeError> => {
              const work =
                result.status === "found"
                  ? runningSlots.get(
                      result.job.lane === options.hostJobs?.lane
                        ? "host"
                        : "serial",
                    )
                  : undefined;
              if (work === undefined) return Effect.succeed(null);
              if (work.kind === "host")
                return Effect.succeed({ phase: "thinking" });
              return Effect.try({
                try: () => ({
                  phase: readSessionPhase(
                    options.store,
                    work.sessionId,
                    watchdog.transactional.readQueueHead(work.sessionId),
                  ),
                }),
                catch: (cause) =>
                  new ShiitakeError(
                    "runtime",
                    "rejected",
                    "Running phase is unavailable",
                    undefined,
                    cause,
                  ),
              });
            },
          ),
          Effect.mapError(
            (cause) =>
              new ShiitakeError(
                "runtime",
                "rejected",
                "Running work is unavailable",
                undefined,
                cause,
              ),
          ),
        ),
      extensions,
      commit: bound.commit,
      assertOpen: Effect.suspend(() =>
        lifecycleState === "open"
          ? Effect.void
          : Effect.fail(
              new ShiitakeError("runtime", "closed", "Shiitake is closed"),
            ),
      ),
      beginClose,
      door,
      createSessionWithinTransaction: (requestId) =>
        createSessionWithinTransaction(options.store, requestId, admitNew),
      recordCreatedSessionDelegatorWithinTransaction: (sessionId, mail) => {
        recordSessionDelegator(options.store, sessionId, mail);
      },
      stageSessionGrantsWithinTransaction: (sessionId, delivery) => {
        deliverSessionGrants(options.store, sessionId, delivery);
      },
      storage: { admitNew },
      recordAcceptedCancellation: ({ jobId, cancellationId, onlyIfPending }) =>
        watchdog.transactional.recordCancellationIntent({
          jobId,
          cancellationId,
          onlyIfQueued: onlyIfPending,
        }),
      assertIdleSession: (queue) => {
        try {
          const head = watchdog.transactional.readQueueHead(queue);
          if (head.state !== "idle")
            throw new ShiitakeError(
              "runtime",
              "conflict",
              "Session branch or fork requires an idle Session",
            );
        } catch (error) {
          if (error instanceof ShiitakeError) throw error;
          throw runtimeFailure("Session status is unavailable");
        }
      },
      signalCancellation: (jobId, cancellationId) =>
        watchdog.cancel({ jobId, cancellationId }).pipe(
          Effect.flatMap((result) =>
            result.status === "recorded" ||
            result.status === "replayed" ||
            result.status === "decided"
              ? Effect.void
              : Effect.fail(runtimeFailure("Cancellation is unavailable")),
          ),
          Effect.mapError(() => runtimeFailure("Cancellation is unavailable")),
        ),
      readQueueHead: (queue) =>
        watchdog
          .readQueueHead(queue)
          .pipe(
            Effect.mapError(() =>
              runtimeFailure("Session status is unavailable"),
            ),
          ),
      readQueueHeadTransactional: (queue) =>
        watchdog.transactional.readQueueHead(queue),
      requestWake,
      close: beginClose.pipe(
        Effect.andThen(
          Effect.matchCauseEffect(
            // Stop host admission as execution drains. Join both exits even when
            // one fails, so neither a recovery alarm nor a provider outlives close.
            Effect.all(
              [
                Effect.exit(
                  watchdog.close.pipe(
                    Effect.mapError(
                      (cause) =>
                        new ShiitakeError(
                          "runtime",
                          "rejected",
                          "Runtime execution did not drain",
                          undefined,
                          cause,
                        ),
                    ),
                  ),
                ),
                Effect.exit(bound.close),
              ],
              { concurrency: "unbounded" },
            ).pipe(
              Effect.flatMap((exits) => {
                const failed = exits.find(Exit.isFailure);
                return failed === undefined
                  ? Effect.void
                  : Effect.failCause(failed.cause);
              }),
            ),
            {
              onFailure: (cause) =>
                extensions.close.pipe(
                  Effect.andThen(
                    retainedBeforeClose === undefined
                      ? Effect.failCause(cause)
                      : Effect.fail(retainedBeforeClose),
                  ),
                ),
              onSuccess: () =>
                extensions.close.pipe(
                  Effect.andThen(
                    retainedBeforeClose === undefined
                      ? Effect.void
                      : Effect.fail(retainedBeforeClose),
                  ),
                ),
            },
          ),
        ),
        Effect.ensuring(
          Effect.sync(() => {
            lifecycleState = "closed";
          }),
        ),
      ),
    });
  });
}
