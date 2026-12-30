import { muleTurnPhase, type TurnObservation } from "./turn-observation.js";
import type { FileTool } from "@fungi.computer/knapsack";
import {
  type AssistantMessage,
  muleEffect,
  isContextOverflow,
  piCodingAgentRetryDefaults,
  type MuleEvent,
  type MuleError,
  type MuleListener,
  type MuleRunInput,
  type MuleTool,
  retriesSpentByRestarts,
} from "@fungi.computer/mule/effect";
import {
  MyceliumClosedError,
  MyceliumDefinitionError,
  MyceliumSourceError,
  type MyceliumError,
  type ModuleRegistration,
  type CapabilitySession,
} from "@fungi.computer/mycelium";
import { make as makeMycelium } from "@fungi.computer/mycelium/effect";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Cause from "effect/Cause";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";

import { heldCreditReason } from "@fungi.computer/session-wire";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import { loadSessionRedaction, toolResultRedaction } from "./redaction.js";
import type { InstructionSnapshot } from "./contracts.js";
import type { ShiitakeEffectOptions } from "./effect-contracts.js";
import type { CompactionHandoffV0, PromptSectionV0 } from "../extensions.js";
import {
  compactSession,
  shorteningState,
  runWithCompaction,
  type ManualCompactionOutcome,
} from "./compaction/session-compaction.js";
import { openCompactionSettings } from "./compaction/settings.js";
import { acquireOwnedModel } from "./model-acquisition.js";
import { openReplyOwed } from "./reply-owed.js";
import {
  returnedFailureReason,
  unavailableRunReason,
} from "./run-failure-reason.js";
import {
  resolveWorkMetadata,
  isCompactCommand,
  appendCompactionNotice,
  runModelCalls,
  restartedTooOften,
  unsettledCompactionCheckpoint,
  jsonValueCodec,
  openMuleRecorder,
  readSessionContextPath,
  readSessionGrants,
  recordLiveRetryEvent,
  toLiveRetryEvent,
  recordSandboxFailure,
  awaitSessionControls,
  takeSessionControls,
  type PreparedSessionRun,
  type RunContract,
  boundsPictures,
} from "./woodstock/index.js";

// A run writes its terminal before scope release. Allow one second per foreign
// release before detaching it: the held-model regression exercises the full
// grace and proves Watchdog can settle and claim the next priority-1 steer.
// Keep the test's eventual queue-idle budget tied to this product bound.
export const runFinalizerGraceMs = 1_000;

/**
 * True once the host ended the pass this run belongs to, as when an alarm
 * reclaims its slot. Such a run was not cancelled: the next pass resumes it.
 */
export const PassEnded = Context.Reference<() => boolean>(
  "@fungi.computer/shiitake/PassEnded",
  { defaultValue: () => () => false },
);

/** One execution's cleanup evidence, observed only after its fiber has ended. */
export type RunCustody = {
  observation?: TurnObservation;
  readonly isStopping: () => boolean;
  /** Foreign Promises an interruption left pending; drain waits for them. */
  readonly pending: Promise<void>[];
  /** False once any foreign acquisition or release of this run failed to drain. */
  released: boolean;
};

function boundedRunFinalizer<E>(
  name: "instructions" | "model" | "tools",
  workId: string,
  release: Effect.Effect<void, E>,
  custody: RunCustody,
): Effect.Effect<void, E> {
  return Effect.gen(function* () {
    // A detached release may finish later; interrupting a finalizer itself
    // cannot bound an uninterruptible scope.
    const fiber = yield* Effect.forkDetach(release);
    const finished = yield* Effect.raceFirst(
      Fiber.join(fiber).pipe(Effect.as(true)),
      Effect.sleep(runFinalizerGraceMs).pipe(Effect.as(false)),
    );
    if (!finished) {
      custody.released = false;
      yield* Effect.logError("shiitake_run_finalizer_hung").pipe(
        Effect.annotateLogs({ workId, finalizer: name }),
      );
    }
  });
}

/**
 * Extension prompt hooks may await a Promise that outlives an interruption. Let
 * them finish within a finalizer's grace: only a hook that does not is undrained.
 */
function settledPromptSections<A, E>(
  sections: (isInterrupted: () => boolean) => Effect.Effect<A, E>,
  custody: RunCustody,
): Effect.Effect<A, E> {
  return Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* () {
      let interrupted = false;
      const fiber = yield* Effect.forkDetach(
        restore(sections(() => interrupted || custody.isStopping())),
      );
      return yield* restore(Fiber.join(fiber)).pipe(
        Effect.onInterrupt(() =>
          Effect.gen(function* () {
            // The hook can finish during grace, but its caller already stopped.
            interrupted = true;
            const settled = yield* Effect.raceFirst(
              Fiber.await(fiber).pipe(Effect.as(true)),
              Effect.sleep(runFinalizerGraceMs).pipe(Effect.as(false)),
            );
            if (!settled) {
              custody.released = false;
              fiber.interruptUnsafe();
            }
          }),
        ),
      );
    }),
  );
}

/** Both command and manual compaction own the same bounded model release. */
function acquireRunModel(
  options: ShiitakeEffectOptions,
  prepared: PreparedSessionRun,
  custody: RunCustody,
) {
  return Effect.gen(function* () {
    const checkpoint = unsettledCompactionCheckpoint(
      prepared.path,
      prepared.command.entry.workId,
    );
    const sessionId = prepared.command.sessionId;
    let path = prepared.path;
    const selected = checkpoint?.kind === "compaction_selection";
    const run = () => ({
      sessionId,
      commandId: prepared.command.entry.workId,
      calls: runModelCalls(
        options.store,
        sessionId,
        prepared.command.entry.workId,
      ),
    });
    const acquire = options.model
      .acquire({
        ...run(),
        preference: selected ? checkpoint.model : prepared.modelPreference,
      })
      .pipe(
        Effect.catch((error) => {
          if (!selected) return Effect.fail(error);
          return Effect.gen(function* () {
            const notice = yield* Effect.try({
              try: () =>
                appendCompactionNotice(options.store, {
                  sessionId,
                  workId: checkpoint.workId,
                  trigger: checkpoint.trigger,
                  result: "failed",
                  diagnostic: `${error.message}; the next compaction will select again`,
                }),
              catch: () =>
                new ShiitakeError(
                  "store",
                  "rejected",
                  "Compaction notice could not be recorded",
                ),
            });
            path = [...path, notice];
            return yield* options.model.acquire({
              ...run(),
              preference: prepared.modelPreference,
            });
          });
        }),
        Effect.map((model) => ({
          ...model,
          release: boundedRunFinalizer(
            "model",
            prepared.command.entry.workId,
            model.release,
            custody,
          ),
        })),
      );
    const acquired = yield* acquireOwnedModel(acquire);
    return { acquired, path };
  });
}

/**
 * Closed reasons tool setup can fail, each safe to store with the run. The
 * Session's thread maps each to a plain sentence; foreign text never enters.
 */
const toolSetupReasons = {
  missing: "no-tool-runtime",
  runtime: "runtime-invalid",
  connectorsUnavailable: "connectors-unavailable",
  computerUnavailable: "computer-unavailable",
  sourceUnavailable: "source-unavailable",
  sourceChanging: "source-changing",
  closed: "runtime-closed",
  invalid: "tools-invalid",
  other: "lease-failed",
} as const;

/** One closed tool-setup reason. */
export type ToolSetupReason = keyof typeof toolSetupReasons;

/** Name the closed reason for a Mycelium failure; its own text is never used. */
function leaseReason(error: MyceliumError): ToolSetupReason {
  if (error instanceof MyceliumSourceError) {
    if (error.phase === "stale") return "sourceChanging";
    // Closed map from the source's own id; foreign text is never read.
    if (error.sourceId?.startsWith("hub-agent-connectors") === true)
      return "connectorsUnavailable";
    if (error.sourceId?.startsWith("agent-computers") === true)
      return "computerUnavailable";
    return "sourceUnavailable";
  }
  if (error instanceof MyceliumClosedError) return "closed";
  if (error instanceof MyceliumDefinitionError) return "invalid";
  return "other";
}

/** A source id is the host's own name for it; anything else is not repeated. */
const namedSource = /^[a-z0-9][a-z0-9._-]{0,63}$/u;

/** Closed setup reasons owned here; the foreign error stays as `underlying`. */
export class ToolSetupError extends ShiitakeError {
  constructor(
    private readonly reason: ToolSetupReason,
    underlying?: MyceliumError,
  ) {
    super(
      "tools",
      "unavailable",
      toolSetupReasons[reason],
      undefined,
      underlying,
    );
  }

  get diagnostic(): string {
    const reason = toolSetupReasons[this.reason];
    const source =
      this.reason === "sourceUnavailable" &&
      this.underlying instanceof MyceliumSourceError
        ? this.underlying.sourceId
        : undefined;
    return source !== undefined && namedSource.test(source)
      ? `${reason} (${source})`
      : reason;
  }
}

/** Closed reasons a rejected run names, never a foreign error's own text. */
const runRejectedDiagnostics = {
  model: "model-failed",
  tool: "tool-failed",
  control: "control-failed",
  listener: "listener-failed",
  redaction: "redaction-unavailable",
} as const;

/** A run Mule ended with a non-model error; it names a closed reason. */
export class RunRejectedError extends ShiitakeError {
  constructor(
    readonly reason: keyof typeof runRejectedDiagnostics,
    underlying: MuleError,
  ) {
    super(
      "runtime",
      "rejected",
      "Mule rejected the durable command run",
      undefined,
      underlying,
    );
  }

  get diagnostic(): string {
    return runRejectedDiagnostics[this.reason];
  }
}

/** Name a non-model Mule error by its closed reason. */
function rejectedRun(error: MuleError): RunRejectedError {
  return new RunRejectedError(error.phase, error);
}

/** Ask the host at every call, with the work's metadata as it is then. */
function heldBy(
  hold: import("./contracts.js").HoldToolCall | undefined,
  session: CapabilitySession,
) {
  return hold === undefined
    ? {}
    : {
        hold: (call: Readonly<{ module: string; operation: string }>) =>
          hold(session, call),
      };
}

/** Acquire the run's tools for exactly one Session, so hosts can project per Session. */
function acquiredTools(
  options: ShiitakeEffectOptions,
  sessionId: string,
  workId: string,
  instructions: Pick<InstructionSnapshot, "modules">,
  extensionModules: readonly ModuleRegistration[],
  extensionFileTools: readonly FileTool[],
  custody: RunCustody,
): Effect.Effect<readonly MuleTool[], ShiitakeError, Scope.Scope> {
  const toolSource = options.tools;
  const instructionModules = instructions.modules ?? [];
  const modules = [...instructionModules, ...extensionModules];
  if (toolSource === undefined) {
    if (instructionModules.length > 0 || extensionFileTools.length > 0)
      return Effect.fail(new ToolSetupError("missing"));
    return Effect.succeed([]);
  }
  return Effect.gen(function* () {
    const session: CapabilitySession = {
      sessionId,
      commandId: workId,
      get meta() {
        return resolveWorkMetadata(
          options.store,
          sessionId,
          workId,
          options.meta,
        );
      },
    };
    const runtimeOptions = {
      sources: toolSource.sources,
      session,
      sandbox: toolSource.sandbox,
      onSandboxFailure: (
        event: import("@fungi.computer/mycelium").SandboxFailureEvent,
      ) =>
        recordSandboxFailure(
          options.store,
          { sessionId, commandId: workId },
          event,
        ).pipe(
          Effect.orDie,
          Effect.ensuring(toolSource.onSandboxFailure?.(event) ?? Effect.void),
        ),
      modules: [...toolSource.modules, ...modules],
      tools: extensionFileTools,
      access: {
        ...toolSource.access,
        // Mycelium reads the stored grants at every call, so a grant the
        // host changes mid-run applies to the very next call.
        sessionGrants: () =>
          readSessionGrants(options.store, sessionId)?.grants ?? {},
        ...heldBy(toolSource.hold, session),
      },
    };
    const toolScope = yield* Scope.make();
    yield* Effect.addFinalizer(() =>
      boundedRunFinalizer(
        "tools",
        workId,
        Scope.close(toolScope, Exit.succeed(undefined)),
        custody,
      ),
    );
    const runtime = yield* makeMycelium(
      toolSource.execution === undefined
        ? runtimeOptions
        : { ...runtimeOptions, execution: toolSource.execution },
    ).pipe(
      Effect.provideService(Scope.Scope, toolScope),
      Effect.mapError((error) => new ToolSetupError("runtime", error)),
    );
    const lease = yield* runtime.acquire().pipe(
      Effect.provideService(Scope.Scope, toolScope),
      Effect.mapError((error) => new ToolSetupError(leaseReason(error), error)),
    );
    return [lease.executeTool, ...lease.tools];
  });
}

/** Run one accepted command with Pi compaction explicitly composed around Mule. */
export function runAcceptedCommand(
  options: ShiitakeEffectOptions,
  prepared: PreparedSessionRun,
  executionContract: RunContract,
  extensionModules: readonly ModuleRegistration[],
  extensionFileTools: readonly FileTool[],
  compactionHandoff: CompactionHandoffV0 | undefined,
  custody: RunCustody,
  promptSections?: (
    isInterrupted: () => boolean,
  ) => Effect.Effect<readonly PromptSectionV0[], ShiitakeError>,
) {
  return Effect.scoped(
    Effect.gen(function* () {
      // A Promise host source may outlive an interruption; its adapter hands
      // the pending load to the custody and releases any late snapshot.
      const instructions = yield* options.instructions.load({
        track: (pending) => {
          custody.pending.push(pending);
        },
        sessionId: prepared.command.sessionId,
        commandId: prepared.command.entry.workId,
      });
      const releaseInstructions = instructions.release;
      if (releaseInstructions !== undefined)
        yield* Effect.addFinalizer(() =>
          boundedRunFinalizer(
            "instructions",
            prepared.command.entry.workId,
            Effect.sync(releaseInstructions),
            custody,
          ),
        );
      // The host's Vault matcher loads before anything can be recorded; a
      // port that is down fails the run with a typed, persistable reason.
      yield* loadSessionRedaction(options.store);
      // Preparatory ports have returned and instruction release is owned.
      const { acquired, path } = yield* acquireRunModel(
        options,
        prepared,
        custody,
      );
      const tools = yield* acquiredTools(
        options,
        prepared.command.sessionId,
        prepared.command.entry.workId,
        instructions,
        extensionModules,
        extensionFileTools,
        custody,
      );
      const accepted = Object.freeze({
        sessionId: prepared.command.sessionId,
        requestId: prepared.command.entry.requestId,
        commandId: prepared.command.entry.workId,
      });
      /** The last failed call was refused only for credit this run's own calls hold. */
      let waitsForCredit = false;
      const retriedModel = {
        provider: acquired.model.provider,
        id: acquired.model.id,
        creditWait: () =>
          waitsForCredit
            ? { longestMs: acquired.leftCalls?.longestMs }
            : undefined,
      };
      const recorder = yield* openMuleRecorder(
        options.store,
        accepted,
        executionContract,
        retriedModel,
        prepared.recoveredPartial,
      );
      const controls = {
        sessionId: accepted.sessionId,
        workId: accepted.commandId,
      };
      const controlFailure = (error: ShiitakeError): MuleError => ({
        _tag: "MuleError",
        // Control failures are terminal-worthy; listener failures suppress
        // the terminal notification because the listener cannot store it.
        phase: "control",
        message: error.message,
      });
      let resume = prepared.resume;
      let interruptedCalls = prepared.interruptedCalls;
      const settings = openCompactionSettings(options.compaction)(
        acquired.model,
      );
      let failureReason: string | undefined;
      let failedModelAttempts = 0;
      /** Tries of this turn that only waited: the model was not asked. */
      let creditWaits = 0;
      const replyOwed = openReplyOwed(options.store, prepared);
      const run = yield* runWithCompaction({
        cleanup: {
          graceMs: runFinalizerGraceMs,
          onUndrained: Effect.sync(() => {
            custody.released = false;
          }),
        },
        store: options.store,
        sessionId: prepared.command.sessionId,
        workId: prepared.command.entry.workId,
        model: acquired.model,
        reasoning: prepared.modelPreference?.reasoning,
        stream: acquired.stream,
        retryable: acquired.retryable,
        notSent: acquired.notSent,
        observeTurn: options.observeTurn,
        agentLine: options.meta?.agentLine,
        handoff: compactionHandoff,
        settings,
        path,
        messages: prepared.messages,
        resuming: resume !== undefined,
        run: (workingMessages, betweenTurns, ownSummary, calls) => {
          const ownCallsHoldCredit = (message: AssistantMessage) =>
            acquired.notSent?.(message) === "credit_on_hold" &&
            (ownSummary.mayHaveHeldCredit() ||
              acquired.leftCalls?.mayHoldCredit() === true);
          failedModelAttempts = 0;
          const continuation = resume;
          resume = undefined;
          const interrupted = interruptedCalls;
          interruptedCalls = [];
          // A failed lifecycle notification precedes Mule's returned outcome
          // (or typed error). Join them before publishing the single terminal;
          // no observer can win a race against a later diagnostic settlement.
          let failedEnd: Extract<MuleEvent, { type: "run_end" }> | undefined;
          const listener: MuleListener = (event: MuleEvent) => {
            if (event.type === "message_end")
              custody.observation?.include(event.value);
            const phase = muleTurnPhase(event);
            if (phase !== undefined)
              options.observeTurn?.({
                sessionId: accepted.sessionId,
                workId: prepared.command.entry.workId,
                ...phase,
              });
            // Host stop preserves the continuation; user cancellation is still
            // decided by Watchdog's durable cancellation intent.
            if (
              custody.isStopping() &&
              event.type === "run_end" &&
              event.outcome === "cancelled"
            )
              return Effect.void;
            if (event.type === "run_end" && event.outcome === "failed") {
              failedEnd = event;
              return Effect.void;
            }
            if (
              event.type === "message_end" &&
              event.value.role === "assistant" &&
              event.value.stopReason === "error"
            ) {
              // The run goes on by itself: a wait, which asks nothing of anyone.
              if (waitsForCredit && event.retry?.type === "retry_scheduled")
                return recorder({
                  ...event,
                  value: {
                    ...event.value,
                    content: [],
                    errorMessage: heldCreditReason,
                  },
                });
              const providerError = acquired.providerError?.(event.value);
              const rejection = acquired.rejection?.(event.value);
              const modelFailure =
                rejection === undefined
                  ? event.value.modelFailure
                  : { provider: event.value.provider, cause: rejection };
              custody.observation?.modelFailure(
                modelFailure,
                isContextOverflow(event.value),
              );
              return recorder({
                ...event,
                value: {
                  ...event.value,
                  ...(providerError !== undefined && { providerError }),
                  ...(modelFailure !== undefined && { modelFailure }),
                },
              });
            }
            return recorder(event).pipe(
              Effect.tap(() =>
                Effect.sync(() => {
                  if (
                    event.type === "tool_late_result" ||
                    (event.type === "tool_execution_end" &&
                      event.continues !== true)
                  ) {
                    options.tools?.onToolSettled?.({
                      sessionId: accepted.sessionId,
                      toolCallId: event.call.id,
                    });
                  }
                }),
              ),
            );
          };
          const input: MuleRunInput = {
            onUndrained: Effect.sync(() => {
              custody.released = false;
            }),
            model: acquired.model,
            modelStreamIdleTimeoutMs: options.modelStreamIdleTimeoutMs,
            retry: options.retry ?? piCodingAgentRetryDefaults,
            retryAfterMs: acquired.retryAfterMs,
            retryable: (message) => {
              waitsForCredit = ownCallsHoldCredit(message);
              return waitsForCredit || acquired.retryable(message);
            },
            retryAfterLimit: acquired.retryAfterLimit,
            boundHeldPictures: boundsPictures(options.store),
            notAsked: () => waitsForCredit,
            systemPrompt: instructions.text,
            prepareSystemPrompt: () =>
              (promptSections === undefined
                ? Effect.succeed<readonly PromptSectionV0[]>([])
                : settledPromptSections(promptSections, custody)
              ).pipe(
                Effect.map(
                  (sections) =>
                    instructions.text +
                    sections
                      .map(
                        ({ name, text }) => `\n\n[extension:${name}]\n${text}`,
                      )
                      .join(""),
                ),
                Effect.mapError((cause) => ({
                  _tag: "MuleError" as const,
                  phase: "model" as const,
                  message: "Extension prompt is unavailable",
                  cause,
                })),
              ),
            messages: workingMessages,
            resume: continuation,
            ...calls,
            interruptedCalls: interrupted,
            tools,
            redactToolResult: toolResultRedaction(
              options.store,
              jsonValueCodec,
            ),
            getSteeringMessages: () =>
              takeSessionControls(options.store, controls).pipe(
                Effect.map((taken) => taken.map(({ message }) => message)),
                Effect.mapError(controlFailure),
              ),
            awaitSteering: (which) =>
              awaitSessionControls(options.store, { ...controls, which }).pipe(
                Effect.mapError(controlFailure),
              ),
            getFollowUpMessages: replyOwed,
            prepareNextTurn: (turn) =>
              betweenTurns(turn.context, turn.newMessages.length).pipe(
                Effect.mapError((error): MuleError => ({
                  _tag: "MuleError",
                  phase: "control",
                  message: error.message,
                })),
              ),
            onRetry: (event) => {
              if (event.type === "retry_scheduled")
                options.observeTurn?.({
                  sessionId: accepted.sessionId,
                  workId: prepared.command.entry.workId,
                  phase: "retry",
                  attempt: event.attempt,
                });
              if (
                custody.isStopping() &&
                event.type === "retry_finished" &&
                !event.success
              )
                return Effect.void;
              if (event.type === "retry_attempt_started")
                waitsForCredit = false;
              if (event.type === "retry_scheduled" && waitsForCredit)
                creditWaits += 1;
              if (event.type === "retry_finished") {
                if (!event.success)
                  failedModelAttempts = event.attempt + 1 - creditWaits;
                creditWaits = 0;
              }
              const recorded = recordLiveRetryEvent(
                options.store,
                accepted,
                toLiveRetryEvent(event, retriedModel),
                event.turn,
              );
              if (event.type !== "retry_scheduled") return recorded;
              const { leftCalls } = acquired;
              const summarized = recorded.pipe(
                Effect.andThen(ownSummary.ended),
              );
              return waitsForCredit && leftCalls !== undefined
                ? summarized.pipe(
                    Effect.andThen(
                      leftCalls.settled.pipe(Effect.mapError(controlFailure)),
                    ),
                  )
                : summarized;
            },
          };
          const recover = options.tools?.recoverInterruptedTool;
          if (recover !== undefined)
            Object.assign(input, {
              recoverInterruptedTool: (
                call: Parameters<
                  NonNullable<MuleRunInput["recoverInterruptedTool"]>
                >[0],
              ) =>
                recover({ sessionId: prepared.command.sessionId, call }).pipe(
                  Effect.mapError((cause): MuleError => ({
                    _tag: "MuleError",
                    phase: "control",
                    message: "Interrupted tool recovery failed",
                    cause,
                  })),
                ),
            });
          return muleEffect
            .run(
              acquired.stream === undefined
                ? input
                : { ...input, stream: acquired.stream },
              listener,
            )
            .pipe(
              Effect.onExit((exit) => {
                if (failedEnd === undefined) return Effect.void;
                if (Exit.isSuccess(exit)) {
                  const cause =
                    exit.value.modelLimitReason ??
                    acquired.failureReason?.(exit.value.message) ??
                    returnedFailureReason(exit.value, () =>
                      shorteningState(
                        readSessionContextPath(options.store, {
                          sessionId: prepared.command.sessionId,
                          workId: prepared.command.entry.workId,
                        }),
                        prepared.command.entry.workId,
                      ),
                    );
                  failureReason = (
                    failedModelAttempts > 1 &&
                    exit.value.modelLimitReason === undefined &&
                    acquired.rejection?.(exit.value.message)?.code !==
                      "usage-limit-reached"
                      ? `The model failed ${String(failedModelAttempts)} times on this conversation: ${cause}`
                      : cause
                  ).slice(0, 200);
                  return recorder(failedEnd, failureReason);
                }
                const error = Cause.findErrorOption(exit.cause);
                return recorder(
                  failedEnd,
                  Option.isNone(error)
                    ? unavailableRunReason({
                        runId: failedEnd.run.value,
                        provider: acquired.model.provider,
                        model: acquired.model.id,
                      })
                    : error.value.message === retriesSpentByRestarts
                      ? restartedTooOften
                      : error.value.phase === "model"
                        ? `model:rejected: ${error.value.message}`.slice(0, 200)
                        : `runtime:rejected: ${rejectedRun(error.value).diagnostic}`,
                );
              }),
              Effect.mapError((error) =>
                error.phase === "model"
                  ? new ShiitakeError(
                      "model",
                      "rejected",
                      error.message,
                      undefined,
                      error,
                    )
                  : rejectedRun(error),
              ),
            );
        },
      });
      return { run, failureReason };
    }),
  );
}

/**
 * Run one accepted compaction request: the run's model acquisition and the
 * Session's one compaction commit, with no model turn and no tools.
 */
export function runAcceptedCompaction(
  options: ShiitakeEffectOptions,
  prepared: PreparedSessionRun,
  compactionHandoff: CompactionHandoffV0 | undefined,
  custody: RunCustody,
): Effect.Effect<ManualCompactionOutcome, ShiitakeError> {
  return Effect.scoped(
    Effect.gen(function* () {
      yield* loadSessionRedaction(options.store);
      const { acquired, path } = yield* acquireRunModel(
        options,
        prepared,
        custody,
      );
      const entry = prepared.command.entry;
      return yield* compactSession({
        cleanup: {
          graceMs: runFinalizerGraceMs,
          onUndrained: Effect.sync(() => {
            custody.released = false;
          }),
        },
        store: options.store,
        sessionId: prepared.command.sessionId,
        workId: entry.workId,
        model: acquired.model,
        reasoning: prepared.modelPreference?.reasoning,
        stream: acquired.stream,
        retryable: acquired.retryable,
        notSent: acquired.notSent,
        observeTurn: options.observeTurn,
        agentLine: options.meta?.agentLine,
        handoff: compactionHandoff,
        settings: openCompactionSettings(options.compaction)(acquired.model),
        path,
        instructions: isCompactCommand(entry) ? entry.instructions : undefined,
      });
    }),
  );
}
