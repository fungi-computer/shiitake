import {
  DurableWakes,
  wellFormedSql,
} from "@fungi.computer/watchdog/cloudflare";
import type { CloudflareShiitakeState } from "./runtime-state.js";
import type { InputSource } from "./input-source.js";
import { runSessionPromise } from "@fungi.computer/session-wire/effect-client";
import { liftHostJobs } from "./internal/promise-facade.js";
import { liftRecovery } from "./internal/effect-client.js";
import type {
  ShiitakeHostJobs,
  ShiitakeOptions,
} from "./internal/contracts.js";
import { type CommandSettlement } from "@fungi.computer/session-wire";
import type { BirdDogMail } from "@fungi.computer/bird-dog";
import type { VerifiedAgentReply } from "./internal/woodstock/index.js";
import type { BirdDogEffect } from "@fungi.computer/bird-dog/effect";
import type { Accepted } from "@fungi.computer/session-wire";
import type {
  ColdSessionPage,
  ColdSessionPageRequest,
} from "./cold-sessions.js";
import type { HostMetaOptions } from "@fungi.computer/session-wire/host-meta";
import { DurableObject } from "cloudflare:workers";
import type {
  CapabilitySource,
  ExecutionOptions,
  ModuleRegistration,
  Sandbox,
} from "@fungi.computer/mycelium";
import { fromTypedSandbox } from "@fungi.computer/mycelium/typed-sandbox";
import * as Effect from "effect/Effect";
import * as Deferred from "effect/Deferred";
import * as Redacted from "effect/Redacted";
import { AsyncLocalStorage } from "node:async_hooks";
import {
  turnLeases,
  cloudflareTurnHeartbeatMs,
  TurnLeaseLost,
  TurnSlotReclaimed,
  type TurnLease,
  type TurnSlot,
  boundLoadedPictures,
} from "./internal/woodstock/index.js";

import type { ExtensionRosterV0 } from "./extensions.js";
import { type Json } from "@fungi.computer/session-wire/extensions";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import { ReplyFanOutError } from "./internal/run-failure-reason.js";
import {
  createSessionHttpRoutes,
  type SessionHttpEnv,
} from "@fungi.computer/session-wire/http-routes";
import { Hono } from "hono";
import type {
  InstructionSource,
  ModelSource,
  GrantsDelivery,
  GrantsDeliveryResult,
  ShiitakeOwnerAgent,
  SqliteOwner,
  StoragePressureCheck,
  CompactionOptions,
  HoldToolCall,
  ToolAccess,
  ToolSource,
} from "./internal/contracts.js";
import { toPromiseOwner } from "./internal/effect-client.js";
import type {
  RuntimeHostEffect,
  ShiitakeEffectOptions,
  ToolSourceEffect,
} from "./internal/effect-contracts.js";
import {
  acquireInstructionPromise,
  rejectInstructions,
} from "./internal/instruction-acquisition.js";
import { adaptModelSource } from "./internal/model-acquisition.js";
import { PassEnded } from "./internal/run-scope.js";
import { liftRedaction } from "./internal/redaction.js";
import { decodeClientSessionId } from "@fungi.computer/session-wire/client-boundary";
import {
  deliverSessionGrants,
  prepareSessionGrants,
  pruneSessionInboxTombstones,
  readColdSessionPage,
  readSessionInboxChanges,
  readSessionSummary,
  readSessionInboxSummary,
  readRecentFailedRuns,
  type SessionInboxChanges,
} from "./internal/woodstock/index.js";

export {
  InstructionStepError,
  type InstructionStepDiagnostic,
} from "./internal/instruction-acquisition.js";
export type { SessionInboxChanges } from "./internal/woodstock/index.js";
export type {
  ColdSessionPage,
  ColdSessionPageRequest,
  ColdSessionRow,
} from "./cold-sessions.js";
export type {
  GrantsDelivery,
  GrantsDeliveryResult,
  ShiitakeOwnerAgent,
  HoldRepeat,
  HoldToolCall,
  ToolAccess,
} from "./internal/contracts.js";

/**
 * Deliver one Session's grants into a Cloudflare owner's own storage,
 * synchronously, whether or not its runtime is open; the very next tool call
 * reads it. A plain function, not a Durable Object method, so no other
 * Durable Object can call it over RPC: only code running inside the owner,
 * holding its storage, delivers grants.
 */
export function deliverSessionGrantsToStorage(
  storage: SqliteOwner,
  sessionId: string,
  delivery: GrantsDelivery,
): GrantsDeliveryResult {
  return storage.transactionSync(() => {
    prepareSessionGrants(storage);
    return deliverSessionGrants(
      storage,
      decodeClientSessionId(sessionId),
      delivery,
    );
  });
}

export type { CloudflareShiitakeState } from "./runtime-state.js";

/** Non-empty Mycelium capabilities supplied by a Cloudflare host. */
export type CloudflareShiitakeTools = Readonly<{
  modules?: readonly ModuleRegistration[];
  sources?: readonly CapabilitySource[];
  sandbox: Sandbox;
  /** Host-owned limit for one `execute` run, such as its total deadline. */
  execution?: ExecutionOptions;
  /**
   * The Agent-wide access defaults for every tool of the run, as data. A
   * Session's grants the host delivered with the owner's `grants.deliver` override
   * the default key by key. Mycelium reads them at every call; Shiitake never
   * interprets them. Absent is full access.
   */
  access?: ToolAccess;
  /** The host's last word on each tool call, for the work making it. */
  hold?: HoldToolCall;
  recoverInterruptedTool?: ToolSource["recoverInterruptedTool"];
  onToolSettled?: ToolSource["onToolSettled"];
}>;

/**
 * Durable host work that shares Shiitake's one native alarm, such as a
 * host-owned delivery outbox. Shiitake never interprets it.
 */
export type CloudflareHostWork = Readonly<{
  /** Read synchronously inside the alarm transaction. */
  pending: () => Readonly<{ due: boolean; nextWakeAt: number | null }>;
  /** One bounded pass per durable wake; modules start without waiting for each other. */
  run: () => Promise<void>;
}>;

/** Host jobs use a separate slot in Shiitake's one Watchdog and native alarm. */
export type CloudflareHostJobs = ShiitakeHostJobs;

/** ACP's maintained transport, supplied by the host without a package cycle. */
export type CloudflareShiitakeAcpServer = Readonly<{
  /**
   * Forward an authenticated ACP HTTP request to the maintained SDK server,
   * with the metadata the host's middleware attached to it.
   */
  handleRequest: (
    request: Request,
    meta: Json | undefined,
  ) => Promise<Response>;
}>;

/** Cloudflare host inputs; the model owner resolves one frozen run selection. */
export type CloudflareShiitakeOptions = Readonly<{
  /**
   * The schema of the opaque metadata this host attaches to prompts and
   * operator lines. Shiitake checks, stores and returns it; it never reads it.
   */
  meta?: HostMetaOptions;
  /** Ask the host before an extension sends a repeating prompt again. */
  holdRepeat?: ShiitakeEffectOptions["holdRepeat"];
  model: ModelSource;
  instructions: InstructionSource;
  tools?: readonly [] | CloudflareShiitakeTools;
  /**
   * The host's storage-pressure check for this Durable Object; absent never
   * refuses for storage pressure. The budget and thresholds are the host's.
   */
  storagePressure?: StoragePressureCheck;
  /** Synchronously remove host receipts on permanent Session deletion. */
  deleteSessionReceipts?: ShiitakeOptions["deleteSessionReceipts"];
  /** Host-owned synchronous check at the single new-work admission door. */
  admission?: Readonly<{
    /** Check the host's current flag synchronously inside admission's transaction. */
    assertOpen: () => void;
  }>;
  /**
   * The memory this host runs in. Absent is `"isolate"`: a Worker's 128 MB, so
   * a read of a Session loads only its newest pictures, a run lets go of its
   * oldest answered ones, and the model is told the older ones are no longer
   * sent. `"machine"` is a runtime with no such limit, which keeps every picture.
   */
  memory?: "isolate" | "machine";
  /** Compaction budgets; absent uses Pi's defaults for every model. */
  compaction?: CompactionOptions;
  /** Content-free observations from the shared turn owner. */
  observeTurn?: ShiitakeOptions["observeTurn"];
  /** The host's Vault redaction; absent means this host stores no values. */
  redaction?: ShiitakeOptions["redaction"];
  /** The host's explicit extension roster and grants; there is no default. */
  extensions: ExtensionRosterV0;
  /**
   * Owner startup work, such as extension commands or storing Session grants,
   * finishes before any durable run or host work is recovered.
   */
  initialize?: (agent: ShiitakeOwnerAgent) => Promise<void>;
  /** Independent host work kept alive by the same alarm; absent means none. */
  hostWork?: readonly CloudflareHostWork[];
  /** Optional host lane in the same Watchdog; use hostWork for due retries. */
  hostJobs?: CloudflareHostJobs;
  /** Host-owned addressed mail and settlement replies; absent disables mail. */
  mailRoom?: BirdDogEffect;
  /**
   * Lazily open ACP over the owned in-process handle. The host authorizes
   * ingress and supplies its context policy. ACP borrows this handle: closing
   * a protocol connection must release its watches, never close the runtime.
   * Absent means `/acp` is unavailable.
   */
  acp?: (agent: ShiitakeOwnerAgent) => Promise<CloudflareShiitakeAcpServer>;
}>;

function runtimeFailure(
  cause: "closed" | "unavailable",
  message: string,
): ShiitakeError {
  return new ShiitakeError("runtime", cause, message);
}

function earliest(a: number | null, b: number | null): number | null {
  if (a === null) return b;
  return b === null ? a : Math.min(a, b);
}

/** Bounded backoff for a native alarm that failed outside any reconciliation. */
const ALARM_RETRY_BASE_MS = 1_000;
const ALARM_RETRY_CAP_MS = 30_000;

/** Exponential growth from one failed alarm attempt, never past the cap. */
function alarmRetryDelayMs(consecutiveFailures: number): number {
  return Math.min(
    ALARM_RETRY_BASE_MS * 2 ** (consecutiveFailures - 1),
    ALARM_RETRY_CAP_MS,
  );
}

/** A failing pass waits longer each time, from this first wait to the cap. */
const PASS_RETRY_BASE_MS = 5_000;
const PASS_RETRY_CAP_MS = 60_000;

/**
 * One line a host's log indexes: where the pass failed and the class of what
 * failed, never its message or any stored content.
 */
function reportFailure(
  input: Readonly<{
    cause: unknown;
    operation: "host-work.run" | "durable-wake.reconcile";
    moduleIndex?: number;
    retryInMs?: number;
  }>,
) {
  return Effect.suspend(() => {
    const { cause, ...detail } = input;
    const failure = cause instanceof Error ? cause : undefined;
    const owned = cause instanceof ShiitakeError ? cause : undefined;
    const thrown =
      owned?.underlying instanceof Error ? owned.underlying : failure;
    const line = {
      boundary: owned?.boundary ?? "runtime",
      errorName: thrown?.name.slice(0, 64) ?? "NonErrorThrown",
      ...detail,
    };
    const named =
      owned === undefined ? line : { ...line, category: owned.cause };
    return Effect.logError("shiitake_reconciliation_failed").pipe(
      Effect.annotateLogs(
        owned instanceof ReplyFanOutError
          ? { ...named, reason: owned.reason }
          : named,
      ),
    );
  });
}

/** One native alarm protects queued and executing owner-local work. */
function runtimeHost(
  state: CloudflareShiitakeState,
  hostWork: readonly CloudflareHostWork[] = [],
  startup: Effect.Effect<boolean>,
) {
  let alarm: (() => Promise<void>) | undefined;
  let wake: Effect.Effect<void, ShiitakeError> | undefined;
  const runtime: RuntimeHostEffect = {
    bind: ({ reconcile, reconcileHost, pendingWork }) =>
      Effect.sync(() => {
        let closed = false;
        const isClosed = () => closed;
        let mutationVersion = Symbol();
        let mutationNeedsPass = false;
        const leases = turnLeases(state.storage);
        leases.retirePreviousOwner();
        const turnContext = new AsyncLocalStorage<{
          slot: TurnSlot;
          lease: TurnLease;
        }>();
        let notifyAlarm: ((event: "wake" | "state") => void) | undefined;
        let runningAlarm: { task: Promise<void> } | undefined;

        // All arms below run in the lease/acceptance owner's native transaction.
        // Joining that transaction avoids nesting native asynchronous transactions.
        const wakes = new DurableWakes({
          storage: {
            getAlarm: () => state.storage.getAlarm(),
            setAlarm: (due) => state.storage.setAlarm(due),
            deleteAlarm: () => state.storage.deleteAlarm(),
            transaction: (body) => body(),
          },
          sources: [
            {
              // Lease and retry selection belongs to Shiitake; native arbitration does not.
              next: async () => {
                if (closed) return null;
                const owned = await runSessionPromise(pendingWork);
                const host = hostWork.reduce<
                  ReturnType<CloudflareHostWork["pending"]>
                >(
                  (pending, work) => {
                    const next = work.pending();
                    return {
                      due: pending.due || next.due,
                      nextWakeAt: earliest(pending.nextWakeAt, next.nextWakeAt),
                    };
                  },
                  { due: false, nextWakeAt: null },
                );
                const held = passes
                  .map(({ name }) => leases.read(name))
                  .reduce<number | null>(
                    (due, lease) => earliest(due, lease?.deadline ?? null),
                    null,
                  );
                const now = Date.now();
                const retries = passes.flatMap(({ retryAt }) =>
                  retryAt === undefined ? [] : [retryAt],
                );
                const soon = now + PASS_RETRY_BASE_MS;
                const retryDue =
                  retries.length === 0
                    ? null
                    : Math.max(now + 1, Math.min(...retries));
                const future = (at: number | null) =>
                  at !== null && at > now ? at : null;
                // Another owner's wake time, held off when it is already past.
                const wakeAt = (at: number | null) =>
                  at === null ? null : (future(at) ?? soon);
                // A past host deadline belongs to the pass holding its lease.
                let due: number | null;
                if (held !== null) {
                  // Without a failing pass, any pending work is checked soon.
                  const waiting =
                    mutationNeedsPass ||
                    host.due ||
                    (retryDue === null ? owned.pending : owned.queued);
                  due = earliest(
                    held,
                    earliest(
                      earliest(
                        future(owned.nextWakeAt),
                        future(host.nextWakeAt),
                      ),
                      waiting ? soon : retryDue,
                    ),
                  );
                } else if (retryDue !== null)
                  // A pass that failed waits its own delay, which never
                  // pushes out another due wake. Unsettled records are what
                  // it retries, so only queued work counts as waiting.
                  due = earliest(
                    earliest(
                      retryDue,
                      mutationNeedsPass || host.due || owned.queued
                        ? soon
                        : null,
                    ),
                    earliest(wakeAt(owned.nextWakeAt), wakeAt(host.nextWakeAt)),
                  );
                else if (host.due) due = soon;
                else if (mutationNeedsPass || owned.pending) due = now + 1;
                else due = earliest(owned.nextWakeAt, host.nextWakeAt);
                return due === null ? null : { owner: "shiitake-runtime", due };
              },
              // The leased Agent/host turns drain separately so neither holds the other.
              drain: () => Promise.resolve(),
            },
          ],
        });
        const arm = (recoveryAt = Date.now() + 5_000) => wakes.poke(recoveryAt);
        const unavailable = (cause: unknown) =>
          new ShiitakeError(
            "runtime",
            "unavailable",
            "Shiitake durable wake is unavailable",
            undefined,
            cause,
          );
        const persistWake = Effect.tryPromise({
          try: () => state.storage.transaction(() => arm(Date.now())),
          catch: unavailable,
        });

        const hostPass = async (signal: AbortSignal) => {
          const failures: unknown[] = [];
          await Promise.all(
            hostWork.map(async (work, moduleIndex) => {
              signal.throwIfAborted();
              try {
                await work.run();
              } catch (error) {
                if (signal.aborted) throw error;
                await runSessionPromise(
                  reportFailure({
                    cause: error,
                    operation: "host-work.run",
                    moduleIndex,
                  }),
                );
                failures.push(error);
              }
            }),
          );
          if (failures.length > 0)
            throw new AggregateError(failures, "Host work failed");
        };
        function pass(
          name: TurnSlot,
          run: (signal: AbortSignal) => Promise<void>,
        ) {
          let active:
            | {
                lease: TurnLease;
                controller: AbortController;
                task: Promise<void>;
              }
            | undefined;
          let failures = 0;
          let retryAt: number | undefined;
          const backOff = () => {
            failures += 1;
            const delay = Math.min(
              PASS_RETRY_BASE_MS * 2 ** (failures - 1),
              PASS_RETRY_CAP_MS,
            );
            retryAt = Date.now() + delay;
            return delay;
          };
          const slot = {
            name,
            get active() {
              return active?.task;
            },
            get retryAt() {
              return retryAt;
            },
            stop() {
              active?.controller.abort();
            },
            schedule,
          };
          async function schedule(): Promise<void> {
            if (closed) return;
            // Claim and arm together, before running anything outside storage.
            const claimed = await state.storage.transaction(async () => {
              if (closed) return undefined;
              const claim = leases.claim(name, Date.now());
              if (claim !== undefined) await arm(claim.lease.deadline);
              else {
                const held = leases.read(name);
                if (held !== undefined) await arm(held.deadline);
              }
              // Claiming the delivered turn consumes its native wake. Leases
              // and pending work now choose the next recovery deadline.
              await wakes.fire();
              return claim;
            });
            if (claimed === undefined) return;
            const { lease, previous } = claimed;
            active?.controller.abort();
            if (previous !== undefined) {
              const error = new TurnSlotReclaimed(
                name,
                previous.generation,
                previous.deadline,
              );
              await runSessionPromise(
                Effect.logWarning("shiitake_turn_slot_reclaimed", error).pipe(
                  Effect.annotateLogs({
                    code: error.code,
                    slot: name,
                    generation: previous.generation,
                    deadline: previous.deadline,
                  }),
                ),
              );
            }
            const controller = new AbortController();
            const current = () => leases.owns(name, lease);
            let expire: ReturnType<typeof setTimeout> | undefined;
            let heartbeat: ReturnType<typeof setTimeout> | undefined;
            let stopped = false;
            const isStopped = () => stopped;
            const expired = new Promise<void>((resolve) => {
              const inspect = () => {
                const held = leases.read(name);
                if (
                  held?.generation !== lease.generation ||
                  held.deadline <= Date.now()
                ) {
                  resolve();
                  return;
                }
                expire = setTimeout(inspect, held.deadline - Date.now());
              };
              expire = setTimeout(inspect, lease.deadline - Date.now());
            });
            const pulse = async () => {
              if (isStopped()) return;
              try {
                const held = await state.storage.transaction(async () => {
                  const renewed = leases.renew(name, lease, Date.now());
                  if (renewed !== undefined) {
                    await arm(renewed.deadline);
                    await wakes.repair();
                  }
                  return renewed;
                });
                if (held === undefined) {
                  controller.abort();
                  return;
                }
                if (isStopped()) return;
                heartbeat = setTimeout(() => {
                  void pulse();
                }, cloudflareTurnHeartbeatMs);
              } catch (error) {
                controller.abort();
                await runSessionPromise(
                  Effect.logError(
                    "shiitake_turn_heartbeat_failed",
                    Redacted.make(error),
                  ),
                );
              }
            };
            heartbeat = setTimeout(() => {
              void pulse();
            }, cloudflareTurnHeartbeatMs);
            const task = Promise.resolve().then(async () => {
              const reconciledVersion = mutationVersion;
              try {
                if (
                  !(await runSessionPromise(startup, {
                    signal: controller.signal,
                  })) ||
                  isClosed() ||
                  !current()
                )
                  return;
                await turnContext.run({ slot: name, lease }, () =>
                  run(controller.signal),
                );
                if (closed || !current()) return;
                failures = 0;
                retryAt = undefined;
              } catch (error) {
                if (!current()) return;
                await runSessionPromise(
                  reportFailure({
                    cause: error,
                    operation: "durable-wake.reconcile",
                    retryInMs: backOff(),
                  }),
                );
              }
              if (!current()) return;
              await state.storage.transaction(async () => {
                if (!current()) return;
                leases.release(name, lease);
                mutationNeedsPass = reconciledVersion !== mutationVersion;
                if (!closed) await wakes.fire();
              });
            });
            // Only the alarm awaits this bounded task. A never-settling turn
            // leaves its durable stamp for the next alarm to reclaim and abort.
            const bounded = Promise.race([task, expired]);
            const running = { lease, controller, task: bounded };
            active = running;
            try {
              await bounded;
            } catch (error) {
              // A known failed pass has ended; it need not wait for lease
              // expiry. An unsettled pass keeps its stamp for alarm recovery.
              if (current()) {
                backOff();
                leases.release(name, lease);
              }
              throw error;
            } finally {
              if (expire !== undefined) clearTimeout(expire);
              stopped = true;
              clearTimeout(heartbeat);
              if (!current() && active === running) active = undefined;
            }
          }
          return slot;
        }
        const passes = [
          pass("agent", (signal) =>
            runSessionPromise(
              reconcile.pipe(
                Effect.provideService(PassEnded, () => signal.aborted),
              ),
              { signal },
            ),
          ),
          pass("host", async (signal) => {
            if (reconcileHost !== undefined)
              await runSessionPromise(reconcileHost, { signal });
            signal.throwIfAborted();
            await hostPass(signal);
          }),
        ];
        const requestWake = Effect.suspend(() =>
          closed
            ? Effect.fail(
                runtimeFailure("closed", "Shiitake runtime is closed"),
              )
            : persistWake.pipe(
                Effect.tap(() => Effect.sync(() => notifyAlarm?.("wake"))),
              ),
        );
        wake = requestWake;
        alarm = () => {
          if (closed)
            return Promise.reject(
              runtimeFailure("closed", "Shiitake runtime is closed"),
            );
          if (
            runningAlarm !== undefined &&
            passes.some(
              (slot) =>
                slot.active !== undefined &&
                (leases.read(slot.name)?.deadline ?? 0) > Date.now(),
            )
          ) {
            notifyAlarm?.("wake");
            return Promise.resolve();
          }
          const task = Promise.resolve().then(async () => {
            let notify: ((event: "wake" | "state") => void) | undefined;
            let dispatch = true;
            const inFlight = new Set<Promise<void>>();
            const failures: unknown[] = [];
            try {
              while (!closed) {
                if (failures.length > 0) throw failures[0];
                const requested = new Promise<"wake" | "state">((resolve) => {
                  notify = resolve;
                });
                notifyAlarm = notify;
                if (dispatch) {
                  for (const slot of passes) {
                    const scheduled = Promise.allSettled([
                      slot.schedule(),
                    ]).then((outcomes) => {
                      for (const outcome of outcomes)
                        if (outcome.status === "rejected")
                          failures.push(outcome.reason);
                      inFlight.delete(scheduled);
                      notifyAlarm?.("state");
                    });
                    inFlight.add(scheduled);
                  }
                }
                const settled = Promise.all(inFlight).then(
                  () => "settled" as const,
                );
                // This continuation belongs to the alarm. A request only
                // signals it, so delivery and Agent work remain independent.
                const due = await state.storage.getAlarm();
                let retryTimer: ReturnType<typeof setTimeout> | undefined;
                const dueWake = new Promise<"wake">((resolve) => {
                  if (due !== null)
                    retryTimer = setTimeout(
                      () => {
                        resolve("wake");
                      },
                      Math.max(0, due - Date.now()),
                    );
                });
                let next: "wake" | "state" | "settled";
                try {
                  next = await Promise.race([requested, settled, dueWake]);
                } finally {
                  if (retryTimer !== undefined) clearTimeout(retryTimer);
                }
                if (failures.length > 0) throw failures[0];
                if (next === "settled") break;
                dispatch = next === "wake";
              }
            } finally {
              if (notifyAlarm === notify) notifyAlarm = undefined;
              if (runningAlarm?.task === task) runningAlarm = undefined;
            }
          });
          runningAlarm = { task };
          return task;
        };
        return Object.freeze({
          commit: <A>(mutation: Effect.Effect<A, ShiitakeError>) =>
            Effect.suspend(() => {
              const fence = turnContext.getStore();
              return Effect.tryPromise({
                try: () =>
                  state.storage.transaction(async () => {
                    if (fence !== undefined)
                      leases.assertCurrent(fence.slot, fence.lease, Date.now());
                    const result = await runSessionPromise(mutation);
                    if (fence !== undefined)
                      leases.assertCurrent(fence.slot, fence.lease, Date.now());
                    // Invalidate before the transaction returns, including a lost
                    // commit acknowledgement. Rollback may cause one extra wake.
                    mutationVersion = Symbol();
                    mutationNeedsPass = true;
                    await arm(Date.now());
                    return result;
                  }),
                catch: (error) =>
                  error instanceof ShiitakeError ? error : unavailable(error),
              }).pipe(
                Effect.tapError((error) =>
                  error instanceof TurnLeaseLost
                    ? Effect.logWarning("shiitake_turn_commit_refused").pipe(
                        Effect.annotateLogs({
                          code: "turn_lease_lost",
                          slot: error.slot,
                          generation: error.generation,
                        }),
                      )
                    : Effect.void,
                ),
              );
            }),
          requestWake,
          close: Effect.suspend(() => {
            closed = true;
            for (const slot of passes) slot.stop();
            return Effect.tryPromise({
              try: async () => {
                const active = passes.flatMap((slot) =>
                  slot.active === undefined ? [] : [slot.active],
                );
                const outcomes = await Promise.allSettled(active);
                const failures: unknown[] = [];
                for (const outcome of outcomes) {
                  if (outcome.status === "rejected")
                    failures.push(outcome.reason);
                }
                if (failures.length > 0)
                  throw new AggregateError(failures, "Runtime close failed");
              },
              catch: unavailable,
            });
          }),
        });
      }),
  };
  return {
    runtime,
    wake: () =>
      wake ??
      Effect.fail(
        runtimeFailure("unavailable", "Shiitake runtime is not bound"),
      ),
    alarm: () =>
      alarm === undefined
        ? Promise.reject(
            runtimeFailure("unavailable", "Shiitake runtime is not bound"),
          )
        : alarm(),
  };
}

function configuredTools(
  tools: CloudflareShiitakeOptions["tools"],
): ToolSourceEffect | undefined {
  if (tools === undefined || !("sandbox" in tools)) return undefined;
  const base = {
    modules: tools.modules ?? [],
    sources: tools.sources ?? [],
    sandbox: fromTypedSandbox(tools.sandbox),
    access: tools.access ?? {},
  };
  const configured =
    tools.hold === undefined ? base : { ...base, hold: tools.hold };
  const withSettlement =
    tools.onToolSettled === undefined
      ? configured
      : { ...configured, onToolSettled: tools.onToolSettled };
  const withRecovery =
    tools.recoverInterruptedTool === undefined
      ? withSettlement
      : {
          ...withSettlement,
          recoverInterruptedTool: liftRecovery(tools.recoverInterruptedTool),
        };
  return tools.execution === undefined
    ? withRecovery
    : { ...withRecovery, execution: tools.execution };
}

function effectOptions(
  state: CloudflareShiitakeState,
  options: CloudflareShiitakeOptions,
  runtime: RuntimeHostEffect,
): ShiitakeEffectOptions {
  const tools = configuredTools(options.tools);
  const base: Omit<ShiitakeEffectOptions, "tools"> = {
    store: state.storage,
    runtime,
    extensions: options.extensions,
    instructions: {
      load: ({ sessionId, commandId, track }) =>
        acquireInstructionPromise(
          (signal) =>
            options.instructions.load({ sessionId, commandId, signal }),
          (cause) =>
            rejectInstructions("Instruction acquisition failed", cause),
          track,
        ),
    },
    model: adaptModelSource(options.model),
  };
  if (options.hostJobs !== undefined)
    Object.assign(base, { hostJobs: liftHostJobs(options.hostJobs) });
  if (options.meta !== undefined) Object.assign(base, { meta: options.meta });
  if (options.holdRepeat !== undefined)
    Object.assign(base, { holdRepeat: options.holdRepeat });
  if (options.storagePressure !== undefined)
    Object.assign(base, { storagePressure: options.storagePressure });
  if (options.deleteSessionReceipts !== undefined)
    Object.assign(base, {
      deleteSessionReceipts: options.deleteSessionReceipts,
    });
  if (options.admission !== undefined)
    Object.assign(base, { admission: options.admission });
  if (options.observeTurn !== undefined)
    Object.assign(base, { observeTurn: options.observeTurn });
  if (options.compaction !== undefined)
    Object.assign(base, { compaction: options.compaction });
  if (options.redaction !== undefined)
    Object.assign(base, { redaction: liftRedaction(options.redaction) });
  return tools === undefined ? base : { ...base, tools };
}

/** Cloudflare host lifecycle; alarm forwarding stays outside the neutral client. */
export type CloudflareShiitake = ShiitakeOwnerAgent &
  Readonly<{
    /** Exact work provenance for host authority checks, including joined steers. */
    readWorkMeta: (
      sessionId: string,
      commandId: string,
    ) => Promise<Json | undefined>;
    /** Everybody whose words entered a Session, as the host's `meta.writer` named them. */
    readWriters: (sessionId: string) => Promise<readonly string[]>;
    /** Read durable queued/running Session or unresolved delegated work in the
     * host's SQLite transaction, immediately before changing archived state.
     * A confirmed remote settlement must be recorded locally first; unavailable
     * remote settlement remains busy, not idle. Never use an in-memory counter.
     */
    busySync: () =>
      | Readonly<{ kind: "session"; sessionId: string; commandId: string }>
      | Readonly<{
          kind: "delegation";
          agentId: string;
          sessionId: string;
          commandId: string;
        }>
      | undefined;
    /** Exact settled command facts, outside the neutral Session transport. */
    readSettlement: (
      sessionId: string,
      commandId: string,
    ) => Promise<CommandSettlement | undefined>;
    /**
     * Admit host-authorized mail, preserving its parent address and opaque
     * metadata. `reply` is the host's authentication of a delegated reply.
     */
    acceptMail: (
      mail: BirdDogMail,
      meta?: Json,
      reply?: VerifiedAgentReply,
      stageAcceptedNotice?: (mail: BirdDogMail) => void,
      /** Grants for a new Session, written in the acceptance transaction. */
      sessionGrantDelivery?: (sessionId: string) => GrantsDelivery,
    ) => Promise<Accepted>;
    /** Deliver the native owner alarm to the bound runtime. */
    alarm: () => Promise<void>;
    /** Persist an immediate wake without executing a turn in the calling request. */
    wake: () => Promise<void>;
    /** Snapshot actual live executors, independent of instruction leases. */
    activeSessions: () => Promise<readonly string[]>;
    /** Abort each currently executing Session through its ordinary cancellation door. */
    abortActive: () => Promise<void>;
  }>;

/** Construct Shiitake over one Durable Object's SQLite and lifetime. */
/**
 * The state with its storage named for Woodstock's refusals after the
 * Durable Object's id, when it has one. Its owner and every reader of it
 * share this one storage object, so the name travels with the owner, and so
 * does the replacement of half an emoji in stored text.
 */
function namedState(state: CloudflareShiitakeState): CloudflareShiitakeState {
  const { id, storage } = state;
  if (id === undefined || storage.storeName !== undefined) return state;
  return {
    id,
    waitUntil: (task) => {
      state.waitUntil(task);
    },
    storage: {
      sql: wellFormedSql(storage.sql),
      transactionSync: (operation) => storage.transactionSync(operation),
      transaction: (body) => storage.transaction(body),
      getAlarm: (alarmOptions) => storage.getAlarm(alarmOptions),
      setAlarm: (time, alarmOptions) => storage.setAlarm(time, alarmOptions),
      deleteAlarm: (alarmOptions) => storage.deleteAlarm(alarmOptions),
      storeName: `Durable Object ${id.toString()}`,
    },
  };
}

/**
 * Open Shiitake over one Durable Object's storage. It resolves once the runtime
 * is started and `initialize` has run; if `initialize` throws, the runtime is
 * closed and the error is rethrown.
 */
export function makeCloudflareShiitake(
  unnamed: CloudflareShiitakeState,
  options: CloudflareShiitakeOptions,
): Promise<CloudflareShiitake> {
  const state = namedState(unnamed);
  if (options.memory !== "machine") boundLoadedPictures(state.storage);
  const startup = Deferred.makeUnsafe<boolean>();
  const host = runtimeHost(state, options.hostWork, Deferred.await(startup));
  const coreOptions = effectOptions(state, options, host.runtime);
  return import("./internal/runtime-core.js")
    .then(({ openRuntimeCore }) =>
      runSessionPromise(openRuntimeCore(coreOptions, options.mailRoom, "fail")),
    )
    .then(
      async ({
        agent,
        activeSessions,
        busySync,
        acceptMail,
        readSettlement,
        readWorkMeta,
        readWriters,
      }) => {
        const handle = toPromiseOwner(agent);
        try {
          await options.initialize?.(handle);
        } catch (cause) {
          await runSessionPromise(Deferred.succeed(startup, false));
          await runSessionPromise(agent.close);
          throw cause;
        }
        await runSessionPromise(Deferred.succeed(startup, true));
        return Object.freeze({
          ...handle,
          readSettlement: (sessionId: string, commandId: string) =>
            runSessionPromise(readSettlement(sessionId, commandId)),
          readWorkMeta: (sessionId: string, commandId: string) =>
            runSessionPromise(readWorkMeta(sessionId, commandId)),
          readWriters: (sessionId: string) =>
            runSessionPromise(readWriters(sessionId)),
          acceptMail: (
            mail: BirdDogMail,
            meta?: Json,
            reply?: VerifiedAgentReply,
            stageAcceptedNotice?: (mail: BirdDogMail) => void,
            sessionGrantDelivery?: (sessionId: string) => GrantsDelivery,
          ) => {
            if (options.mailRoom === undefined)
              return Promise.reject(
                runtimeFailure("unavailable", "Addressed mail is unavailable"),
              );
            return runSessionPromise(
              acceptMail(
                mail,
                meta,
                reply,
                stageAcceptedNotice,
                sessionGrantDelivery,
              ),
            );
          },
          alarm: host.alarm,
          wake: () => runSessionPromise(host.wake()),
          activeSessions: () => runSessionPromise(activeSessions),
          busySync,
          abortActive: async () => {
            for (const sessionId of await runSessionPromise(activeSessions))
              await runSessionPromise(agent.session(sessionId).abort);
          },
        });
      },
      async (cause: unknown) => {
        await runSessionPromise(Deferred.succeed(startup, false));
        throw cause;
      },
    );
}

/** Owns runtime opening, HTTP/ACP transport, inbox observation and alarm recovery. */
export abstract class ShiitakeOwner<
  Env,
  State extends CloudflareShiitakeState = CloudflareShiitakeState,
> {
  constructor(
    protected readonly ctx: State,
    protected readonly env: Env,
  ) {}
  private agentPromise: Promise<CloudflareShiitake> | undefined;
  private openAcp: CloudflareShiitakeOptions["acp"];
  #named: CloudflareShiitakeState | undefined;
  /** This owner's state, its storage named once for Woodstock's refusals. */
  private get named(): CloudflareShiitakeState {
    return (this.#named ??= namedState(this.ctx));
  }
  private acpServer: Promise<CloudflareShiitakeAcpServer> | undefined;
  /** Consecutive native alarm failures; reset on the next successful alarm. */
  private alarmFailures = 0;
  private readonly routes = createSessionHttpRoutes(
    async (sessionId, meta, request) => {
      const agent = await this.shiitake();
      return agent
        .withMeta(meta, this.inputSourceForRequest(request))
        .session(sessionId);
    },
    async (after) => (await this.shiitake()).listSessions(after),
    async (requestId) => (await this.shiitake()).createSession(requestId),
    async (sessionId) => (await this.shiitake()).deleteSession(sessionId),
    async (meta, request) =>
      (await this.shiitake()).withMeta(
        meta,
        this.inputSourceForRequest(request),
      ).extensions,
    async () => (await this.shiitake()).capabilities(),
  );

  /** The host attests who submitted this transport input; request bodies cannot set it. */
  protected inputSourceForRequest(request: Request): InputSource {
    void request;
    return "host";
  }

  /** Supply this agent's model, instructions, and optional capabilities. */
  protected abstract shiitakeOptions():
    CloudflareShiitakeOptions | Promise<CloudflareShiitakeOptions>;

  /** Borrow this owner's runtime directly; only the host owns its lifetime. */
  public async shiitake(): Promise<CloudflareShiitake> {
    // Publish the flight before loading options: concurrent cold requests
    // share both first-use imports and the runtime they configure.
    this.agentPromise ??= Promise.resolve().then(async () => {
      const options = await this.shiitakeOptions();
      this.openAcp = options.acp;
      return makeCloudflareShiitake(this.named, options);
    });
    try {
      return await this.agentPromise;
    } catch (error) {
      this.agentPromise = undefined;
      throw error;
    }
  }

  /** Stop live execution without constructing a cold owner's runtime. */
  public async abortActiveSessions(): Promise<void> {
    await (await this.agentPromise)?.abortActive();
  }

  /** Close owned resources before storage erasure; a cold owner has none. */
  public async closeShiitake(): Promise<void> {
    await (await this.agentPromise)?.close();
  }

  /** Indexed owner-local existence check; corrupt stored Sessions remain unavailable. */
  public async hasStoredSession(sessionId: string): Promise<boolean> {
    await this.shiitake();
    const inbox = readSessionInboxSummary(this.named.storage, sessionId);
    if (inbox === undefined || inbox.state === "unavailable") return false;
    return (
      (await runSessionPromise(
        readSessionSummary(this.named.storage, sessionId),
      )) !== undefined
    );
  }

  /** Bounded strict-after read of this Agent's changed inbox rows. */
  public async readInboxChanges(
    after: number,
    limit: number,
  ): Promise<SessionInboxChanges> {
    await this.shiitake();
    return readSessionInboxChanges(this.named.storage, after, limit);
  }

  /**
   * One bounded, read-only page of Sessions with stored bytes, last activity
   * and an idle flag, coldest first. The store keeper's only view of cold
   * Sessions; it carries no SQL, transaction or write.
   */
  public async readColdSessions(
    request: ColdSessionPageRequest,
  ): Promise<ColdSessionPage> {
    await this.shiitake();
    return await runSessionPromise(
      readColdSessionPage(this.named.storage, request),
    );
  }

  /** Newest failed run terminals (no content), for operator support reads. */
  public async readFailedRuns(limit: number) {
    await this.shiitake();
    return readRecentFailedRuns(this.named.storage, limit);
  }

  /** Latest inbox revision; read only after the owner has opened. */
  public readInboxRevision(): number {
    return readSessionInboxChanges(
      this.named.storage,
      Number.MAX_SAFE_INTEGER,
      0,
    ).latest;
  }

  /** Prune deletion deltas after every current member inbox has acknowledged them. */
  public pruneInboxTombstones(through: number): void {
    pruneSessionInboxTombstones(this.named.storage, through);
  }

  /** Persist a wake; the native alarm owns Agent and host reconciliation. */
  public async wakeRuntime(): Promise<void> {
    await (await this.shiitake()).wake();
  }

  /**
   * Native alarms reconstruct the owner without an incoming user request.
   * A construction or wake failure must not strand the claimed work on
   * platform alarm retries: it is caught, logged, and explicitly re-armed
   * with bounded backoff instead.
   */
  public async alarm(): Promise<void> {
    try {
      await (await this.shiitake()).alarm();
      this.alarmFailures = 0;
    } catch (error) {
      this.alarmFailures += 1;
      const attempt = this.alarmFailures;
      const retryInMs = alarmRetryDelayMs(attempt);
      const object = this.ctx.id?.name ?? this.ctx.id?.toString();
      await runSessionPromise(
        Effect.logError("shiitake_alarm_failed").pipe(
          Effect.annotateLogs({
            cause: error instanceof Error ? error.message : String(error),
            attempt,
            retryInMs,
            object,
          }),
        ),
      );
      try {
        await this.ctx.storage.setAlarm(Date.now() + retryInMs);
      } catch (rearmError) {
        // The platform's own alarm retry is the last resort if even this
        // explicit re-arm fails; surface it rather than fail silently.
        await runSessionPromise(
          Effect.logError("shiitake_alarm_rearm_failed").pipe(
            Effect.annotateLogs({
              cause:
                rearmError instanceof Error
                  ? rearmError.message
                  : String(rearmError),
              attempt,
              object,
            }),
          ),
        );
        throw error;
      }
    }
  }

  /** Serve Shiitake's complete transport without subclass routing. */
  private app: Hono<SessionHttpEnv> | undefined;

  /**
   * Shiitake's whole HTTP surface (Session routes and ACP) as one
   * Hono app. A host mounts it behind its own middleware, which alone may
   * set the `shiitakeMeta` variable.
   */
  protected shiitakeApp(): Hono<SessionHttpEnv> {
    return (this.app ??= new Hono<SessionHttpEnv>()
      .all("/acp", async (context) => {
        const agent = await this.shiitake();
        if (this.openAcp === undefined)
          return new Response(null, { status: 404 });
        const opening = (this.acpServer ??= this.openAcp(agent));
        let server: CloudflareShiitakeAcpServer;
        try {
          server = await opening;
        } catch (error) {
          if (this.acpServer === opening) this.acpServer = undefined;
          throw error;
        }
        return server.handleRequest(
          context.req.raw,
          context.get("shiitakeMeta"),
        );
      })
      .route("/", this.routes)
      // ACP failures reach the Durable Object caller unchanged,
      // as they did before the routes shared one app.
      .onError((error) => {
        throw error;
      }));
  }

  /** Serve one request through Shiitake's whole HTTP surface. */
  public async fetch(request: Request): Promise<Response> {
    return await this.shiitakeApp().fetch(request);
  }
}

/** Native Cloudflare entry points; all runtime lifetime belongs to the owner. */
export abstract class ShiitakeDO<Env> extends DurableObject<Env> {
  #owner: ShiitakeOwner<Env> | undefined;

  protected abstract shiitakeOptions():
    CloudflareShiitakeOptions | Promise<CloudflareShiitakeOptions>;

  protected runtimeOwner(): ShiitakeOwner<Env> {
    const options = () => this.shiitakeOptions();
    return (this.#owner ??= new (class extends ShiitakeOwner<Env> {
      protected override shiitakeOptions() {
        return options();
      }
    })(this.ctx, this.env));
  }

  protected shiitake() {
    return this.runtimeOwner().shiitake();
  }
  protected abortActiveSessions() {
    return this.runtimeOwner().abortActiveSessions();
  }
  protected closeShiitake() {
    return this.runtimeOwner().closeShiitake();
  }
  protected hasStoredSession(sessionId: string) {
    return this.runtimeOwner().hasStoredSession(sessionId);
  }
  protected readInboxChanges(after: number, limit: number) {
    return this.runtimeOwner().readInboxChanges(after, limit);
  }
  protected readFailedRuns(limit: number) {
    return this.runtimeOwner().readFailedRuns(limit);
  }
  protected readInboxRevision() {
    return this.runtimeOwner().readInboxRevision();
  }
  protected readColdSessions(request: ColdSessionPageRequest) {
    return this.runtimeOwner().readColdSessions(request);
  }
  protected pruneInboxTombstones(through: number) {
    this.runtimeOwner().pruneInboxTombstones(through);
  }
  protected wakeRuntime() {
    return this.runtimeOwner().wakeRuntime();
  }
  /** Reconcile due runtime and host work through the owner. */
  public override alarm() {
    return this.runtimeOwner().alarm();
  }
  /**
   * The host's own routes, in front of Shiitake's: return a response to answer
   * the request, or undefined to let Shiitake serve it. Absent means none.
   */
  protected hostFetch?(request: Request): Promise<Response> | undefined;
  /** Route an authenticated client request through the host's routes, then the owner. */
  public override fetch(request: Request) {
    return this.hostFetch?.(request) ?? this.runtimeOwner().fetch(request);
  }
}
