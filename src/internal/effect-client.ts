import type { InputSource } from "../input-source.js";
import {
  runSessionPromise,
  toPromiseAgent,
} from "@fungi.computer/session-wire/effect-client";
import { nanoid } from "@fungi.computer/cairn";
import { fromTypedSandbox } from "@fungi.computer/mycelium/typed-sandbox";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";

import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import { type Json } from "@fungi.computer/session-wire/extensions";
import type {
  ShiitakeEffectOwner,
  ShiitakeEffectOptions,
} from "./effect-contracts.js";
import type {
  GrantsDelivery,
  ShiitakeOwnerAgent,
  ShiitakeOptions,
} from "./contracts.js";

/** Adapt the host's Promise recovery hook; its failure is a typed Shiitake error. */
export function liftRecovery(
  recover: NonNullable<ShiitakeOptions["tools"]>["recoverInterruptedTool"] & {},
): NonNullable<
  NonNullable<ShiitakeEffectOptions["tools"]>["recoverInterruptedTool"]
> {
  return ({ sessionId, call }) =>
    Effect.tryPromise({
      try: (signal) => recover({ sessionId, call, signal }),
      catch: () =>
        new ShiitakeError(
          "runtime",
          "rejected",
          "Interrupted tool recovery failed",
        ),
    });
}

/** Adapt a Promise tool configuration for both initial open and reload. */
export function liftTools(
  toolSource: NonNullable<ShiitakeOptions["tools"]>,
): NonNullable<ShiitakeEffectOptions["tools"]> {
  const tools = {
    modules: toolSource.modules ?? [],
    sources: toolSource.sources ?? [],
    sandbox: fromTypedSandbox(toolSource.sandbox),
    access: toolSource.access ?? {},
  };
  const withSettlement =
    toolSource.onToolSettled === undefined
      ? tools
      : { ...tools, onToolSettled: toolSource.onToolSettled };
  const report = toolSource.onSandboxFailure;
  const reporting =
    report === undefined
      ? withSettlement
      : {
          ...withSettlement,
          onSandboxFailure: (event: Parameters<typeof report>[0]) =>
            Effect.promise(() => report(event)),
        };
  const recovering =
    toolSource.recoverInterruptedTool === undefined
      ? reporting
      : {
          ...reporting,
          recoverInterruptedTool: liftRecovery(
            toolSource.recoverInterruptedTool,
          ),
        };
  return toolSource.execution === undefined
    ? recovering
    : { ...recovering, execution: toolSource.execution };
}

/**
 * Run one synchronous owner Effect and return or throw its result. Only
 * store operations that never suspend use it.
 */
function runShiitakeSync<A, E>(effect: Effect.Effect<A, E>): A {
  const exit = Effect.runSyncExit(effect);
  if (Exit.isSuccess(exit)) return exit.value;
  const failure = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
  const error = failure ?? Cause.squash(exit.cause);
  throw error instanceof Error ? error : new Error(String(error));
}

/**
 * Adapt the in-process owner, keeping its host-only grants and metadata
 * surfaces; its metadata views share one address.
 */
export function toPromiseOwner(owner: ShiitakeEffectOwner): ShiitakeOwnerAgent {
  const address = `local:${nanoid()}`;
  return Object.freeze({
    ...toPromiseAgent(owner, address),
    prepareConfiguration: async (configuration) => {
      const next: Parameters<typeof owner.prepareConfiguration>[0] = {
        extensions: configuration.extensions,
      };
      if (configuration.tools !== undefined)
        Object.assign(next, { tools: liftTools(configuration.tools) });
      const prepared = await runSessionPromise(
        owner.prepareConfiguration(next),
      );
      return {
        commit: () => {
          runShiitakeSync(prepared.commit);
        },
        discard: () => runSessionPromise(prepared.discard),
      };
    },
    readAdmittedMeta: (sessionId, requestId) =>
      runSessionPromise(owner.readAdmittedMeta(sessionId, requestId)),
    grants: Object.freeze({
      deliver: (sessionId: string, delivery: GrantsDelivery) =>
        runShiitakeSync(owner.grants.deliver(sessionId, delivery)),
      read: (sessionId: string) =>
        runShiitakeSync(owner.grants.read(sessionId)),
    }),
    withMeta: (
      meta: Json | undefined,
      inputSource?: InputSource,
      continuesWorkRefs?: readonly (Readonly<{
        sessionId: string;
        commandId: string;
      }> | null)[],
    ) =>
      toPromiseAgent(
        owner.withMeta(meta, inputSource, continuesWorkRefs),
        address,
      ),
  });
}
