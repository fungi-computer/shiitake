import { type CommandSettlement } from "@fungi.computer/session-wire";
import { type Json as HostJson } from "@fungi.computer/session-wire/extensions";
import * as Effect from "effect/Effect";
import type { BirdDogMail } from "@fungi.computer/bird-dog";
import type { VerifiedAgentReply } from "./internal/woodstock/index.js";
import type { BirdDogEffect } from "@fungi.computer/bird-dog/effect";

import type { Accepted } from "@fungi.computer/session-wire";
import type { ShiitakeError } from "@fungi.computer/session-wire/errors";
import type {
  ShiitakeEffectOptions,
  ShiitakeEffectOwner,
} from "./internal/effect-contracts.js";
import type { SqliteOwner } from "./internal/contracts.js";
import {
  readSessionFactPage,
  readSessionInbox,
  readStoredSessionAttention,
  readStoredSessionParent as readParentFromStore,
} from "./internal/woodstock/index.js";

export type {
  InstructionSnapshot,
  InstructionSource,
  ModelAcquisition,
  NotSentReason,
  ModelDescription,
  ModelSource,
  RuntimeHost,
  RuntimePendingWork,
  SqliteCursor,
  SqliteOwner,
  SqliteValue,
  SqliteRow,
  GrantsDelivery,
  GrantsDeliveryResult,
  ShiitakeOptions,
  HoldRepeat,
  HoldToolCall,
  ToolAccess,
  ToolSource,
} from "./internal/contracts.js";
export type {
  InstructionSourceEffect,
  ModelAcquisitionEffect,
  ModelSourceEffect,
  RuntimeHostEffect,
  ShiitakeEffectOptions,
  ShiitakeEffectOwner,
  ToolSourceEffect,
  InterruptedToolCall,
} from "./internal/effect-contracts.js";

export type {
  BorrowedCompactionViewV0,
  CompactionHandoffErrorV0,
  CompactionHandoffResultV0,
  CompactionHandoffV0,
  ExtensionGrantV0,
  ExtensionRosterV0,
  RosteredExtensionV0,
} from "./extensions.js";

/** Construct the canonical Effect-native Shiitake scaffold. */
export function make(
  options: ShiitakeEffectOptions,
): Effect.Effect<ShiitakeEffectOwner, ShiitakeError> {
  return Effect.promise(() => import("./internal/runtime-core.js")).pipe(
    Effect.flatMap(({ openRuntimeCore }) => openRuntimeCore(options)),
    Effect.map(({ agent }) => agent),
  );
}

/** Effect-native host composition with addressed mail kept off Session. */
export type ShiitakeEffectHost = Readonly<{
  /** Exact work provenance for host authority checks, including joined steers. */
  readWorkMeta: (
    sessionId: string,
    commandId: string,
  ) => Effect.Effect<HostJson | undefined, ShiitakeError>;
  /** Exact settled command facts; available only to the composing host. */
  readSettlement: (
    sessionId: string,
    commandId: string,
  ) => Effect.Effect<CommandSettlement | undefined, ShiitakeError>;
  agent: ShiitakeEffectOwner;
  /** Durably admit one addressed mail item through the host owner. */
  acceptMail: (
    mail: BirdDogMail,
    meta?: HostJson,
    reply?: VerifiedAgentReply,
    stageAcceptedNotice?: (mail: BirdDogMail) => void,
  ) => Effect.Effect<Accepted, ShiitakeError>;
}>;

/** Open the Effect-native host composition with addressed mail. */
export function openHost(
  options: ShiitakeEffectOptions,
  mailRoom: BirdDogEffect,
): Effect.Effect<ShiitakeEffectHost, ShiitakeError> {
  return Effect.promise(() => import("./internal/runtime-core.js")).pipe(
    Effect.flatMap(({ openRuntimeCore }) => openRuntimeCore(options, mailRoom)),
  );
}

export type {
  StoredSessionSummary,
  StoredSessionSummaryPage,
  StoredSessionSummaryRow,
} from "./internal/woodstock/index.js";

/**
 * Enumerate stored Sessions in bounded pages, including untouched rows, for readers
 * that hold only the store. Run status is not stored; use the Agent's
 * `listSessions` for it. `hasContent` distinguishes saved user work from an
 * untouched Session; hosts also consider their client drafts before hiding one.
 * An unreadable Session is its own `unavailable` row.
 */
export function readSessionSummaries(owner: SqliteOwner, after?: string) {
  return readSessionFactPage(owner, after);
}

/**
 * One page of saved conversations with their stored run state (needs_you,
 * running, errored, done), in tier then newest-activity order, read from the
 * store alone: no Agent runtime starts. The state is as the runtime last wrote
 * it, so it can lag work a stopped runtime left behind.
 */
export function readStoredSessionStates(owner: SqliteOwner, after?: string) {
  return readSessionInbox(owner, after);
}

/** One saved conversation's open attention items, read from the store alone. */
export function readStoredAttention(owner: SqliteOwner, sessionId: string) {
  return readStoredSessionAttention(owner, sessionId);
}

/** First-delegator identity, or null for a root Session; a failed read stays failed. */
export function readStoredSessionParent(owner: SqliteOwner, sessionId: string) {
  return readParentFromStore(owner, sessionId);
}

export { sqliteRowSchema } from "./internal/contracts.js";
export {
  readWoodstockStoreProtocol,
  upgradeWoodstockStore,
} from "./internal/woodstock/index.js";
