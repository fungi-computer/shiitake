import { type CommandSettlement } from "@fungi.computer/session-wire";
import { type Json } from "@fungi.computer/session-wire/extensions";
import type { BirdDogMail } from "@fungi.computer/bird-dog";
import type { VerifiedAgentReply } from "./woodstock/index.js";
import type { BirdDogEffect } from "@fungi.computer/bird-dog/effect";
import * as Effect from "effect/Effect";

import type { Accepted } from "@fungi.computer/session-wire";
import type { GrantsDelivery } from "./contracts.js";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import { composeAgentClose } from "./agent-close.js";
import { acceptAddressedMail, openCoordinator } from "./coordinator.js";
import type {
  ShiitakeEffectOptions,
  ShiitakeEffectOwner,
} from "./effect-contracts.js";
import { type SessionAgentEffect } from "@fungi.computer/session-wire/effect";
import {
  admitExtensionRosterV0,
  coreProtocolDigest,
} from "./extension-roster.js";
import { openRuntimeCoordinator } from "./runtime-coordinator.js";
import type { OwnerBusy } from "./runtime-coordinator.js";
import {
  resolveWorkMetadata,
  readCommandSettlement,
  readSessionWriters,
  prepareWoodstockSchema,
} from "./woodstock/index.js";

/** Private host composition with the addressed-mail ingress kept off Session. */
export type RuntimeCore = Readonly<{
  agent: ShiitakeEffectOwner;
  readSettlement: (
    sessionId: string,
    commandId: string,
  ) => Effect.Effect<CommandSettlement | undefined, ShiitakeError>;
  /** Exact work provenance for host authority checks, including joined steers. */
  readWorkMeta: (
    sessionId: string,
    commandId: string,
  ) => Effect.Effect<Json | undefined, ShiitakeError>;
  /** Everybody whose words entered a Session, as the host's `meta.writer` named them. */
  readWriters: (
    sessionId: string,
  ) => Effect.Effect<readonly string[], ShiitakeError>;
  /** Owner-local execution projection; never served by the remote client. */
  activeSessions: Effect.Effect<readonly string[]>;
  /** Synchronous archive blocker; the host supplies the enclosing transaction. */
  busySync: () => OwnerBusy | undefined;
  acceptMail: (
    mail: BirdDogMail,
    meta?: Json,
    reply?: VerifiedAgentReply,
    stageAcceptedNotice?: (mail: BirdDogMail) => void,
    sessionGrantDelivery?: (sessionId: string) => GrantsDelivery,
  ) => Effect.Effect<Accepted, ShiitakeError>;
}>;

/** Open Runtime Core, optionally joining its owner-local BirdDog mail room. */
export function openRuntimeCore(
  options: ShiitakeEffectOptions,
  mailRoom?: BirdDogEffect,
  runningAfterRestart: "resume" | "fail" = "resume",
): Effect.Effect<RuntimeCore, ShiitakeError> {
  return Effect.gen(function* () {
    const admitted = yield* admitExtensionRosterV0(options.extensions);
    const coreDigest = yield* coreProtocolDigest([]);
    yield* prepareWoodstockSchema(options.store);
    const runtime = yield* openRuntimeCoordinator(
      options,
      coreDigest,
      admitted,
      mailRoom,
      runningAfterRestart,
    );
    const ownerContext = yield* Effect.context();
    const coordinator = openCoordinator(options, runtime, ownerContext);
    const agent: SessionAgentEffect = Object.freeze({
      capabilities: coordinator.capabilities,
      session: coordinator.session,
      createSession: coordinator.createSession,
      deleteSession: coordinator.deleteSession,
      listSessions: coordinator.listSessions,
      extensions: coordinator.extensions,
      close: composeAgentClose(coordinator.close, runtime.close),
    });
    const owner: ShiitakeEffectOwner = Object.freeze({
      ...agent,
      prepareConfiguration: runtime.prepareConfiguration,
      readAdmittedMeta: coordinator.readAdmittedMeta,
      grants: coordinator.grants,
      withMeta: (meta, inputSource, continuesWorkRefs) => {
        const bound = coordinator.withMeta(
          meta,
          inputSource,
          continuesWorkRefs,
        );
        return Object.freeze({
          ...agent,
          session: bound.session,
          extensions: bound.extensions,
        });
      },
    });
    return Object.freeze({
      agent: owner,
      readSettlement: (sessionId, commandId) =>
        runtime.assertOpen.pipe(
          Effect.andThen(
            readCommandSettlement(options.store, sessionId, commandId),
          ),
        ),
      readWorkMeta: (sessionId, commandId) =>
        runtime.assertOpen.pipe(
          Effect.andThen(
            Effect.try({
              try: () =>
                resolveWorkMetadata(
                  options.store,
                  sessionId,
                  commandId,
                  options.meta,
                ),
              catch: (cause) =>
                new ShiitakeError(
                  "store",
                  "rejected",
                  "Work metadata could not be read",
                  undefined,
                  cause,
                ),
            }),
          ),
        ),
      readWriters: (sessionId) =>
        runtime.assertOpen.pipe(
          Effect.andThen(
            Effect.try({
              try: () => readSessionWriters(options.store, sessionId),
              catch: (cause) =>
                new ShiitakeError(
                  "store",
                  "rejected",
                  "Session writers could not be read",
                  undefined,
                  cause,
                ),
            }),
          ),
        ),
      activeSessions: runtime.activeSessions,
      busySync: runtime.busySync,
      acceptMail: (
        mail,
        meta,
        reply,
        stageAcceptedNotice,
        sessionGrantDelivery,
      ) =>
        acceptAddressedMail(
          runtime,
          mail,
          meta,
          reply,
          stageAcceptedNotice ??
            ((notice) => {
              if (mailRoom?.postMail === undefined)
                throw new Error("Recipient Agent mail outbox is unavailable");
              Effect.runSync(mailRoom.postMail(notice));
            }),
          sessionGrantDelivery,
        ),
    });
  });
}
