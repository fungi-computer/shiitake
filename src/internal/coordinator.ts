import { readEffectiveModel } from "./effective-model.js";
import type { InputSource } from "../input-source.js";
import { nanoid } from "@fungi.computer/cairn";
import { parseModelPreference } from "@fungi.computer/session-wire/model-preference";
import type { BirdDogMail } from "@fungi.computer/bird-dog";
import { acceptedNotice } from "@fungi.computer/bird-dog/effect";
import { FungiMessageMetaSchema } from "@fungi.computer/agar/agents";
import type { VerifiedAgentReply } from "./woodstock/index.js";
import * as Effect from "effect/Effect";
import type * as Context from "effect/Context";
import * as Option from "effect/Option";

import type {
  AbortCommand,
  Accepted,
  CompactCommand,
  BranchCommand,
  OperatorCommand,
  TitleCommand,
  CancelCommand,
  SendNowCommand,
  CancelResult,
  ForkCommand,
  ForkedSession,
  PromptCommand,
  SessionCommand,
} from "@fungi.computer/session-wire";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import {
  type ExtensionCommandCallerV0,
  type Json,
} from "@fungi.computer/session-wire/extensions";

import type { ModelPreference } from "@fungi.computer/session-wire/model-preference";
import {
  decodeClientSettlementRequest,
  requireDecoded,
  decodeClientSessionCommand,
  decodeClientSessionId,
} from "@fungi.computer/session-wire/client-boundary";
import { refuseSecretInPrompt } from "./secret-intake.js";
import type {
  ShiitakeEffectOwner,
  ShiitakeEffectOptions,
} from "./effect-contracts.js";
import {
  type SessionAgentEffect,
  type SessionEffect,
} from "@fungi.computer/session-wire/effect";

import {
  openObservationKernel,
  publishAgentExecutionChange,
  publishOwnerObservation,
} from "./observation-kernel.js";
import { openSessionObservation } from "./session-observation.js";
import { loadSessionRedaction } from "./redaction.js";
import type { RuntimeCoordinator } from "./runtime-coordinator.js";
import type { AdmitRequest } from "./admission-door.js";
import { checkHostMeta } from "@fungi.computer/session-wire/host-meta";
import {
  abortSession,
  cancelSession,
  branchSession,
  recordOperatorLine,
  recordSessionWriter,
  forkSession,
  readCommandSettlement,
  readSessionModelPreference,
  readSessionInbox,
  readLatestPendingPrompt,
  readSessionCommandAdmissionByRequest,
  createSession,
  deleteSession,
  deliverSessionGrants,
  readSessionGrants,
  setSessionModelPreference,
  setSessionTitle,
  type GrantsDelivery,
  readAdmissionIdentity,
  assertAdmissionIdentity,
} from "./woodstock/index.js";

/** Generic Agent-scope extension controls over the runtime's one call door. */
function agentExtensions(
  runtime: RuntimeCoordinator,
  meta?: Json,
  inputSource?: InputSource,
) {
  return Object.freeze({
    list: runtime.assertOpen.pipe(Effect.map(() => runtime.extensions.list())),
    resume: (extensionId: string) =>
      runtime.assertOpen.pipe(
        Effect.andThen(runtime.extensions.resume(extensionId)),
      ),
    call: (extensionId: string, command: string, input: Json) =>
      runtime.assertOpen.pipe(
        Effect.andThen(
          runtime.extensions.call(
            { scope: "agent" },
            extensionId,
            command,
            input,
            undefined,
            inputSource,
            meta,
          ),
        ),
      ),
  });
}

function sessionOwnerOperation<A>(
  runtime: RuntimeCoordinator,
  sessionId: string,
  operation: (decodedSessionId: string) => A,
): Effect.Effect<A, ShiitakeError> {
  return runtime.assertOpen.pipe(
    Effect.andThen(
      Effect.try({
        try: () => operation(decodeClientSessionId(sessionId)),
        catch: (error) =>
          error instanceof ShiitakeError
            ? error
            : new ShiitakeError(
                "store",
                "rejected",
                "Session owner operation failed",
              ),
      }),
    ),
  );
}

function decodeSessionCommand(
  sessionId: string,
  input: SessionCommand,
): Effect.Effect<
  Readonly<{ sessionId: string; command: SessionCommand }>,
  ShiitakeError
> {
  return Effect.try({
    try: () => {
      const decodedCommand = decodeClientSessionCommand(input);
      if (decodedCommand._tag === "Failure")
        throw new ShiitakeError(
          "contract",
          "invalid",
          "Session command is invalid",
        );
      return Object.freeze({
        sessionId: decodeClientSessionId(sessionId),
        command: decodedCommand.success,
      });
    },
    catch: (error) =>
      error instanceof ShiitakeError
        ? error
        : new ShiitakeError(
            "contract",
            "invalid",
            "Session command is invalid",
          ),
  });
}

/**
 * Admit one user prompt, mail prompt or compaction request through the
 * accepted-command door.
 */
function admitUserWork(
  runtime: RuntimeCoordinator,
  sessionId: string,
  input: PromptCommand | CompactCommand,
  meta: Json | undefined,
  inputSource: InputSource = "host",
  mail?: BirdDogMail,
  reply?: VerifiedAgentReply,
  continuesWorkRefs?: readonly (Readonly<{
    sessionId: string;
    commandId: string;
  }> | null)[],
): Effect.Effect<Accepted, ShiitakeError> {
  let request: AdmitRequest = {
    sessionId,
    command: input,
    when: "now",
    origin: { kind: "user", via: inputSource },
  };
  if (meta !== undefined) request = { ...request, meta };
  if (mail !== undefined) request = { ...request, mail };
  if (reply !== undefined) request = { ...request, reply };
  if (continuesWorkRefs !== undefined)
    request = {
      ...request,
      continuesWorkRefs,
      requireExistingSession: true,
    };
  return runtime.assertOpen.pipe(
    Effect.andThen(runtime.door.admit(request)),
    Effect.flatMap((admission) =>
      admission.status === "accepted"
        ? Effect.succeed<Accepted>({
            status: "accepted",
            commandId: admission.commandId,
          })
        : Effect.fail(
            new ShiitakeError(
              "runtime",
              "unavailable",
              "Session command was not admitted",
            ),
          ),
    ),
  );
}

function cancelRequestedSession(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  sessionId: string,
  input: CancelCommand,
  meta: Json | undefined,
): Effect.Effect<CancelResult, ShiitakeError> {
  return assertCommandAuthor(
    options,
    runtime,
    sessionId,
    input.commandId,
    meta,
  ).pipe(
    Effect.andThen(
      cancelSession(
        options.store,
        sessionId,
        input.commandId,
        input.onlyIfPending,
        () => runtime.readQueueHeadTransactional(sessionId),
        runtime.recordAcceptedCancellation,
        meta,
      ),
    ),
    Effect.flatMap((cancellation) =>
      cancellation === undefined
        ? Effect.succeed<CancelResult>({
            status: "too_late",
            commandId: input.commandId,
          })
        : (cancellation.active
            ? runtime.signalCancellation(
                cancellation.accepted.commandId,
                cancellation.accepted.entryId,
              )
            : runtime.requestWake
          ).pipe(
            Effect.as<Accepted>({
              status: "accepted",
              commandId: cancellation.accepted.commandId,
            }),
          ),
    ),
  );
}

/** Only the person who sent a message may cancel it or have it read now. */
function assertCommandAuthor(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  sessionId: string,
  commandId: string,
  meta: Json | undefined,
): Effect.Effect<void, ShiitakeError> {
  return sessionOwnerOperation(runtime, sessionId, (decoded) => {
    if (options.meta?.identityPath !== undefined && meta !== undefined)
      assertAdmissionIdentity(
        options.store,
        decoded,
        commandId,
        readAdmissionIdentity(options.store, options.meta.identityPath, meta),
      );
  });
}

function abortCurrentSession(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  sessionId: string,
  meta: Json | undefined,
) {
  return runtime.assertOpen.pipe(
    Effect.andThen(
      runtime.commit(
        abortSession(
          options.store,
          sessionId,
          () => runtime.readQueueHeadTransactional(sessionId),
          runtime.recordAcceptedCancellation,
          meta,
        ),
      ),
    ),
    Effect.flatMap((cancellation) =>
      cancellation === undefined
        ? runtime.requestWake
        : runtime.signalCancellation(
            cancellation.commandId,
            cancellation.entryId,
          ),
    ),
  );
}

function selectBranch(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  sessionId: string,
  input: BranchCommand,
): Effect.Effect<undefined, ShiitakeError> {
  return runtime.assertOpen.pipe(
    Effect.andThen(
      branchSession(options.store, {
        sessionId,
        type: "branch",
        entryId: input.entryId,
        assertIdleSession: runtime.assertIdleSession,
      }),
    ),
    Effect.as(undefined),
  );
}

function forkBranch(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  sessionId: string,
  input: ForkCommand,
): Effect.Effect<ForkedSession, ShiitakeError> {
  return runtime.assertOpen.pipe(
    Effect.andThen(
      forkSession(options.store, {
        sessionId,
        type: "fork",
        entryId: input.entryId,
        assertIdleSession: runtime.assertIdleSession,
      }),
    ),
  );
}

function executeSessionCommand(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  sessionId: string,
  meta: Json | undefined,
  input: PromptCommand | CompactCommand,
  inputSource?: InputSource,
  continuesWorkRefs?: readonly (Readonly<{
    sessionId: string;
    commandId: string;
  }> | null)[],
): Effect.Effect<Accepted, ShiitakeError>;
function executeSessionCommand(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  sessionId: string,
  meta: Json | undefined,
  input: CancelCommand | SendNowCommand,
  inputSource?: InputSource,
  continuesWorkRefs?: readonly (Readonly<{
    sessionId: string;
    commandId: string;
  }> | null)[],
): Effect.Effect<CancelResult, ShiitakeError>;
function executeSessionCommand(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  sessionId: string,
  meta: Json | undefined,
  input: AbortCommand | BranchCommand | OperatorCommand | TitleCommand,
  inputSource?: InputSource,
  continuesWorkRefs?: readonly (Readonly<{
    sessionId: string;
    commandId: string;
  }> | null)[],
): Effect.Effect<undefined, ShiitakeError>;
function executeSessionCommand(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  sessionId: string,
  meta: Json | undefined,
  input: ForkCommand,
  inputSource?: InputSource,
  continuesWorkRefs?: readonly (Readonly<{
    sessionId: string;
    commandId: string;
  }> | null)[],
): Effect.Effect<ForkedSession, ShiitakeError>;
function executeSessionCommand(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  sessionId: string,
  meta: Json | undefined,
  input: SessionCommand,
  inputSource?: InputSource,
  continuesWorkRefs?: readonly (Readonly<{
    sessionId: string;
    commandId: string;
  }> | null)[],
): Effect.Effect<
  Accepted | CancelResult | ForkedSession | undefined,
  ShiitakeError
>;
function executeSessionCommand(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  sessionId: string,
  meta: Json | undefined,
  input: SessionCommand,
  inputSource?: InputSource,
  continuesWorkRefs?: readonly (Readonly<{
    sessionId: string;
    commandId: string;
  }> | null)[],
): Effect.Effect<
  Accepted | CancelResult | ForkedSession | undefined,
  ShiitakeError
> {
  // Text a person typed: a prompt, an operator or party line, compaction focus.
  const refuseSecret = (text: string | undefined) =>
    text === undefined || text.length === 0
      ? Effect.void
      : refuseSecretInPrompt(text, loadSessionRedaction(options.store));
  return runtime.assertOpen.pipe(
    Effect.andThen(decodeSessionCommand(sessionId, input)),
    // The one path every command's host metadata takes: checked once against
    // the host's schema, then stored on whatever entry the command writes.
    Effect.flatMap((decoded) =>
      checkCommandMeta(options, meta).pipe(
        Effect.map((checked) => ({ ...decoded, checked })),
      ),
    ),
    Effect.flatMap(
      ({
        sessionId: decodedSessionId,
        command,
        checked,
      }): Effect.Effect<
        Accepted | CancelResult | ForkedSession | undefined,
        ShiitakeError
      > => {
        switch (command.type) {
          case "prompt":
            // A person's text is checked for secrets before the door: a
            // refusal admits and stores nothing.
            return refuseSecret(command.text).pipe(
              Effect.andThen(
                admitUserWork(
                  runtime,
                  decodedSessionId,
                  command,
                  checked,
                  inputSource,
                  undefined,
                  undefined,
                  continuesWorkRefs,
                ),
              ),
            );
          case "compact":
            return refuseSecret(command.instructions).pipe(
              Effect.andThen(
                admitUserWork(
                  runtime,
                  decodedSessionId,
                  command,
                  checked,
                  inputSource,
                  undefined,
                  undefined,
                  continuesWorkRefs,
                ),
              ),
            );
          case "abort":
            return abortCurrentSession(
              options,
              runtime,
              decodedSessionId,
              checked,
            ).pipe(Effect.as(undefined));
          case "cancel":
            return cancelRequestedSession(
              options,
              runtime,
              decodedSessionId,
              command,
              checked,
            );
          case "send_now":
            return assertCommandAuthor(
              options,
              runtime,
              decodedSessionId,
              command.commandId,
              checked,
            ).pipe(
              Effect.andThen(
                runtime.door.sendNow(decodedSessionId, command.commandId),
              ),
            );
          case "branch":
            return selectBranch(options, runtime, decodedSessionId, command);
          case "fork":
            return forkBranch(options, runtime, decodedSessionId, command);
          case "operator":
            // An operator's reply or a visitor's line during a takeover is
            // stored as written and enters the next run's context.
            return refuseSecret(command.text).pipe(
              Effect.andThen(runtime.assertOpen),
              Effect.andThen(
                recordOperatorLine(options.store, {
                  sessionId: decodedSessionId,
                  requestId: command.requestId,
                  author: command.author,
                  meta: checked,
                  hostMeta: options.meta,
                  text: command.text,
                  images:
                    command.author === "party" ? command.images : undefined,
                  assertIdleSession: runtime.assertIdleSession,
                }),
              ),
              Effect.as(undefined),
            );
          case "title":
            return runtime
              .commit(
                sessionOwnerOperation(runtime, decodedSessionId, (decoded) => {
                  setSessionTitle(options.store, decoded, command.title);
                }),
              )
              .pipe(
                Effect.tap(() =>
                  Effect.sync(() => {
                    publishAgentExecutionChange(options.store);
                  }),
                ),
                Effect.as(undefined),
              );
        }
      },
    ),
  );
}

/** Check one command's host metadata against the host's schema, once. */
function checkCommandMeta(
  options: ShiitakeEffectOptions,
  meta: Json | undefined,
): Effect.Effect<Json | undefined, ShiitakeError> {
  return Effect.try({
    try: () =>
      meta === undefined ? undefined : checkHostMeta(options.meta, meta),
    catch: (cause) =>
      cause instanceof ShiitakeError
        ? cause
        : new ShiitakeError("contract", "invalid", "Host metadata is invalid"),
  });
}

/** Construct the Effect-native coordinator over the private owner modules. */
export function openCoordinator(
  options: ShiitakeEffectOptions,
  runtime: RuntimeCoordinator,
  ownerContext: Context.Context<never>,
): ShiitakeEffectOwner {
  const observation = openObservationKernel(options.store);
  const sessionObservation = openSessionObservation(
    options,
    runtime,
    observation,
    ownerContext,
  );
  /** One Session handle; `meta` is the host metadata its prompts carry. */
  const sessionFor = (
    sessionId: string,
    meta: Json | undefined,
    inputSource: InputSource = "host",
    continuesWorkRefs?: readonly (Readonly<{
      sessionId: string;
      commandId: string;
    }> | null)[],
  ): SessionEffect => {
    function command(
      input: PromptCommand | CompactCommand,
    ): Effect.Effect<Accepted, ShiitakeError>;
    function command(
      input: CancelCommand | SendNowCommand,
    ): Effect.Effect<CancelResult, ShiitakeError>;
    function command(
      input: AbortCommand | BranchCommand | OperatorCommand | TitleCommand,
    ): Effect.Effect<undefined, ShiitakeError>;
    function command(
      input: ForkCommand,
    ): Effect.Effect<ForkedSession, ShiitakeError>;
    function command(
      input: SessionCommand,
    ): Effect.Effect<
      Accepted | CancelResult | ForkedSession | undefined,
      ShiitakeError
    >;
    function command(input: SessionCommand) {
      return executeSessionCommand(
        options,
        runtime,
        sessionId,
        meta,
        input,
        inputSource,
        continuesWorkRefs,
      );
    }
    return Object.freeze({
      command,
      withdraw: (requestId: string) =>
        runtime.assertOpen.pipe(
          Effect.andThen(runtime.door.withdraw(sessionId, requestId)),
        ),
      abort: command({ type: "abort" }),
      send: (
        text: string,
        input?: {
          delivery?: "steer" | "followUp";
          requestId?: string;
          images?: PromptCommand["images"];
        },
      ) =>
        Effect.sync(() => input?.requestId ?? nanoid()).pipe(
          Effect.flatMap((requestId) => {
            const prompt: PromptCommand = {
              type: "prompt",
              delivery: input?.delivery ?? "steer",
              requestId,
              text,
            };
            return command(
              input?.images === undefined
                ? prompt
                : { ...prompt, images: input.images },
            ).pipe(
              Effect.mapError((error) =>
                error.requestId === requestId
                  ? error
                  : new ShiitakeError(
                      error.boundary,
                      error.cause,
                      error.message,
                      requestId,
                    ),
              ),
            );
          }),
        ),
      cancel: (input: { commandId: string; onlyIfPending?: boolean }) =>
        command({ type: "cancel", ...input }),
      latestPending: sessionOwnerOperation(runtime, sessionId, (decoded) =>
        readLatestPendingPrompt(
          options.store,
          decoded,
          options.meta?.identityPath === undefined || meta === undefined
            ? undefined
            : readAdmissionIdentity(
                options.store,
                options.meta.identityPath,
                meta,
              ),
        ),
      ),
      modelPreference: Object.freeze({
        effective: sessionOwnerOperation(runtime, sessionId, (decoded) => ({
          sessionId: decoded,
          preference: readSessionModelPreference(options.store, decoded),
        })).pipe(
          Effect.flatMap((input) => readEffectiveModel(options.model, input)),
        ),
        read: sessionOwnerOperation(runtime, sessionId, (decoded) =>
          readSessionModelPreference(options.store, decoded),
        ),
        set: (preference: ModelPreference | null) =>
          Effect.try({
            try: () => parseModelPreference(preference),
            catch: () =>
              new ShiitakeError(
                "contract",
                "invalid",
                "Model preference is invalid",
              ),
          }).pipe(
            Effect.flatMap((parsed) =>
              runtime
                .commit(
                  sessionOwnerOperation(runtime, sessionId, (decoded) => {
                    setSessionModelPreference(options.store, decoded, parsed);
                    return decoded;
                  }),
                )
                .pipe(
                  // Once committed, observers re-read the Session: the
                  // selection's window may have changed.
                  Effect.tap((decoded) =>
                    Effect.sync(() => {
                      publishOwnerObservation(options.store, decoded);
                    }),
                  ),
                  Effect.asVoid,
                ),
            ),
          ),
      }),
      extension: (extensionId: string) =>
        Object.freeze({
          call: (
            command: string,
            input: Json,
            caller?: ExtensionCommandCallerV0,
          ) =>
            // Recorded first: what a command says may already be in a run when
            // the command settles.
            sessionOwnerOperation(runtime, sessionId, (decoded) => {
              if (meta !== undefined)
                recordSessionWriter(options.store, decoded, meta, options.meta);
            }).pipe(
              Effect.andThen(
                runtime.extensions.call(
                  { scope: "session", sessionId },
                  extensionId,
                  command,
                  input,
                  caller,
                  inputSource,
                  meta,
                ),
              ),
            ),
        }),
      read: (input) =>
        runtime.assertOpen.pipe(
          Effect.andThen(sessionObservation.read(sessionId, input)),
        ),
      readSettlement: (commandId, timeoutMs = 0) =>
        Effect.scoped(
          Effect.gen(function* () {
            yield* runtime.assertOpen;
            const decoded = yield* Effect.try({
              try: () => ({
                sessionId: decodeClientSessionId(sessionId),
                ...requireDecoded(
                  decodeClientSettlementRequest({ commandId, timeoutMs }),
                  "Settlement request is invalid",
                ),
              }),
              catch: (cause) =>
                cause instanceof ShiitakeError
                  ? cause
                  : new ShiitakeError(
                      "contract",
                      "invalid",
                      "Settlement request is invalid",
                    ),
            });
            // Subscribe before reading: a commit racing the first read cannot
            // be missed. Only settlement hints reach this registration.
            const registration = yield* Effect.acquireRelease(
              observation.register(decoded.sessionId, "settlement"),
              (value) => Effect.sync(value.close),
            );
            const read = readCommandSettlement(
              options.store,
              decoded.sessionId,
              decoded.commandId,
            );
            const initial = yield* read;
            if (initial !== undefined || decoded.timeoutMs === 0)
              return initial;
            return yield* Effect.gen(function* () {
              for (;;) {
                const hint = yield* registration.awaitSignal;
                if (hint === "closed")
                  return yield* Effect.fail(
                    new ShiitakeError(
                      "runtime",
                      "closed",
                      "Shiitake is closed",
                    ),
                  );
                const settled = yield* read;
                if (settled !== undefined) return settled;
              }
            }).pipe(
              Effect.timeoutOption(decoded.timeoutMs),
              Effect.map(Option.getOrUndefined),
            );
          }),
        ),
      subscribe: (input) => sessionObservation.subscribe(sessionId, input),
      watch: (input) => sessionObservation.watch(sessionId, input),
    });
  };
  const agent: SessionAgentEffect = Object.freeze({
    capabilities: runtime.assertOpen.pipe(
      Effect.as(
        Object.freeze({
          deleteSession: true,
          branch: true,
          fork: true,
          title: true,
          modelPreference: true,
          extensions: true,
        }),
      ),
    ),
    createSession: (requestId) =>
      runtime.assertOpen.pipe(
        Effect.andThen(
          createSession(options.store, requestId, runtime.storage.admitNew),
        ),
      ),
    deleteSession: (sessionId) =>
      runtime.assertOpen.pipe(
        Effect.andThen(
          deleteSession(options.store, {
            sessionId,
            assertIdleSession: runtime.assertIdleSession,
            deleteSessionReceipts: options.deleteSessionReceipts,
          }),
        ),
      ),
    listSessions: (after?: string) =>
      runtime.assertOpen.pipe(
        Effect.andThen(readSessionInbox(options.store, after)),
      ),
    extensions: agentExtensions(runtime),
    session: (sessionId): SessionEffect => sessionFor(sessionId, undefined),
    close: runtime.beginClose.pipe(
      Effect.andThen(sessionObservation.close),
      Effect.andThen(observation.close),
    ),
  });
  return Object.freeze({
    ...agent,
    prepareConfiguration: runtime.prepareConfiguration,
    readAdmittedMeta: (sessionId: string, requestId: string) =>
      sessionOwnerOperation(runtime, sessionId, (decoded) => {
        const admitted = readSessionCommandAdmissionByRequest(
          options.store,
          decoded,
          requestId,
        );
        return admitted === undefined ? null : { meta: admitted.entry.meta };
      }),
    grants: Object.freeze({
      // A synchronous owner write: a delivery lands before any other work
      // can interleave, so the very next tool call reads it.
      deliver: (sessionId: string, delivery: GrantsDelivery) =>
        sessionOwnerOperation(runtime, sessionId, (decoded) =>
          options.store.transactionSync(() =>
            deliverSessionGrants(options.store, decoded, delivery),
          ),
        ),
      read: (sessionId: string) =>
        sessionOwnerOperation(runtime, sessionId, (decoded) =>
          readSessionGrants(options.store, decoded),
        ),
    }),
    withMeta: (
      meta: Json | undefined,
      inputSource?: InputSource,
      continuesWorkRefs?: readonly (Readonly<{
        sessionId: string;
        commandId: string;
      }> | null)[],
    ): SessionAgentEffect =>
      Object.freeze({
        ...agent,
        extensions: agentExtensions(runtime, meta, inputSource),
        session: (sessionId: string) =>
          sessionFor(sessionId, meta, inputSource, continuesWorkRefs),
      }),
  });
}

/** Whether the sender asked this mail to steer the recipient's running turn. */
function steersRunningTurn(mail: BirdDogMail): boolean {
  const meta = FungiMessageMetaSchema.safeParse(mail.meta);
  return meta.success && meta.data.delegation?.steer === true;
}

/**
 * Accept one addressed mail envelope; the door decodes it as a prompt. `reply`
 * is the host's authentication of a delegated Agent's reply; only then does
 * the model see the line inside the verified-reply tag.
 */
export function acceptAddressedMail(
  runtime: RuntimeCoordinator,
  mail: BirdDogMail,
  meta?: Json,
  reply?: VerifiedAgentReply,
  stageMail?: (mail: BirdDogMail) => void,
  sessionGrantDelivery?: (sessionId: string) => GrantsDelivery,
) {
  if (mail.to.sessionId === undefined) {
    if (reply !== undefined || mail.replyTo.length === 0)
      throw new Error("Only delegated work can create a recipient Session");
    return runtime.door.transact((admit) => {
      const sessionId = runtime.createSessionWithinTransaction(mail.key);
      const grants = sessionGrantDelivery?.(sessionId);
      if (grants !== undefined)
        runtime.stageSessionGrantsWithinTransaction(sessionId, grants);
      const addressed = {
        ...mail,
        to: { ...mail.to, sessionId },
      };
      const request: Omit<AdmitRequest, "meta"> = {
        sessionId,
        requireExistingSession: true,
        command: {
          requestId: mail.key,
          delivery: "followUp",
          type: "prompt",
          text: mail.content,
        },
        when: "now",
        origin: { kind: "user", via: "agent" },
        mail: addressed,
        onAccepted: (_acceptedSessionId, commandId) => {
          if (stageMail === undefined)
            throw new Error("Recipient Agent mail outbox is unavailable");
          stageMail(acceptedNotice(mail, sessionId, commandId, Date.now()));
        },
      };
      const result = admit(meta === undefined ? request : { ...request, meta });
      if (result.status !== "accepted")
        throw new Error("Sessionless addressed mail was not admitted");
      runtime.recordCreatedSessionDelegatorWithinTransaction(
        sessionId,
        addressed,
      );
      return {
        status: "accepted" as const,
        commandId: result.commandId,
        sessionId,
      };
    });
  }
  return admitUserWork(
    runtime,
    mail.to.sessionId,
    {
      requestId: mail.key,
      delivery:
        reply !== undefined || steersRunningTurn(mail) ? "steer" : "followUp",
      type: "prompt",
      text: mail.content,
    },
    meta,
    "agent",
    mail,
    reply,
  );
}
