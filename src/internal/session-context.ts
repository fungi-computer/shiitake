import * as Effect from "effect/Effect";

import type { SessionContext } from "@fungi.computer/session-wire";
import { estimateContextTokens } from "@earendil-works/pi-ai/utils/estimate";
import type { ShiitakeEffectOptions } from "./effect-contracts.js";
import { reportCatchFailure } from "@fungi.computer/session-wire/failure";
import {
  buildSessionContext,
  openSessionContextPathReader,
  readSessionModelPreference,
} from "./woodstock/index.js";

type CachedContext = Readonly<{
  cursor: string | null | undefined;
  preference: string;
  value: SessionContext | undefined;
}>;

const contextByOwner = new WeakMap<
  ShiitakeEffectOptions,
  Map<string, CachedContext>
>();

const contextPathReaders = new WeakMap<
  ShiitakeEffectOptions,
  ReturnType<typeof openSessionContextPathReader>
>();

/** Release retained context rows when their Agent runtime closes. */
export function releaseSessionContext(options: ShiitakeEffectOptions): void {
  contextPathReaders.delete(options);
  contextByOwner.delete(options);
}

/**
 * The context size compaction measures against the model's window, for the
 * Session's settled context: the next run starts from it. Null before the
 * Session has any context.
 */
function settledContextTokens(
  options: ShiitakeEffectOptions,
  sessionId: string,
): number | null {
  let read = contextPathReaders.get(options);
  if (read === undefined) {
    read = openSessionContextPathReader(options.store);
    contextPathReaders.set(options, read);
  }
  const path = read(sessionId);
  if (path === undefined) return null;
  const messages = buildSessionContext(
    path,
    undefined,
    options.meta?.agentLine,
  );
  return messages.length === 0 ? null : estimateContextTokens(messages).tokens;
}

/**
 * Read the stored figure synchronously with the Session baseline. Only model
 * description remains in the returned Effect, outside the SQLite transaction
 * and the request's ancestry scope. Undefined without readable context; a model
 * window the host cannot describe is null, never guessed.
 */
export function prepareSessionContext(
  options: ShiitakeEffectOptions,
  sessionId: string,
  cursor: string | null,
  cache = true,
): Effect.Effect<SessionContext | undefined> {
  let preference: ReturnType<typeof readSessionModelPreference>;
  try {
    preference = readSessionModelPreference(options.store, sessionId);
  } catch (error) {
    reportCatchFailure("session-context.preference", error);
    return Effect.succeed(undefined);
  }
  const preferenceKey = JSON.stringify(preference);
  const ownerCache =
    contextByOwner.get(options) ?? new Map<string, CachedContext>();
  contextByOwner.set(options, ownerCache);
  const previous = cache ? ownerCache.get(sessionId) : undefined;
  const describe = options.model.describe;
  if (previous?.cursor === cursor && previous.preference === preferenceKey) {
    if (previous.value === undefined || describe === undefined)
      return Effect.succeed(previous.value);
    const previousValue = previous.value;
    // A null Session override follows a mutable Agent default. Check the
    // selected window without decoding history again; a changed window is
    // a distinct effective preference for this cursor.
    return describe({ sessionId, preference }).pipe(
      Effect.map(({ contextWindow }) => {
        if (previousValue.window === contextWindow) return previousValue;
        const value = Object.freeze({
          tokens: previousValue.tokens,
          window: contextWindow,
        });
        if (cache && ownerCache.get(sessionId)?.cursor === cursor)
          ownerCache.set(sessionId, {
            cursor,
            preference: preferenceKey,
            value,
          });
        return value;
      }),
      Effect.catch((error) =>
        Effect.sync(() => {
          reportCatchFailure("session-context.describe", error);
          return previousValue;
        }),
      ),
    );
  }

  // At most one cached token figure per Session, cursor, and preference:
  // a late describe may publish only while this cursor still owns the entry.
  // Historical snapshots bypass this figure cache. The row reader can reuse
  // completed entries; a cold reader decodes the whole kept window.
  let tokens: number | null;
  try {
    tokens = settledContextTokens(options, sessionId);
  } catch (error) {
    reportCatchFailure("session-context.figure", error);
    return Effect.succeed(undefined);
  }
  if (tokens === null) {
    if (cache)
      ownerCache.set(sessionId, {
        cursor,
        preference: preferenceKey,
        value: undefined,
      });
    return Effect.succeed(undefined);
  }
  if (describe === undefined) {
    const value = Object.freeze({ tokens, window: null });
    if (cache)
      ownerCache.set(sessionId, { cursor, preference: preferenceKey, value });
    return Effect.succeed(value);
  }
  // Publish the decoded figure before yielding to the host's model
  // description. Concurrent watchers then reuse these tokens rather than
  // decoding the same Session window while `describe` is in flight.
  if (cache)
    ownerCache.set(sessionId, {
      cursor,
      preference: preferenceKey,
      value: Object.freeze({ tokens, window: null }),
    });
  // A null Session override follows a mutable Agent default. Resolve through
  // the host's turn-model selector on every read, without acquiring a turn.
  return describe({
    sessionId,
    preference,
  }).pipe(
    Effect.map(({ contextWindow }) => contextWindow),
    Effect.catch((error) =>
      Effect.sync(() => {
        reportCatchFailure("session-context.describe", error);
        return null;
      }),
    ),
    Effect.map((window) => {
      const value = Object.freeze({ tokens, window });
      if (cache && ownerCache.get(sessionId)?.cursor === cursor)
        ownerCache.set(sessionId, { cursor, preference: preferenceKey, value });
      return value;
    }),
  );
}
