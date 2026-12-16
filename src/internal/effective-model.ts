import * as Effect from "effect/Effect";
import {
  parseModelPreference,
  type ModelPreference,
} from "@fungi.computer/session-wire/model-preference";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import type { ModelSourceEffect } from "./effect-contracts.js";
import { acquireOwnedModel } from "./model-acquisition.js";
import { selectedModelPreference } from "../model-preference.js";

/** Read the very selection a turn acquires; release its resources without running it. */
export function readEffectiveModel(
  source: ModelSourceEffect,
  input: { sessionId: string; preference: ModelPreference | null },
): Effect.Effect<ModelPreference | null, ShiitakeError> {
  return Effect.scoped(
    acquireOwnedModel(source.acquire(input)).pipe(
      Effect.flatMap((acquired) => {
        if (acquired.refusal !== undefined)
          return Effect.fail(acquired.refusal);
        return Effect.try({
          try: () => {
            const preference =
              acquired.preference ??
              selectedModelPreference(
                {
                  providerId: acquired.model.provider,
                  modelId: acquired.model.id,
                },
                input.preference?.reasoning,
              );
            return parseModelPreference(preference);
          },
          catch: (cause) =>
            cause instanceof ShiitakeError
              ? cause
              : new ShiitakeError(
                  "model",
                  "invalid",
                  "The selected model identity is invalid.",
                  undefined,
                  cause,
                ),
        });
      }),
    ),
  );
}
