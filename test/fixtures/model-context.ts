import type { Context, Message } from "@earendil-works/pi-ai";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { expect } from "vitest";

/** Pi 0.87 places the system instruction first in every provider request. */
export function requestMessages(
  context: Context | undefined,
): readonly Message[] {
  expect(context?.messages[0]).toMatchObject({ role: "system" });
  return context?.messages.slice(1) ?? [];
}

/** A too-long refusal as a supplier really sends it: words and a typed 400. */
export function refusedAsTooLong(errorMessage: string) {
  return Object.assign(
    fauxAssistantMessage("", { stopReason: "error", errorMessage }),
    {
      modelFailure: {
        provider: "faux",
        cause: { code: "provider_rejected" as const, status: 400 },
      },
    },
  );
}
