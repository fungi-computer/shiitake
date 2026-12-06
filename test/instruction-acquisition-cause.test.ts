import * as Effect from "effect/Effect";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import { expect, it, vi } from "vitest";
import {
  acquireInstructionPromise,
  InstructionAcquisitionError,
  rejectInstructions,
} from "../src/internal/instruction-acquisition.js";

/** The diagnostic stored with the run when the host's load rejects with `cause`. */
async function diagnosticFor(cause: Error | string): Promise<string> {
  const error = await Effect.runPromise(
    Effect.flip(
      acquireInstructionPromise(
        () => Promise.reject(cause instanceof Error ? cause : new Error(cause)),
        (reason) =>
          rejectInstructions("Instruction acquisition failed", reason),
      ),
    ),
  );
  if (!(error instanceof InstructionAcquisitionError))
    throw new Error("the rejection was not an InstructionAcquisitionError");
  return error.diagnostic;
}

const secret = "sk-live-abcdefghijklmnopqrstuvwxyz0123456789";

it("keeps the host's named step as the stored diagnostic", async () => {
  expect(
    await diagnosticFor(
      new ShiitakeError(
        "instructions",
        "rejected",
        "Channel binding is unavailable",
      ),
    ),
  ).toBe("Channel binding is unavailable");
});

it("reduces an arbitrary host error to its class, never its message", async () => {
  const diagnostic = await diagnosticFor(
    new TypeError(`bad value https://x.test/?token=${secret}`),
  );
  expect(diagnostic).toBe("host threw TypeError");
  expect(diagnostic).not.toContain(secret);
});

it("drops a typed message that looks like it carries a token or URL", async () => {
  expect(
    await diagnosticFor(
      new ShiitakeError("instructions", "rejected", `failed ${secret}`),
    ),
  ).toBe("host threw ShiitakeError");
});

it("logs the cause redacted for every rejection", async () => {
  const lines: string[] = [];
  const sinks = (["log", "error", "warn"] as const).map((method) =>
    vi.spyOn(console, method).mockImplementation((...args: unknown[]) => {
      lines.push(args.map(String).join(" "));
    }),
  );
  await diagnosticFor(new Error(`boom ${secret}`));
  await new Promise((done) => setTimeout(done, 20));
  for (const sink of sinks) sink.mockRestore();
  const logged = lines.join("\n");
  expect(logged).toContain("shiitake_operation_failed");
  expect(logged).not.toContain(secret);
});
