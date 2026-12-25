import { fauxModel } from "@fungi.computer/mule/testing";
import type { ModelFailure } from "@fungi.computer/mule";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { expect, it } from "vitest";
import { waitForAgentSettlement } from "../src/agent-control.js";
import { Shiitake } from "../src/index.js";
import {
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
  noExtensions,
} from "./fixtures/native-sqlite-owner.fixture.js";

const privateBody = "synthetic-private-provider-body sk-secret-key";

it.each([
  [
    { code: "provider_rejected", status: 401 },
    "rejected the key for this model (401). If you added an API key, check it in Settings → Model keys.",
  ],
  [
    { code: "provider_rejected", status: 403 },
    "rejected the key for this model (403). If you added an API key, check it in Settings → Model keys.",
  ],
  [{ code: "provider_rejected", status: 402 }, "needs payment (402)"],
  [{ code: "rate-limit" }, "is rate limiting us (429)"],
  [
    { code: "provider_unavailable", status: 503 },
    "had an internal error (503)",
  ],
  [{ code: "supplier_timeout" }, "The model provider timed out."],
  [{ code: "provider_unavailable" }, "We could not reach the model provider."],
  [{ code: "provider_rejected", status: 422 }, "rejected the request (422)"],
  // No typed cause: a chat still too long after shortening is named as that.
  [undefined, "This chat is too long for the model"],
] satisfies readonly [ModelFailure["cause"] | undefined, string][])(
  "reports the supplier cause %j in plain words with no provider text",
  async (cause, sentence) => {
    const fixture = createNativeSqliteOwnerFixture();
    const runtime = createCompatibilityRuntimeHost();
    const faux = fauxModel([]);
    const response = fauxAssistantMessage("", { stopReason: "error" });
    response.errorMessage =
      cause === undefined
        ? `${privateBody} exceeds the context window`
        : privateBody;
    if (cause !== undefined)
      Object.assign(response, {
        modelFailure: { provider: response.provider, cause },
      });
    faux.setResponses([response]);
    const agent = await Shiitake.make({
      store: fixture.owner,
      runtime: runtime.runtime,
      extensions: noExtensions,
      instructions: {
        load: () => Promise.resolve({ revision: "v1", text: "Reply." }),
      },
      model: {
        acquire: () =>
          Promise.resolve({
            model: faux.model,
            retryable: () => false,
            stream: faux.stream,
            release: () => Promise.resolve(),
          }),
      },
    });
    try {
      const session = agent.session("supplier");
      const accepted = await session.send("fixture", { requestId: "supplier" });
      await runtime.runNext();
      const { terminal } = await waitForAgentSettlement(
        session,
        accepted.commandId,
        1000,
        new AbortController().signal,
      );
      expect(terminal).toMatchObject({ outcome: "failed" });
      expect(terminal.diagnostic).toContain(sentence);
      expect(terminal.diagnostic).not.toContain("private-provider-body");
      expect(terminal.diagnostic).not.toContain("sk-secret");
      expect(terminal.diagnostic).not.toContain("reason_unavailable");
    } finally {
      await agent.close();
      fixture.close();
    }
  },
);

it("tells a client in words that a ChatGPT admin's limit is reached", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const faux = fauxModel([]);
  const response = fauxAssistantMessage("", { stopReason: "error" });
  response.errorMessage = "Try again later.";
  Object.assign(response, {
    modelFailure: {
      provider: "openai",
      cause: { code: "usage-limit-reached", limit: "workspace", resetAt: 5 },
    } satisfies ModelFailure,
  });
  faux.setResponses([response]);
  const agent = await Shiitake.make({
    store: fixture.owner,
    runtime: runtime.runtime,
    extensions: noExtensions,
    instructions: {
      load: () => Promise.resolve({ revision: "v1", text: "Reply." }),
    },
    model: {
      acquire: () =>
        Promise.resolve({
          model: faux.model,
          retryable: () => false,
          stream: faux.stream,
          release: () => Promise.resolve(),
        }),
    },
  });
  try {
    const session = agent.session("admin-limit");
    await session.send("fixture", { requestId: "admin-limit" });
    await runtime.runNext();
    const { messages } = await session.read();
    // A client up to 0.163 refuses the whole chat for `limit: "workspace"`.
    expect(messages.at(-1)?.value).toMatchObject({
      errorMessage:
        "Your ChatGPT workspace admin's limit is reached. Try again later.",
      modelFailure: {
        provider: "openai",
        cause: { code: "usage-limit-reached", resetAt: 5 },
      },
    });
    expect(JSON.stringify(messages)).not.toContain('"limit"');
  } finally {
    await agent.close();
    fixture.close();
  }
});
