import { directSandbox } from "@fungi.computer/mycelium/testing";
import { fauxModel } from "@fungi.computer/mule/testing";
import {
  fauxAssistantMessage,
  fauxToolCall,
} from "@earendil-works/pi-ai/providers/faux";
import { Knapsack, type FilesPort } from "@fungi.computer/knapsack";
import { expect, it } from "vitest";

import { defineExtension } from "../src/extensions.js";
import { ExtensionId } from "@fungi.computer/session-wire/extension-contract";
import { Shiitake, type TurnPhase } from "../src/index.js";
import { requestMessages } from "./fixtures/model-context.js";
import {
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
} from "./fixtures/native-sqlite-owner.fixture.js";

const unused = () => Promise.reject(new Error("Only read is used"));

/** A picture of its own for each path. */
const picture = (path: string) => btoa(path.padEnd(20_000, path));

const pictures: FilesPort = {
  read: ({ path }) => {
    return Promise.resolve({
      path,
      image: {
        mimeType: "image/jpeg",
        data: picture(path),
        bytes: 20_000,
      },
    });
  },
  list: unused,
  glob: unused,
  grep: unused,
  replace: unused,
  patch: unused,
};

it("looks at 150 images in one Session without a refusal", async () => {
  const total = 150;
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const faux = fauxModel([], {
    // Fungi's gateway: the route with the least room.
    provider: "@fungi",
    models: [{ id: "faux-1", contextWindow: 1_000_000, maxTokens: 64_000 }],
  });
  const files = defineExtension({
    id: ExtensionId.make("test-files"),
    version: "1.0.0",
  }).define({ files: () => Knapsack.files({ port: pictures }).tools });
  let looked = 0;
  let refused = 0;
  const phases: TurnPhase[] = [];
  const agent = await Shiitake.make({
    observeTurn: (event) => phases.push(event),
    store: fixture.owner,
    runtime: runtime.runtime,
    extensions: {
      roster: [files],
      grants: [{ id: files.manifest.id, capabilities: ["files"] }],
    },
    instructions: {
      load: () => Promise.resolve({ revision: "v1", text: "Use tools." }),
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
    tools: { sandbox: directSandbox(unused) },
  });
  // Refuses what the gateway and the strictest provider behind it refuse.
  const reply: Parameters<typeof faux.setResponses>[0][number] = (context) => {
    const messages = requestMessages(context);
    const images = messages.flatMap((message) =>
      message.role === "toolResult"
        ? message.content.filter((part) => part.type === "image")
        : [],
    );
    if (images.length > 100 || JSON.stringify(messages).length > 8_000_000) {
      refused += 1;
      return fauxAssistantMessage("", {
        stopReason: "error",
        errorMessage: "invalid_request_error: too much image data",
      });
    }
    const asked = `shot-${String(looked - 1)}.png`;
    if (looked > 0)
      // The newest picture is always one of those sent.
      expect(images.at(-1)?.data).toBe(picture(asked));
    if (looked === total) return fauxAssistantMessage("All reviewed.");
    const calls = Array.from({ length: 10 }, (_, offset) =>
      fauxToolCall("read", { path: `shot-${String(looked + offset)}.png` }),
    );
    looked += calls.length;
    return fauxAssistantMessage(calls, { stopReason: "toolUse" });
  };
  faux.setResponses(Array.from({ length: total }, () => reply));
  try {
    const session = agent.session("pictures");
    await session.command({
      requestId: "review",
      delivery: "followUp",
      type: "prompt",
      text: "Review every picture.",
    });
    for (
      let pass = 0;
      pass < 10 && runtime.snapshot().state === "pending";
      pass += 1
    )
      await runtime.runNext();
    const { terminals } = await session.read();
    expect(phases[0]).toMatchObject({
      phase: "start",
      hasImage: false,
      imageCount: "0",
    });
    expect(phases.at(-1)).toMatchObject({
      phase: "settle",
      hasImage: true,
      imageCount: "5+",
    });
    expect(JSON.stringify(phases)).not.toMatch(
      /shot-|Review every picture|All reviewed/u,
    );
    expect(looked).toBe(total);
    expect(refused).toBe(0);
    expect(terminals).toMatchObject([{ outcome: "completed" }]);
  } finally {
    await agent.close();
    fixture.close();
  }
});
