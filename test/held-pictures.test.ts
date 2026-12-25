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
import { Shiitake } from "../src/index.js";
import { boundLoadedPictures } from "../src/internal/woodstock/index.js";
import { requestMessages } from "./fixtures/model-context.js";
import {
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
} from "./fixtures/native-sqlite-owner.fixture.js";

const unused = () => Promise.reject(new Error("Only read is used"));
const pictureCharacters = 400_000;
const total = 40;

const pictures: FilesPort = {
  read: ({ path }) =>
    Promise.resolve({
      path,
      image: {
        mimeType: "image/jpeg",
        data: "A".repeat(pictureCharacters),
        bytes: 300_000,
      },
    }),
  list: unused,
  glob: unused,
  grep: unused,
  replace: unused,
  patch: unused,
};

/** The most picture characters any request of one run of 40 looks carried. */
async function mostSent(bounded: boolean): Promise<number> {
  const fixture = createNativeSqliteOwnerFixture();
  if (bounded) boundLoadedPictures(fixture.owner);
  const runtime = createCompatibilityRuntimeHost();
  // A route whose own room would carry every picture here.
  const faux = fauxModel([], {
    provider: "openai",
    models: [{ id: "faux-1", contextWindow: 1_000_000, maxTokens: 64_000 }],
  });
  const files = defineExtension({
    id: ExtensionId.make("test-files"),
    version: "1.0.0",
  }).define({ files: () => Knapsack.files({ port: pictures }).tools });
  const agent = await Shiitake.make({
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
  let looked = 0;
  let most = 0;
  const reply: Parameters<typeof faux.setResponses>[0][number] = (context) => {
    const sent = requestMessages(context)
      .flatMap((message) =>
        message.role === "toolResult" ? message.content : [],
      )
      .reduce(
        (sum, part) => sum + (part.type === "image" ? part.data.length : 0),
        0,
      );
    most = Math.max(most, sent);
    if (looked === total) return fauxAssistantMessage("All reviewed.");
    looked += 1;
    return fauxAssistantMessage(
      fauxToolCall("read", { path: `shot-${String(looked)}.png` }),
      { stopReason: "toolUse" },
    );
  };
  faux.setResponses(Array.from({ length: total + 1 }, () => reply));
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
    expect(looked).toBe(total);
    return most;
  } finally {
    await agent.close();
    fixture.close();
  }
}

it("bounds the pictures a run holds only for a host that bounds them", async () => {
  expect(await mostSent(true)).toBeLessThanOrEqual(10_000_000);
  expect(await mostSent(false)).toBe(total * pictureCharacters);
}, 120_000);
