import { directSandbox } from "@fungi.computer/mycelium/testing";
import { fauxModel } from "@fungi.computer/mule/testing";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import * as Schema from "effect/Schema";
import { expect, it } from "vitest";
import { z } from "zod";
import { bindSessionExtension } from "@fungi.computer/session-wire";
import { ExtensionId } from "@fungi.computer/session-wire/extension-contract";
import { defineExtension } from "../src/extensions.js";
import { Shiitake } from "../src/index.js";
import {
  compatibilityRunDependencies,
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
} from "./fixtures/native-sqlite-owner.fixture.js";

const work = Schema.Struct({ workId: Schema.String });
const contract = {
  id: ExtensionId.make("sent-work-witness"),
  commands: {
    send: {
      scope: "session",
      input: Schema.Struct({ requestId: Schema.String }),
      output: Schema.Unknown,
    },
    unsettled: { scope: "session", input: work, output: Schema.Boolean },
    withdraw: { scope: "session", input: work, output: Schema.Boolean },
  },
  projection: null,
} as const;
const extension = defineExtension({
  id: contract.id,
  version: "1.0.0",
}).define({
  commands: {
    specs: contract.commands,
    handlers: (ctx) => ({
      send: ({ sessionId, input }) =>
        ctx.send({
          sessionId,
          when: "now",
          prompt: {
            requestId: input.requestId,
            text: "Check the kiln",
            delivery: "followUp",
          },
        }),
      unsettled: ({ sessionId, input }) =>
        ctx.workUnsettled({ sessionId, workId: input.workId }),
      withdraw: ({ sessionId, input }) =>
        ctx.withdrawWork({ sessionId, workId: input.workId }),
    }),
  },
});

it("an extension takes back only its own waiting work, which then never runs", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const faux = fauxModel([]);
  let calls = 0;
  const reply = () => {
    calls += 1;
    return fauxAssistantMessage("Done");
  };
  faux.setResponses([reply, reply, reply]);
  const agent = await Shiitake.make({
    ...compatibilityRunDependencies(),
    store: fixture.owner,
    runtime: runtime.runtime,
    extensions: {
      roster: [extension],
      grants: [{ id: contract.id, capabilities: ["commands", "send"] }],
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
    tools: { sandbox: directSandbox(() => Promise.resolve(null)) },
  });
  try {
    const session = agent.session("kiln");
    const door = bindSessionExtension(session, contract);
    const send = async (requestId: string) => {
      const sent = z
        .object({ _tag: z.literal("Accepted"), commandId: z.string() })
        .parse(await door.call("send", { requestId }));
      return { workId: sent.commandId };
    };
    const person = await session.send("Mine", {
      requestId: "person",
      delivery: "followUp",
    });
    expect(await door.call("withdraw", { workId: person.commandId })).toBe(
      false,
    );
    const kept = await send("kept");
    const taken = await send("taken");
    expect(await door.call("unsettled", taken)).toBe(true);
    expect(await door.call("withdraw", taken)).toBe(true);
    for (let pass = 0; pass < 4; pass += 1) await runtime.runNext();
    expect(calls).toBe(2);
    expect(await door.call("unsettled", taken)).toBe(false);
    expect(await door.call("unsettled", kept)).toBe(false);
    expect(await door.call("withdraw", kept)).toBe(false);
  } finally {
    await agent.close();
    fixture.close();
  }
});
