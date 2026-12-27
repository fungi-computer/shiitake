import { streamModel, type Message } from "@fungi.computer/mule/effect";
import * as Schema from "effect/Schema";
import { expect, it } from "vitest";
import {
  agentSpokeFirstMessage,
  operatorContextMessage,
} from "../src/internal/woodstock/session-entry.js";

const line = "What would you like to make first?";
const reply = "A picture of my dog";

/** A request's turns, under whichever field the provider names. */
const RequestSchema = Schema.fromJsonString(
  Schema.Struct({
    messages: Schema.optionalKey(Schema.Array(Schema.Json)),
    input: Schema.optionalKey(Schema.Array(Schema.Json)),
    contents: Schema.optionalKey(Schema.Array(Schema.Json)),
  }),
);
const TurnSchema = Schema.Struct({ role: Schema.String });

it.each([
  ["anthropic", "anthropic-messages"],
  ["openai", "openai-responses"],
  ["openai", "openai-completions"],
  ["google", "google-generative-ai"],
  ["mistral", "mistral-conversations"],
  ["amazon-bedrock", "bedrock-converse-stream"],
] as const)(
  "%s (%s) reads the Agent's own first line as its earlier turn, after a user turn",
  async (provider, api) => {
    const own = operatorContextMessage(
      {
        kind: "operator",
        workId: null,
        author: "operator",
        requestId: "opener",
        message: { role: "user", content: line, timestamp: 1 },
      },
      () => true,
    );
    const messages: Message[] = [
      agentSpokeFirstMessage(1),
      own,
      { role: "user", content: reply, timestamp: 2 },
    ];
    const payloads: string[] = [];
    const stream = await streamModel(
      {
        id: "spoke-first-test",
        name: "Spoke first test",
        provider,
        api,
        baseUrl: "https://provider.invalid/v1",
        reasoning: false,
        input: ["text"],
        contextWindow: 4096,
        maxTokens: 128,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      },
      { messages },
      {
        apiKey: "synthetic-test-key",
        // The built request is the proof: stopping here sends nothing.
        onPayload: (payload) => {
          payloads.push(JSON.stringify(payload));
          throw new Error("The request is not sent");
        },
      },
    );
    await stream.result();
    expect(payloads).toHaveLength(1);
    const request = Schema.decodeUnknownSync(RequestSchema)(payloads[0]);
    const turns = request.messages ?? request.input ?? request.contents ?? [];
    const words = turns.map((turn) => JSON.stringify(turn));
    expect(turns).toHaveLength(3);
    expect(
      turns.map((turn) => Schema.decodeUnknownSync(TurnSchema)(turn).role),
    ).toEqual(["user", expect.stringMatching(/^(assistant|model)$/u), "user"]);
    expect(words[0]).toContain("You spoke first");
    expect(words[1]).toContain(line);
    expect(words[2]).toContain(reply);
  },
);
