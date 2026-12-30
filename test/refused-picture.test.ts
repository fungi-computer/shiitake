import { Knapsack, type FilesPort } from "@fungi.computer/knapsack";
import {
  muleEffect,
  observeProviderStatus,
  streamModel,
  type Api,
  type AssistantMessageEventStream,
  type JsonValue,
  type Model,
  type ModelFailure,
} from "@fungi.computer/mule/effect";
import { directSandbox } from "@fungi.computer/mycelium/testing";
import { ExtensionId } from "@fungi.computer/session-wire/extension-contract";
import { fauxModel } from "@fungi.computer/mule/testing";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import * as Effect from "effect/Effect";
import { expect, it } from "vitest";

import { defineExtension } from "../src/extensions.js";
import { Shiitake } from "../src/index.js";
import { returnedFailureReason } from "../src/internal/run-failure-reason.js";
import {
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
} from "./fixtures/native-sqlite-owner.fixture.js";

/**
 * A PNG with a good header, 40 by 40, whose pixels are damaged. The chat reads
 * only a header, so it lets this one in; only the provider sees the damage.
 */
const png = (pixels: string) =>
  btoa(
    "\u0089PNG\r\n\u001a\n" +
      "\0\0\0\rIHDR\0\0\0\u0028\0\0\0\u0028\u0008\u0002\0\0\0" +
      `\0\0\0\0\0\0\0\u0010IDAT${pixels}`,
  );
const damaged = png("these are no pixels");
/** One the scripted provider takes. */
const good = png("take these for real ones");

type StreamEvent = Readonly<{
  type?: string;
  [field: string]: JsonValue | undefined;
}>;

const sse = (events: readonly StreamEvent[]) =>
  new Response(
    events
      .map((event) =>
        event.type === undefined
          ? `data: ${JSON.stringify(event)}\n\n`
          : `event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`,
      )
      .join(""),
    { headers: { "content-type": "text/event-stream" } },
  );

type Reply = Readonly<{ text: string } | { read: string }>;

type Provider = Readonly<{
  provider: string;
  api: Api;
  /** The provider's own answer to a picture it cannot use, always HTTP 400. */
  refusal: object;
  answer: (reply: Reply) => Response;
}>;

const anthropic: Provider = {
  provider: "anthropic",
  api: "anthropic-messages",
  // Envelope: https://platform.claude.com/docs/en/api/errors
  // Sentence: a recorded API answer, github.com/anthropics/claude-code/issues/56511
  refusal: {
    type: "error",
    error: {
      type: "invalid_request_error",
      message: "Could not process image",
    },
    request_id: "req_test",
  },
  answer: (reply) =>
    sse([
      {
        type: "message_start",
        message: {
          id: "msg_test",
          type: "message",
          role: "assistant",
          model: "test",
          content: [],
          stop_reason: null,
          stop_sequence: null,
          usage: { input_tokens: 1, output_tokens: 1 },
        },
      },
      ...("text" in reply
        ? [
            {
              type: "content_block_start",
              index: 0,
              content_block: { type: "text", text: "" },
            },
            {
              type: "content_block_delta",
              index: 0,
              delta: { type: "text_delta", text: reply.text },
            },
          ]
        : [
            {
              type: "content_block_start",
              index: 0,
              content_block: {
                type: "tool_use",
                id: "toolu_test",
                name: "read",
                input: {},
              },
            },
            {
              type: "content_block_delta",
              index: 0,
              delta: {
                type: "input_json_delta",
                partial_json: JSON.stringify({ path: reply.read }),
              },
            },
          ]),
      { type: "content_block_stop", index: 0 },
      {
        type: "message_delta",
        delta: {
          stop_reason: "text" in reply ? "end_turn" : "tool_use",
          stop_sequence: null,
        },
        usage: { output_tokens: 1 },
      },
      { type: "message_stop" },
    ]),
};

const openaiItem = (reply: Reply) =>
  "text" in reply
    ? {
        type: "message",
        id: "msg_test",
        role: "assistant",
        status: "completed",
        content: [{ type: "output_text", text: reply.text, annotations: [] }],
      }
    : {
        type: "function_call",
        id: "fc_test",
        call_id: "call_test",
        name: "read",
        arguments: JSON.stringify({ path: reply.read }),
        status: "completed",
      };

const openai: Provider = {
  provider: "openai",
  api: "openai-responses",
  // Shape and code: `Error` and `ResponseErrorCode` in OpenAI's API schema,
  // github.com/openai/openai-openapi (also ResponseError in the openai package).
  // The sentence is made up; only the code may decide anything.
  refusal: {
    error: {
      message: "The image could not be parsed.",
      type: "invalid_request_error",
      param: "input",
      code: "image_parse_error",
    },
  },
  answer: (reply) =>
    sse([
      { type: "response.created", response: { id: "resp_test" } },
      {
        type: "response.output_item.added",
        output_index: 0,
        item: openaiItem(reply),
      },
      {
        type: "response.output_item.done",
        output_index: 0,
        item: openaiItem(reply),
      },
      {
        type: "response.completed",
        response: {
          id: "resp_test",
          status: "completed",
          output: [openaiItem(reply)],
          usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
        },
      },
    ]),
};

const google: Provider = {
  provider: "google",
  api: "google-generative-ai",
  // A recorded API answer: github.com/google-gemini/gemini-cli/issues/5064
  refusal: {
    error: {
      code: 400,
      message:
        "Unable to process input image. Please retry or report in https://developers.generativeai.google/guide/troubleshooting",
      status: "INVALID_ARGUMENT",
    },
  },
  answer: (reply) =>
    sse([
      {
        candidates: [
          {
            index: 0,
            finishReason: "STOP",
            content: {
              role: "model",
              parts: [
                "text" in reply
                  ? { text: reply.text }
                  : {
                      functionCall: {
                        name: "read",
                        args: { path: reply.read },
                      },
                    },
              ],
            },
          },
        ],
        usageMetadata: {
          promptTokenCount: 1,
          candidatesTokenCount: 1,
          totalTokenCount: 2,
        },
      },
    ]),
};

const unused = () => Promise.reject(new Error("Only read is used"));
const files: FilesPort = {
  read: ({ path }) =>
    Promise.resolve({
      path,
      image: { mimeType: "image/png", data: damaged, bytes: 72 },
    }),
  list: unused,
  glob: unused,
  grep: unused,
  replace: unused,
  patch: unused,
};
const fileTools = defineExtension({
  id: ExtensionId.make("test-files"),
  version: "1.0.0",
}).define({ files: () => Knapsack.files({ port: files }).tools });

type Host = Readonly<{
  /** A host of the release before this one: it stored only the status. */
  before?: boolean;
}>;

/**
 * One chat through the provider's real client code, on a host that types a
 * refusal as Hub, Oyster and Local do. Without a script of its own, the
 * provider refuses every request that carries the damaged picture.
 */
async function openChat(
  { provider, api, refusal, answer }: Provider,
  respond?: (
    body: string,
    request: number,
    signal?: AbortSignal | null,
  ) => Promise<Response> | undefined,
) {
  const model: Model<Api> = {
    id: "test",
    name: "Test",
    provider,
    api,
    baseUrl: "https://provider.invalid/v1",
    reasoning: false,
    input: ["text", "image"],
    contextWindow: 200_000,
    maxTokens: 1_000,
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
  };
  const bodies: string[] = [];
  const provide: typeof globalThis.fetch = async (input, init) => {
    const body = await new Request(input, init).text();
    bodies.push(body);
    return (
      (await respond?.(body, bodies.length, init?.signal)) ??
      (body.includes(damaged)
        ? Response.json(refusal, { status: 400 })
        : answer({ text: "Here is my answer." }))
    );
  };
  const fixture = createNativeSqliteOwnerFixture();
  const open = async ({ before }: Host) => {
    const host = createCompatibilityRuntimeHost();
    const agent = await Shiitake.make({
      store: fixture.owner,
      runtime: host.runtime,
      extensions: {
        roster: [fileTools],
        grants: [{ id: fileTools.manifest.id, capabilities: ["files"] }],
      },
      instructions: {
        load: () => Promise.resolve({ revision: "v1", text: "Reply." }),
      },
      model: {
        acquire: () =>
          Promise.resolve({
            model,
            retryable: () => false,
            stream: async (selected, context, options) => {
              const observed = observeProviderStatus({ fetch: provide });
              const events = await streamModel(selected, context, {
                ...options,
                apiKey: "synthetic-test-key",
                fetch: observed.fetch,
              });
              const typed: AssistantMessageEventStream = {
                [Symbol.asyncIterator]: async function* () {
                  for await (const event of events) {
                    const cause = observed.rejection();
                    if (event.type === "error" && cause !== undefined)
                      event.error.modelFailure = {
                        provider,
                        cause:
                          before === true && cause.code === "provider_rejected"
                            ? { code: cause.code, status: cause.status }
                            : cause,
                      };
                    yield event;
                  }
                },
                result: () => events.result(),
              };
              return typed;
            },
            release: () => Promise.resolve(),
          }),
      },
      tools: { sandbox: directSandbox(unused) },
    });
    return { agent, host };
  };
  let current = await open({});
  let sent = 0;
  const settle = async () => {
    const { host } = current;
    for (
      let pass = 0;
      pass < 10 && host.snapshot().state === "pending";
      pass += 1
    )
      await host.runNext();
  };
  const send = (text: string, ...pictures: readonly string[]) => {
    sent += 1;
    return current.agent
      .withMeta(undefined, "person")
      .session("picture")
      .command({
        requestId: `message-${String(sent)}`,
        delivery: "followUp",
        type: "prompt",
        text,
        ...(pictures.length > 0 && {
          images: pictures.map((data) => ({
            type: "image" as const,
            mimeType: "image/png",
            data,
          })),
        }),
      });
  };
  return {
    bodies,
    refused: () => bodies.filter((body) => body.includes(damaged)).length,
    send,
    sendNow: async (text: string, ...pictures: readonly string[]) => {
      const accepted = await send(text, ...pictures);
      await current.agent.session("picture").command({
        type: "send_now",
        commandId: accepted.commandId,
      });
    },
    say: async (text: string, ...pictures: readonly string[]) => {
      await send(text, ...pictures);
      await settle();
    },
    compact: async () => {
      sent += 1;
      await current.agent.session("picture").command({
        type: "compact",
        requestId: `compact-${String(sent)}`,
      });
      await settle();
    },
    settle,
    reopen: async (host: Host) => {
      await current.agent.close();
      current = await open(host);
    },
    read: async () => {
      const { terminals, messages } = await current.agent
        .session("picture")
        .read();
      return {
        outcomes: terminals.map(({ outcome }) => outcome),
        diagnostic: terminals.at(-1)?.diagnostic,
        stored: JSON.stringify(messages),
        /** What the chat shows for each failed answer. */
        failures: messages.flatMap(({ value }) =>
          value.role === "assistant" && value.stopReason === "error"
            ? [{ text: value.errorMessage, typed: value.modelFailure }]
            : [],
        ),
      };
    },
    [Symbol.asyncDispose]: async () => {
      await current.agent.close();
      fixture.close();
    },
  };
}

const attached =
  "The model provider could not use a picture in this chat, so it was left out. To show it, send it again as another file.";
const opened =
  "The model provider could not use the picture photo.png, so it was left out. To show it, send it again as another file.";
const leftLine = "The model provider could not use this picture";
const next = "Never mind the picture. What is two and two?";

it.each([false, true])(
  "does not accept a picture from an empty interrupted turn (replacement: %s)",
  async (replace) => {
    await using chat = await openChat(anthropic, (_body, request, signal) =>
      request === 1
        ? new Promise<Response>((_resolve, reject) => {
            signal?.addEventListener("abort", () => {
              reject(new DOMException("Stopped", "AbortError"));
            });
          })
        : undefined,
    );
    await chat.send("What is in this picture?", damaged);
    const running = chat.settle();
    await expect.poll(() => chat.bodies.length).toBe(1);
    await chat.sendNow(next, ...(replace ? [good] : []));
    await running;
    await chat.settle();
    expect((await chat.read()).outcomes).toEqual(["completed", "completed"]);
    expect(chat.bodies).toHaveLength(3);
    expect(chat.bodies.at(-1)).not.toContain(damaged);
    await chat.reopen({});
    const replacement = png("a replacement after the refusal");
    await chat.say("Try this file instead.", replacement);
    expect(chat.bodies.at(-1)).not.toContain(damaged);
    expect(chat.bodies.at(-1)).toContain(replacement);
    const { stored } = await chat.read();
    expect(stored).toContain(damaged);
    expect(stored).toContain(replacement);
    if (replace) expect(stored).toContain(good);
  },
);

it.each([
  ["anthropic", "person", anthropic],
  ["anthropic", "tool", anthropic],
  ["openai", "person", openai],
  ["openai", "tool", openai],
  ["google", "person", google],
  ["google", "tool", google],
] as const)(
  "goes on without a picture %s refused from the %s, and says which",
  async (_name, from, provider) => {
    await using chat = await openChat(provider, (_body, request) =>
      from === "tool" && request === 1
        ? Promise.resolve(provider.answer({ read: "shots/photo.png" }))
        : undefined,
    );
    await chat.say(
      "What is in this picture?",
      ...(from === "person" ? [damaged] : []),
    );
    await chat.say(next);
    const { outcomes, failures, stored } = await chat.read();
    expect(outcomes).toEqual(["completed", "completed"]);
    // Asked with the picture once, and never again.
    expect(chat.refused()).toBe(1);
    expect(chat.bodies.at(-1)).toContain(leftLine);
    expect(failures).toEqual([
      { text: from === "person" ? attached : opened, typed: undefined },
    ]);
    // The chat itself keeps the picture.
    expect(stored).toContain(damaged);
  },
);

it("keeps a refusal when send now cuts its picture-free continuation", async () => {
  await using chat = await openChat(anthropic, (_body, request, signal) =>
    request === 3
      ? new Promise<Response>((_resolve, reject) => {
          signal?.addEventListener("abort", () => {
            reject(new DOMException("Stopped", "AbortError"));
          });
        })
      : undefined,
  );
  await chat.say("Keep this accepted photo.", good);
  await chat.send("What is in this picture?", damaged);
  const running = chat.settle();
  await expect.poll(() => chat.bodies.length).toBe(3);
  await chat.sendNow(next);
  await running;
  await chat.settle();
  expect(chat.refused()).toBe(1);
  expect(chat.bodies.at(-1)).not.toContain(damaged);
  expect(chat.bodies.at(-1)).toContain(good);
  await chat.reopen({});
  await chat.say("Thanks.");
  expect(chat.refused()).toBe(1);
  expect((await chat.read()).outcomes).toEqual([
    "completed",
    "completed",
    "completed",
    "completed",
  ]);
});

it("remembers after a restart which picture was refused", async () => {
  const other = { type: "error", error: { type: "invalid_request_error" } };
  await using chat = await openChat(anthropic, (_body, request) =>
    // Going on without the picture fails too, for a reason of its own.
    request === 2
      ? Promise.resolve(Response.json(other, { status: 400 }))
      : undefined,
  );
  await chat.say("What is in this picture?", damaged);
  expect((await chat.read()).outcomes).toEqual(["failed"]);
  await chat.reopen({});
  await chat.say(next);
  expect((await chat.read()).outcomes).toEqual(["failed", "completed"]);
  expect(chat.refused()).toBe(1);
  expect(chat.bodies).toHaveLength(3);
});

it("ends a run that may not go on with the sentence for the person", async () => {
  const refused = fauxAssistantMessage("", {
    stopReason: "error",
    errorMessage: "private provider words",
  });
  const modelFailure: ModelFailure = {
    provider: "faux",
    cause: { code: "provider_rejected", status: 400, picture: true },
  };
  const faux = fauxModel([Object.assign(refused, { modelFailure })]);
  const outcome = await Effect.runPromise(
    muleEffect.run({
      model: faux.model,
      stream: faux.stream,
      retryable: () => false,
      systemPrompt: "",
      messages: [
        {
          role: "user",
          content: [{ type: "image", mimeType: "image/png", data: damaged }],
          timestamp: 1,
        },
      ],
    }),
  );
  expect(faux.state.callCount).toBe(1);
  expect(returnedFailureReason(outcome)).toBe(attached);
});

it("goes on without the picture when it restarts in the middle of that", async () => {
  await using chat = await openChat(anthropic, (_body, request, signal) =>
    request === 2
      ? new Promise<Response>((_resolve, reject) => {
          signal?.addEventListener("abort", () => {
            reject(new DOMException("Stopped", "AbortError"));
          });
        })
      : undefined,
  );
  await chat.send("What is in this picture?", damaged);
  const running = chat.settle();
  await expect.poll(() => chat.bodies.length).toBe(2);
  await chat.reopen({});
  await running;
  await chat.settle();
  expect((await chat.read()).outcomes).toEqual(["completed"]);
  expect(chat.refused()).toBe(1);
  expect(chat.bodies).toHaveLength(3);
});

it("leaves out every picture sent with the bad one, and says so", async () => {
  await using chat = await openChat(anthropic);
  await chat.say("Compare these.", good, damaged);
  const { outcomes, failures } = await chat.read();
  expect(outcomes).toEqual(["completed"]);
  expect(failures.map(({ text }) => text)).toEqual([
    "The model provider could not use one of the last 2 pictures and did not say which, so all of them were left out. Send the ones you need again, and the damaged one as another file.",
  ]);
  expect(chat.bodies).toHaveLength(2);
  expect(chat.bodies.at(-1)).not.toContain(good);
});

it("keeps a picture that an earlier answer accepted, and takes a new one", async () => {
  await using chat = await openChat(anthropic);
  await chat.say("What is this?", good);
  await chat.say("And this?", damaged);
  expect(chat.bodies.at(-1)).toContain(good);
  expect(chat.bodies.at(-1)).not.toContain(damaged);
  const replacement = png("the same one as another file");
  await chat.say("Here it is again.", replacement);
  expect(chat.bodies.at(-1)).toContain(replacement);
  expect((await chat.read()).outcomes).toEqual([
    "completed",
    "completed",
    "completed",
  ]);
  expect(chat.refused()).toBe(1);
});

it.each([false, true])(
  "keeps a picture accepted by a genuine empty provider completion (signature only: %s)",
  async (signatureOnly) => {
    await using chat = await openChat(anthropic, (_body, request) =>
      request === 1
        ? Promise.resolve(
            sse([
              {
                type: "message_start",
                message: {
                  id: "msg_empty",
                  type: "message",
                  role: "assistant",
                  model: "test",
                  content: [],
                  stop_reason: null,
                  stop_sequence: null,
                  usage: { input_tokens: 100, output_tokens: 1 },
                },
              },
              ...(signatureOnly
                ? [
                    {
                      type: "content_block_start",
                      index: 0,
                      content_block: {
                        type: "thinking",
                        thinking: "",
                        signature: "",
                      },
                    },
                    {
                      type: "content_block_delta",
                      index: 0,
                      delta: {
                        type: "signature_delta",
                        signature: "completed-signature",
                      },
                    },
                    { type: "content_block_stop", index: 0 },
                  ]
                : []),
              {
                type: "message_delta",
                delta: { stop_reason: "end_turn", stop_sequence: null },
                usage: { output_tokens: 1 },
              },
              { type: "message_stop" },
            ]),
          )
        : undefined,
    );
    await chat.say("Keep this accepted picture.", good);
    const first = await chat.read();
    expect(first.outcomes).toEqual(["completed"]);
    expect(first.stored).toContain('"rawStopReason":"end_turn"');
    expect(first.stored).toContain('"input":100');
    await chat.reopen({});
    await chat.say("And this damaged picture?", damaged);
    expect(chat.bodies.at(-1)).toContain(good);
    expect(chat.bodies.at(-1)).not.toContain(damaged);
    expect((await chat.read()).failures.map(({ text }) => text)).toEqual([
      attached,
    ]);
    await chat.reopen({});
    await chat.say(next);
    expect(chat.bodies.at(-1)).toContain(good);
    expect(chat.bodies.at(-1)).not.toContain(damaged);
    const { stored } = await chat.read();
    expect(stored).toContain(good);
    expect(stored).toContain(damaged);
    expect(chat.refused()).toBe(1);
  },
);

it.each([
  "messages.0.content.1.image.source.base64: invalid base64 data",
  "Could not process image and 3 other parts",
  "max_tokens: 999999 > 64000, which is the maximum allowed",
])("changes nothing for another 400: %s", async (message) => {
  await using chat = await openChat({
    ...anthropic,
    refusal: {
      type: "error",
      error: { type: "invalid_request_error", message },
    },
  });
  await chat.say("What is in this picture?", damaged);
  await chat.say(next);
  const { outcomes, failures } = await chat.read();
  expect(outcomes).toEqual(["failed", "failed"]);
  expect(chat.bodies).toHaveLength(2);
  expect(chat.refused()).toBe(2);
  expect(failures[0]?.typed?.cause).toEqual({
    code: "provider_rejected",
    status: 400,
  });
});

it("goes on once, even if the provider refuses that too", async () => {
  await using chat = await openChat(anthropic, () =>
    Promise.resolve(Response.json(anthropic.refusal, { status: 400 })),
  );
  await chat.say("What is in this picture?", damaged);
  expect(chat.bodies).toHaveLength(2);
  const { outcomes, failures } = await chat.read();
  expect(outcomes).toEqual(["failed"]);
  // The second refusal had no picture to leave out: it stays an ordinary one.
  expect(failures.map(({ typed }) => typed?.cause)).toEqual([
    undefined,
    { code: "provider_rejected", status: 400 },
  ]);
});

it("keeps the picture out after the chat is shortened", async () => {
  await using chat = await openChat(anthropic);
  // The first message is summarized; the picture stays in the kept part.
  await chat.say("An older question.");
  await chat.say("words ".repeat(20_000));
  await chat.say("What is in this picture?", damaged);
  await chat.compact();
  await chat.say(next);
  const { outcomes } = await chat.read();
  expect(new Set(outcomes)).toEqual(new Set(["completed"]));
  const last = chat.bodies.at(-1);
  expect(last).toContain("compacted into the following summary");
  expect(last).toContain(leftLine);
  expect(chat.refused()).toBe(1);
});

it("keeps the refusal through automatic shortening before an answer", async () => {
  await using chat = await openChat(anthropic, (_body, request) =>
    request === 5
      ? Promise.resolve(
          Response.json(
            {
              type: "error",
              error: {
                type: "invalid_request_error",
                message: "prompt is too long: 210000 tokens > 200000 maximum",
              },
            },
            { status: 400 },
          ),
        )
      : undefined,
  );
  await chat.say("An older question.");
  await chat.say("words ".repeat(20_000));
  await chat.say("Keep the earlier photo.", good);
  // The fifth request follows the refusal and overflows, before any answer.
  await chat.say("What is in this picture?", damaged);
  expect(chat.refused()).toBe(1);
  const last = chat.bodies.at(-1);
  expect(last).toContain("compacted into the following summary");
  expect(last).toContain(leftLine);
  expect(last).toContain(good);
  expect(last).not.toContain(damaged);
  await chat.reopen({});
  await chat.say(next);
  const { stored, outcomes } = await chat.read();
  expect(outcomes).toEqual([
    "completed",
    "completed",
    "completed",
    // The failed overflow attempt stays recorded; shortening resumes the work.
    "failed",
    "completed",
    "completed",
  ]);
  expect(chat.refused()).toBe(1);
  expect(stored).toContain(damaged);
  expect(stored).toContain(good);
});

it("brings back a chat that died before this release", async () => {
  await using chat = await openChat(anthropic);
  await chat.reopen({ before: true });
  await chat.say("What is in this picture?", damaged);
  await chat.say("Hello?");
  expect((await chat.read()).outcomes).toEqual(["failed", "failed"]);
  await chat.reopen({});
  await chat.say(next);
  const { outcomes, failures } = await chat.read();
  expect(outcomes).toEqual(["failed", "failed", "completed"]);
  expect(failures.at(-1)?.text).toBe(attached);
  expect(chat.refused()).toBe(3);
  await chat.say("Thanks.");
  expect(chat.refused()).toBe(3);
});
