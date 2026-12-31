import { directSandbox } from "@fungi.computer/mycelium/testing";
import { idleActivity } from "./fixtures/client.fixture.js";
import { Mycelium, type CapabilitySession } from "@fungi.computer/mycelium";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Stream from "effect/Stream";
import type { AssistantMessage } from "@earendil-works/pi-ai";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { expect, it, onTestFinished, vi } from "vitest";
import { z } from "zod";
import type {
  Accepted,
  AbortCommand,
  BranchCommand,
  OperatorCommand,
  TitleCommand,
  CancelCommand,
  SendNowCommand,
  ForkCommand,
  ForkedSession,
  CompactCommand,
  PromptCommand,
  SessionCommand,
  SessionMessage,
  SessionSnapshot,
  SessionTerminal,
  SendOptions,
  SessionAgent,
  Session,
} from "@fungi.computer/session-wire";
import {
  createAgentControlSource,
  waitForAgentSettlement,
} from "../src/agent-control.js";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import { decodeClientReadOptions } from "@fungi.computer/session-wire/client-boundary";
import { readClientSnapshot } from "../src/internal/woodstock/client-projection.js";
import { prepareWoodstockSchema } from "../src/internal/woodstock/index.js";
import { writeLargeSession } from "./fixtures/large-session.fixture.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";

const allSessionCapabilities: SessionAgent["capabilities"] = () =>
  Promise.resolve({
    deleteSession: true,
    branch: true,
    fork: true,
    title: true,
    modelPreference: true,
    extensions: true,
  });

const baseline: SessionSnapshot = {
  sessionId: "session-a",
  cursor: null,
  hasMore: false,
  messages: [],
  terminals: [],
  pending: { total: 0, prompts: [], hasMore: false },
  activity: idleActivity,
  toolOutput: [],
  progress: null,
  extensions: {},
  attention: [],
};

function testSession(
  onSend?: (text: string, options: SendOptions | undefined) => void,
  settlementOverride?: Session["readSettlement"],
): Session {
  async function command(
    input: PromptCommand | CompactCommand | CancelCommand | SendNowCommand,
  ): Promise<Accepted>;
  async function command(
    input: AbortCommand | BranchCommand | OperatorCommand | TitleCommand,
  ): Promise<undefined>;
  async function command(input: ForkCommand): Promise<ForkedSession>;
  async function command(
    input: SessionCommand,
  ): Promise<Accepted | ForkedSession | undefined>;
  function command(input: SessionCommand) {
    if (input.type === "prompt")
      return Promise.resolve({
        status: "accepted" as const,
        commandId: `command-${input.requestId}`,
      });
    if (input.type === "fork") return Promise.resolve({ sessionId: "forked" });
    if (input.type === "cancel" || input.type === "send_now")
      return Promise.resolve({
        status: "accepted" as const,
        commandId: input.commandId,
      });
    return Promise.resolve(undefined);
  }
  const session: Session = {
    address: "session-a",
    command,
    withdraw: () => Promise.resolve({ status: "unknown" }),
    abort: () => Promise.resolve(),
    send: (text, options) => {
      onSend?.(text, options);
      return Promise.resolve({
        status: "accepted" as const,
        commandId: text,
      });
    },
    cancel: ({ commandId }) =>
      Promise.resolve({ status: "accepted" as const, commandId }),
    latestPending: () => Promise.resolve(null),
    extension: () => ({ call: () => Promise.reject(new Error("unused")) }),
    modelPreference: {
      read: () => Promise.resolve(null),
      set: () => Promise.resolve(),
    },
    read: () => Promise.resolve(baseline),
    subscribe: () => ({
      async *[Symbol.asyncIterator]() {
        await Promise.resolve();
        yield {
          kind: "reset" as const,
          reason: "history_unavailable" as const,
          cursor: null,
          baseline,
        };
      },
    }),
    watch: () => Promise.reject(new Error("agents.wait must not watch")),
    readSettlement:
      settlementOverride ??
      (() =>
        Promise.resolve({
          acceptedSender: null,
          waitingOnYou: [],
          delegator: null,
          terminal: {
            commandId: "target",
            outcome: "completed",
            sequence: 1,
            diagnostic: null,
          },
          content: "",
          usage: [],
          toolCalls: 0,
        })),
  };
  return session;
}

it("keeps every Agent tool operation description within Forage's limit", async () => {
  const unused = () =>
    Promise.reject(new Error("description check must not execute tools"));
  const runtime = await Mycelium.make({
    session: { sessionId: "description-check" },
    sources: [
      createAgentControlSource({
        list: unused,
        open: unused,
        send: unused,
        recall: unused,
        answer: unused,
        escalate: unused,
        goal: unused,
        create: unused,
        setModel: unused,
        archive: unused,
        unarchive: unused,
        models: unused,
      }),
    ],
    sandbox: directSandbox(() => Promise.resolve(null)),
  });
  onTestFinished(() => runtime.close());
  const lease = await runtime.acquire();
  onTestFinished(() => lease.release());
  const paths: string[] = [];
  let cursor: string | undefined;
  do {
    const input: Parameters<typeof lease.catalog.list>[0] = {
      namespace: "agents",
      limit: 50,
    };
    if (cursor !== undefined) input.cursor = cursor;
    const page = lease.catalog.list(input);
    for (const operation of page.results) {
      paths.push(operation.path);
      expect(
        operation.description?.length ?? 0,
        operation.path,
      ).toBeLessThanOrEqual(1_000);
    }
    cursor = page.nextCursor ?? undefined;
  } while (cursor !== undefined);
  expect(paths).toContain("agents.send");
  expect(paths).toContain("agents.goal");
  expect(paths).toContain("agents.create");
  expect(paths).toContain("agents.models");
});

it("executes Agent list, read, wait and send through the public Mycelium door", async () => {
  const sends: { text: string; options: SendOptions | undefined }[] = [];
  const createdSessions: string[] = [];
  const createdAgents: unknown[] = [];
  const modelChanges: unknown[] = [];
  const session = testSession((text, options) => {
    sends.push({ text, options });
  });
  const agent: SessionAgent = {
    capabilities: allSessionCapabilities,
    createSession: (requestId) => {
      createdSessions.push(requestId);
      return Promise.resolve("session-new");
    },
    deleteSession: () => Promise.resolve(false),
    listSessions: () =>
      Promise.resolve({
        sessions: [
          {
            sessionId: "session-a",
            createdAt: 1,
            lastActivityAt: 2,
            title: "Garden",
            state: "done",
          },
        ],
        next: undefined,
      }),
    extensions: {
      list: () => Promise.resolve([]),
      resume: () => Promise.reject(new Error("unused")),
      call: () => Promise.reject(new Error("unused")),
    },
    session: () => session,
    close: () => Promise.resolve(),
  };
  const runtime = await Mycelium.make({
    session: { sessionId: "fixture-parent" },
    sources: [
      createAgentControlSource({
        send: ({ text, requestId, delivery }) =>
          session.send(text, { requestId, delivery }),
        list: () => Promise.resolve([{ agentId: "agent-a", name: "Ada" }]),
        create: (input) => {
          createdAgents.push(input);
          return Promise.resolve({ agentId: "agent-new", name: "New Agent" });
        },
        setModel: (input) => {
          modelChanges.push(input);
          return Promise.resolve();
        },
        open: (agentId) => {
          if (agentId !== "agent-a" && agentId !== "agent-new")
            throw new Error("Agent is not authorized");
          return Promise.resolve({ agent, release: () => Promise.resolve() });
        },
      }),
    ],
    sandbox: directSandbox(async (bindings) => {
      const tools = bindings.agents;
      if (tools === undefined) throw new Error("Agent tools missing");
      const { list, create, createSession, read, send, cancel, wait } = tools;
      if (
        list === undefined ||
        create === undefined ||
        createSession === undefined ||
        read === undefined ||
        send === undefined ||
        cancel === undefined ||
        wait === undefined
      )
        throw new Error("Agent operations missing");
      const listed = await list({});
      const createdAgent = await create({
        requestId: "agent-request",
        folder: "helpers/review",
        model: "openai/gpt-6-astra",
      });
      for (const folder of ["", "a".repeat(4097)])
        await expect(
          create({ requestId: "invalid-folder", folder }),
        ).rejects.toThrow();
      if (tools.setModel === undefined)
        throw new Error("Model control missing");
      await tools.setModel({ agentId: "agent-a", model: "openai/gpt-6-sol" });
      const createdSession = await createSession({
        agentId: "agent-a",
        requestId: "session-request",
      });
      let oversizedRequestRejected = false;
      try {
        await createSession({
          agentId: "agent-a",
          requestId: "é".repeat(200),
        });
      } catch {
        oversizedRequestRejected = true;
      }
      const readResult = await read({
        agentId: "agent-a",
        sessionId: "session-a",
      });
      const sent = await send({
        agentId: "agent-a",
        sessionId: "session-a",
        requestId: "caller-send-request",
        text: "hello",
        delivery: "steer",
      });
      let missingDeliveryRejected = false;
      try {
        await send({
          agentId: "agent-a",
          sessionId: "session-a",
          requestId: "missing-delivery-request",
          text: "missing delivery",
        });
      } catch {
        missingDeliveryRejected = true;
      }
      const cancelled = await cancel({
        agentId: "agent-a",
        sessionId: "session-a",
        commandId: "send-1",
      });
      const waited = await wait({
        agentId: "agent-a",
        sessionId: "session-a",
        commandId: "target",
        timeoutMs: 1000,
      });
      if (tools.goal !== undefined)
        throw new Error("Agent control still names a feature operation");
      return {
        listed,
        createdAgent,
        createdSession,
        oversizedRequestRejected,
        read: readResult,
        sent,
        missingDeliveryRejected,
        cancelled,
        waited,
      };
    }),
  });
  const lease = await runtime.acquire();
  try {
    const prepared = await Effect.runPromise(
      lease.executeTool.prepare({
        type: "toolCall",
        id: "agent-control-1",
        name: "execute",
        arguments: { code: "return agents" },
      }),
    );
    const parts = await Effect.runPromise(
      Stream.runCollect(prepared.execute()),
    );
    expect(parts[0]).toMatchObject({
      type: "result",
      result: { isError: false },
    });
    expect(JSON.stringify(parts[0])).toContain('\\"commandId\\":\\"target\\"');
    expect(JSON.stringify(parts[0])).toContain(
      '\\"missingDeliveryRejected\\":true',
    );
    expect(sends).toEqual([
      {
        text: "hello",
        options: { delivery: "steer", requestId: "caller-send-request" },
      },
    ]);
    expect(createdAgents).toEqual([
      {
        requestId: "agent-request",
        folder: "helpers/review",
        model: { providerId: "openai", modelId: "gpt-6-astra" },
      },
    ]);
    expect(modelChanges).toEqual([
      {
        agentId: "agent-a",
        model: { providerId: "openai", modelId: "gpt-6-sol" },
      },
    ]);
    expect(createdSessions).toEqual(["agent-request", "session-request"]);
    expect(JSON.stringify(parts[0])).toContain(
      '\\"oversizedRequestRejected\\":true',
    );
  } finally {
    await lease.release();
    await runtime.close();
  }
});

it("omits Agent creation when the host does not authorize it", async () => {
  const runtime = await Mycelium.make({
    sources: [
      createAgentControlSource({
        list: () => Promise.resolve([]),
        open: () => Promise.reject(new Error("No Agent is authorized")),
      }),
    ],
    sandbox: directSandbox((bindings) => {
      const tools = bindings.agents;
      if (tools === undefined) throw new Error("Agent tools missing");
      if (tools.create !== undefined)
        throw new Error("Agent creation was exposed without host authority");
      if (tools.setModel !== undefined)
        throw new Error("Model control was exposed without host authority");
      return Promise.resolve({
        hasCreateSession: tools.createSession !== undefined,
      });
    }),
  });
  const lease = await runtime.acquire();
  try {
    const prepared = await Effect.runPromise(
      lease.executeTool.prepare({
        type: "toolCall",
        id: "agent-control-without-create",
        name: "execute",
        arguments: { code: "return agents" },
      }),
    );
    const parts = await Effect.runPromise(
      Stream.runCollect(prepared.execute()),
    );
    expect(parts[0]).toMatchObject({
      type: "result",
      result: { isError: false },
    });
    expect(JSON.stringify(parts[0])).toContain('\\"hasCreateSession\\":true');
  } finally {
    await lease.release();
    await runtime.close();
  }
});

it.each([true, false])(
  "delegation uses only the host's invoking Session (present: %s)",
  async (hasSession) => {
    const parents: string[] = [];
    const sends: unknown[] = [];
    const options = {
      sources: [
        createAgentControlSource({
          list: () => Promise.resolve([]),
          open: () =>
            Promise.reject(new Error("Delegation must use the host mail door")),
          send: (input, parentSessionId) => {
            parents.push(parentSessionId);
            sends.push(input);
            return Promise.resolve({
              status: "accepted",
              commandId: "owner-issued",
            });
          },
        }),
      ],
      sandbox: directSandbox(async (bindings) => {
        const send = bindings.agents?.send;
        if (!send) throw new Error("Missing send");
        const input = {
          agentId: "child",
          sessionId: "child-session",
          text: "Task",
          delivery: "followUp",
          requestId: "caller-delegation",
        };
        await expect(
          send({ ...input, sourceSessionId: "forged-parent" }),
        ).rejects.toThrow();
        await expect(
          send({ ...input, delegation: { ancestors: [], maxDepth: 8 } }),
        ).rejects.toThrow();
        if (!hasSession) {
          await expect(send(input)).rejects.toThrow(
            "Agent sends require an invoking Session",
          );
          return { refused: true };
        }
        return send(input);
      }),
    };
    const runtime = await Mycelium.make(
      hasSession
        ? { ...options, session: { sessionId: "trusted-parent" } }
        : options,
    );
    const lease = await runtime.acquire();
    try {
      const prepared = await Effect.runPromise(
        lease.executeTool.prepare({
          type: "toolCall",
          id: "delegate",
          name: "execute",
          arguments: { code: "agents.send" },
        }),
      );
      const result = await Effect.runPromise(
        Stream.runCollect(prepared.execute()),
      );
      expect(result[0]).toMatchObject({
        type: "result",
        result: { isError: false },
      });
      expect(parents).toEqual(hasSession ? ["trusted-parent"] : []);
      expect(sends).toEqual(
        hasSession
          ? [
              {
                agentId: "child",
                sessionId: "child-session",
                text: "Task",
                delivery: "followUp",
                requestId: "caller-delegation",
              },
            ]
          : [],
      );
    } finally {
      await lease.release();
      await runtime.close();
    }
  },
);

it("allows a follow-up send to an Agent whose Session is created on acceptance", async () => {
  const sends: unknown[] = [];
  const runtime = await Mycelium.make({
    session: { sessionId: "parent-session" },
    sources: [
      createAgentControlSource({
        list: () => Promise.resolve([]),
        open: () => Promise.reject(new Error("No target Session is opened")),
        send: (input) => {
          sends.push(input);
          return Promise.resolve({
            status: "accepted",
            commandId: "recipient-command",
          });
        },
      }),
    ],
    sandbox: directSandbox(async (bindings) => {
      const send = bindings.agents?.send;
      if (send === undefined) throw new Error("Agent send absent");
      return send({
        agentId: "machine-child",
        requestId: "mail-without-session",
        text: "Work once",
        delivery: "followUp",
      });
    }),
  });
  const lease = await runtime.acquire();
  try {
    const call = await Effect.runPromise(
      lease.executeTool.prepare({
        type: "toolCall",
        id: "delegate",
        name: "execute",
        arguments: { code: "agents.send" },
      }),
    );
    await Effect.runPromise(Stream.runCollect(call.execute()));
    expect(sends).toEqual([
      {
        agentId: "machine-child",
        requestId: "mail-without-session",
        text: "Work once",
        delivery: "followUp",
      },
    ]);
  } finally {
    await lease.release();
    await runtime.close();
  }
});

it("carries a send's goal to the directory only when it opens a new Session", async () => {
  const sends: unknown[] = [];
  const refusals: string[] = [];
  const runtime = await Mycelium.make({
    session: { sessionId: "parent-session" },
    sources: [
      createAgentControlSource({
        list: () => Promise.resolve([]),
        open: () => Promise.reject(new Error("No target Session is opened")),
        send: (input) => {
          sends.push(input);
          return Promise.resolve({
            status: "accepted",
            commandId: "recipient-command",
          });
        },
      }),
    ],
    sandbox: directSandbox(async (bindings) => {
      const send = bindings.agents?.send;
      if (send === undefined) throw new Error("Agent send absent");
      const base = { agentId: "machine-child", delivery: "followUp" };
      await send({ ...base, requestId: "named", text: "Lane", goal: "Ship" });
      await send({ ...base, requestId: "quick", text: "Ask", goal: false });
      await send({ ...base, requestId: "plain", text: "Lane" });
      await send({
        ...base,
        requestId: "again",
        sessionId: "child-session",
        text: "Ask again",
        goal: false,
      });
      await send({
        ...base,
        requestId: "existing",
        sessionId: "child-session",
        text: "More",
        goal: "Nope",
      }).catch((error: unknown) => {
        refusals.push(error instanceof Error ? error.message : String(error));
      });
      return null;
    }),
  });
  const lease = await runtime.acquire();
  try {
    const call = await Effect.runPromise(
      lease.executeTool.prepare({
        type: "toolCall",
        id: "delegate",
        name: "execute",
        arguments: { code: "agents.send" },
      }),
    );
    await Effect.runPromise(Stream.runCollect(call.execute()));
    expect(sends).toEqual([
      expect.objectContaining({ requestId: "named", goal: "Ship" }),
      expect.objectContaining({ requestId: "quick", goal: false }),
      {
        agentId: "machine-child",
        requestId: "plain",
        text: "Lane",
        delivery: "followUp",
      },
      {
        agentId: "machine-child",
        sessionId: "child-session",
        requestId: "again",
        text: "Ask again",
        delivery: "followUp",
      },
    ]);
    expect(refusals).toEqual([
      "goal applies only to a send that opens a new Session. Leave goal out to send to this one.",
    ]);
  } finally {
    await lease.release();
    await runtime.close();
  }
});

it("refuses a send before acceptance and carries a model diagnostic through wait", async () => {
  const diagnostic =
    "model:rejected: openai is not signed in. Run /login or choose another model with /model.";
  let sent = false;
  const session = testSession(
    () => {
      sent = true;
    },
    () =>
      Promise.resolve({
        acceptedSender: null,
        waitingOnYou: [],
        delegator: null,
        terminal: {
          commandId: "rejected",
          outcome: "failed",
          diagnostic,
          sequence: 1,
        },
        content: "",
        usage: [],
        toolCalls: 0,
      }),
  );
  const runtime = await Mycelium.make({
    session: { sessionId: "member-session", commandId: "member-work" },
    sources: [
      createAgentControlSource({
        list: () => Promise.resolve([]),
        checkModel: () => Promise.reject(new Error(diagnostic)),
        send: () =>
          Promise.reject(new Error("preflight must refuse before sending")),
        open: () =>
          Promise.resolve({
            agent: {
              capabilities: allSessionCapabilities,
              session: () => session,
              createSession: () =>
                Promise.reject(new Error("Unexpected creation")),
              deleteSession: () =>
                Promise.reject(new Error("Unexpected deletion")),
              listSessions: () =>
                Promise.resolve({ sessions: [], next: undefined }),
              extensions: {
                list: () => Promise.resolve([]),
                call: () => Promise.reject(new Error("Unexpected extension")),
                resume: () => Promise.reject(new Error("Unexpected extension")),
              },
              close: () => Promise.resolve(),
            },
            release: () => Promise.resolve(),
          }),
      }),
    ],
    sandbox: directSandbox(async (bindings) => {
      const tools = bindings.agents;
      if (tools?.send === undefined || tools.wait === undefined)
        throw new Error("Agent tools missing");
      await expect(
        tools.send({
          agentId: "agent-a",
          sessionId: "session-a",
          text: "Hello",
          delivery: "followUp",
          requestId: "model-refused-request",
        }),
      ).rejects.toThrow(diagnostic);
      const result = await tools.wait({
        agentId: "agent-a",
        sessionId: "session-a",
        commandId: "rejected",
        timeoutMs: 100,
      });
      expect(result).toEqual({
        commandId: "rejected",
        outcome: "failed",
        diagnostic,
      });
      return result;
    }),
  });
  const lease = await runtime.acquire();
  try {
    const prepared = await Effect.runPromise(
      lease.executeTool.prepare({
        type: "toolCall",
        id: "model-refusal",
        name: "execute",
        arguments: { code: "agents.send" },
      }),
    );
    const parts = await Effect.runPromise(
      Stream.runCollect(prepared.execute()),
    );
    expect(parts[0]).toMatchObject({
      type: "result",
      result: { isError: false },
    });
    expect(sent).toBe(false);
  } finally {
    await lease.release();
    await runtime.close();
  }
});

async function runAgentCode(
  directory: Parameters<typeof createAgentControlSource>[0],
  run: (
    tools: NonNullable<
      Parameters<Parameters<typeof directSandbox>[0]>[0]["agents"]
    >,
  ) => Promise<null>,
  sourceSessionId?: string,
  meta?: CapabilitySession["meta"],
) {
  let options: Parameters<typeof Mycelium.make>[0] = {
    sources: [createAgentControlSource(directory)],
    sandbox: directSandbox(async (bindings) => {
      const tools = bindings.agents;
      if (tools === undefined) throw new Error("Agent tools missing");
      return await run(tools);
    }),
  };
  if (sourceSessionId !== undefined)
    options = {
      ...options,
      session: { sessionId: sourceSessionId, commandId: "calling-work", meta },
    };
  const runtime = await Mycelium.make(options);
  const lease = await runtime.acquire();
  try {
    const prepared = await Effect.runPromise(
      lease.executeTool.prepare({
        type: "toolCall",
        id: "agent-control-model",
        name: "execute",
        arguments: { code: "return agents" },
      }),
    );
    return await Effect.runPromise(Stream.runCollect(prepared.execute()));
  } finally {
    await lease.release();
    await runtime.close();
  }
}

it("refuses agents.answer without invoking Session provenance before calling the host", async () => {
  const answer = vi.fn(() => Promise.resolve({ status: "not_found" as const }));
  let result: unknown;
  const parts = await runAgentCode(
    {
      list: () => Promise.resolve([]),
      answer,
      open: () => Promise.reject(new Error("unused")),
    },
    async (tools) => {
      if (tools.answer === undefined)
        throw new Error("Answer operation missing");
      result = await tools.answer({
        agentId: "child",
        sessionId: "child-session",
        askId: "ask-1",
        requestId: "answer-1",
        answers: { storage: { selected: ["SQLite"] } },
      });
      return null;
    },
  );
  expect(parts[0]).toMatchObject({
    type: "result",
    result: { isError: false },
  });
  expect(result).toEqual({ status: "refused", reason: "no_provenance" });
  expect(answer).not.toHaveBeenCalled();
});

it("preserves a sanitized answer conflict as a typed capability failure", async () => {
  const failures: Rejection[] = [];
  await runAgentCode(
    {
      list: () => Promise.resolve([]),
      answer: () =>
        Promise.reject(
          new ShiitakeError(
            "store",
            "conflict",
            "This request id was used for a different response",
          ),
        ),
      open: () => Promise.reject(new Error("unused")),
    },
    async (tools) => {
      if (tools.answer === undefined)
        throw new Error("Answer operation missing");
      failures.push(
        await captureRejection(
          tools.answer({
            agentId: "child",
            sessionId: "child-session",
            askId: "ask-1",
            requestId: "answer-1",
            answers: { storage: { selected: ["SQLite"] } },
          }),
        ),
      );
      return null;
    },
    "creator-session",
  );
  expect(failures).toMatchObject([
    {
      _tag: "CapabilityFailed",
      namespace: "agents",
      operation: "answer",
      cause: {
        kind: "OperationFailed",
        message:
          "answer:conflict: This request id was used for a different response",
      },
    },
  ]);
});

it("routes agents.answer through the invoking Session captured by the host", async () => {
  let result: unknown;
  let sourceSessionId: string | undefined;
  await runAgentCode(
    {
      list: () => Promise.resolve([]),
      answer: (input, sessionId) => {
        sourceSessionId = sessionId;
        expect(input).toMatchObject({
          agentId: "child",
          sessionId: "child-session",
          askId: "ask-1",
          requestId: "answer-1",
        });
        return Promise.resolve({
          status: "unavailable",
          reason: "unsupported",
        });
      },
      open: () => Promise.reject(new Error("unused")),
    },
    async (tools) => {
      if (tools.answer === undefined)
        throw new Error("Answer operation missing");
      result = await tools.answer({
        agentId: "child",
        sessionId: "child-session",
        askId: "ask-1",
        requestId: "answer-1",
        answers: { storage: { selected: ["SQLite"] } },
      });
      return null;
    },
    "creator-session",
  );
  expect(sourceSessionId).toBe("creator-session");
  expect(result).toEqual({ status: "unavailable", reason: "unsupported" });
});

it("routes agents.escalate through the invoking Session and names the answer in its result", async () => {
  const seen: string[] = [];
  const results: unknown[] = [];
  const directory = {
    list: () => Promise.resolve([]),
    escalate: (
      input: { itemId: string },
      sessionId: string,
    ): Promise<{ status: "escalated"; to: "person" }> => {
      seen.push(`${sessionId}:${input.itemId}`);
      return Promise.resolve({ status: "escalated", to: "person" });
    },
    open: () => Promise.reject(new Error("unused")),
  };
  await runAgentCode(
    directory,
    async (tools) => {
      if (tools.escalate === undefined)
        throw new Error("Escalate operation missing");
      results.push(
        await tools.escalate({
          agentId: "child",
          sessionId: "child-session",
          itemId: "ask-1",
        }),
      );
      return null;
    },
    "sender-session",
  );
  expect(seen).toEqual(["sender-session:ask-1"]);
  expect(results).toEqual([{ status: "escalated", to: "person" }]);
});

it("offers neither answer nor escalate to a host that cannot route them", async () => {
  await runAgentCode(
    {
      list: () => Promise.resolve([]),
      open: () => Promise.reject(new Error("unused")),
    },
    (tools) => {
      expect(tools.answer).toBeUndefined();
      expect(tools.escalate).toBeUndefined();
      expect(tools.goal).toBeUndefined();
      return Promise.resolve(null);
    },
  );
});

it("offers agents.goal only with the host door and passes the exact invoking Session", async () => {
  const calls: unknown[] = [];
  await runAgentCode(
    {
      list: () => Promise.resolve([]),
      open: () => Promise.reject(new Error("unused")),
      goal: (input, sessionId) => {
        calls.push({ input, sessionId });
        return Promise.resolve({ status: "resumed" });
      },
    },
    async (tools) => {
      if (tools.goal === undefined) throw new Error("Goal operation missing");
      expect(
        await tools.goal({
          agentId: "child",
          sessionId: "child-session",
          action: "resume",
          reason: "Review done",
        }),
      ).toEqual({ status: "resumed" });
      return null;
    },
    "first-parent-session",
  );
  expect(calls).toEqual([
    {
      input: {
        agentId: "child",
        sessionId: "child-session",
        action: "resume",
        reason: "Review done",
      },
      sessionId: "first-parent-session",
    },
  ]);
});

it("returns the items a waited-on Agent left waiting on the caller", async () => {
  const waitingOnYou = [
    { itemId: "ask-1", kind: "question", summary: "Branch" },
  ];
  const session = testSession(
    () => undefined,
    () =>
      Promise.resolve({
        acceptedSender: null,
        delegator: null,
        waitingOnYou,
        terminal: {
          commandId: "target",
          outcome: "completed" as const,
          sequence: 1,
          diagnostic: null,
        },
        content: "Asked, waiting.",
        usage: [],
        toolCalls: 0,
      }),
  );
  let result: unknown;
  await runAgentCode(
    {
      list: () => Promise.resolve([]),
      open: () =>
        Promise.resolve({
          agent: {
            capabilities: allSessionCapabilities,
            session: () => session,
            createSession: () => Promise.reject(new Error("unused")),
            deleteSession: () => Promise.reject(new Error("unused")),
            listSessions: () =>
              Promise.resolve({ sessions: [], next: undefined }),
            extensions: {
              list: () => Promise.resolve([]),
              call: () => Promise.reject(new Error("unused")),
              resume: () => Promise.reject(new Error("unused")),
            },
            close: () => Promise.resolve(),
          },
          release: () => Promise.resolve(),
        }),
    },
    async (tools) => {
      if (tools.wait === undefined) throw new Error("Wait operation missing");
      result = await tools.wait({
        agentId: "child",
        sessionId: "session-a",
        commandId: "target",
      });
      return null;
    },
  );
  expect(result).toMatchObject({
    commandId: "target",
    outcome: "completed",
    text: "Asked, waiting.",
    waitingOnYou,
  });
});

it("returns held custody to the delegated-work tool as waiting: recipient offline", async () => {
  const held = {
    status: "held" as const,
    reason: "recipient_offline" as const,
    message: "waiting: recipient offline" as const,
  };
  let result: unknown;
  await runAgentCode(
    {
      list: () => Promise.resolve([{ agentId: "child", name: "Child" }]),
      send: () => Promise.resolve(held),
      open: () => Promise.reject(new Error("unused")),
    },
    async (tools) => {
      if (tools.send === undefined) throw new Error("Send operation missing");
      result = await tools.send({
        agentId: "child",
        sessionId: "child-session",
        requestId: "held-request",
        text: "Work",
        delivery: "followUp",
      });
      return null;
    },
    "parent-session",
  );
  expect(result).toEqual(held);
});

const unregistered = () =>
  Promise.reject(
    new ShiitakeError(
      "model",
      "rejected",
      "Local model is not registered: openai/luna",
    ),
  );

const rejectionSchema = z.object({
  _tag: z.string().optional(),
  namespace: z.string().optional(),
  operation: z.string().optional(),
  cause: z.object({ kind: z.string(), message: z.string() }).optional(),
});
type Rejection = z.infer<typeof rejectionSchema>;

async function captureRejection(pending: Promise<unknown>): Promise<Rejection> {
  const [settled] = await Promise.allSettled([pending]);
  if (settled.status === "fulfilled")
    throw new Error("Expected the operation to fail");
  return rejectionSchema.parse(settled.reason);
}

it.each(["create", "setModel"] as const)(
  "%s model:rejected lists at most ten offered addresses",
  async (operation) => {
    const failures: Rejection[] = [];
    await runAgentCode(
      {
        list: () => Promise.resolve([]),
        create: unregistered,
        setModel: unregistered,
        models: () =>
          Promise.resolve(
            Array.from({ length: 12 }, (_, index) => ({
              address: `openai/offered-${String(index)}`,
              name: `Offered ${String(index)}`,
            })),
          ),
        open: () => Promise.reject(new Error("unused")),
      },
      async (tools) => {
        const call = tools[operation];
        if (call === undefined) throw new Error("Model operation missing");
        failures.push(
          await captureRejection(
            call(
              operation === "create"
                ? { requestId: "agent-request", model: "openai/luna" }
                : { agentId: "agent-a", model: "openai/luna" },
            ),
          ),
        );
        return null;
      },
    );
    const message = failures[0]?.cause?.message;
    expect(message).toContain("model:rejected:");
    for (let index = 0; index < 10; index += 1)
      expect(message).toContain(`openai/offered-${String(index)}`);
    expect(message).not.toContain("openai/offered-10");
    expect(message).not.toContain("openai/offered-11");
  },
);

it.each(["create", "setModel"] as const)(
  "%s admits a host model refusal as a typed capability failure",
  async (operation) => {
    const failures: Rejection[] = [];
    const parts = await runAgentCode(
      {
        list: () => Promise.resolve([]),
        create: unregistered,
        setModel: unregistered,
        open: () => Promise.reject(new Error("unused")),
      },
      async (tools) => {
        const call = tools[operation];
        if (call === undefined) throw new Error("Model operation missing");
        failures.push(
          await captureRejection(
            call(
              operation === "create"
                ? { requestId: "agent-request", model: "openai/luna" }
                : { agentId: "agent-a", model: "openai/luna" },
            ),
          ),
        );
        return null;
      },
    );
    expect(parts[0]).toMatchObject({ result: { isError: false } });
    expect(failures).toMatchObject([
      {
        _tag: "CapabilityFailed",
        namespace: "agents",
        operation,
        cause: {
          kind: "OperationFailed",
          message: "model:rejected: Local model is not registered: openai/luna",
        },
      },
    ]);
  },
);

it("keeps unexpected setModel failures out of the model refusal path", async () => {
  const failures: Rejection[] = [];
  await runAgentCode(
    {
      list: () => Promise.resolve([]),
      setModel: () => Promise.reject(new Error("store exploded")),
      open: () => Promise.reject(new Error("unused")),
    },
    async (tools) => {
      const setModel = tools.setModel;
      if (setModel === undefined) throw new Error("Model control missing");
      failures.push(
        await captureRejection(
          setModel({ agentId: "agent-a", model: "openai/gpt-6-luna" }),
        ),
      );
      return null;
    },
  );
  expect(failures).toHaveLength(1);
  expect(failures[0]).not.toMatchObject({ _tag: "CapabilityFailed" });
});

it("reports a failed model catalog privately without replacing the model refusal", async () => {
  const marker = "synthetic-private-model-catalog-marker";
  const catalogFailure = new Error(`Catalog unavailable ${marker}`);
  const report = vi.spyOn(console, "log").mockImplementation(() => undefined);
  onTestFinished(() => {
    report.mockRestore();
  });
  const failures: Rejection[] = [];
  await runAgentCode(
    {
      list: () => Promise.resolve([]),
      setModel: unregistered,
      models: () => Promise.reject(catalogFailure),
      open: () => Promise.reject(new Error("unused")),
    },
    async (tools) => {
      const setModel = tools.setModel;
      if (setModel === undefined) throw new Error("Model control missing");
      failures.push(
        await captureRejection(
          setModel({ agentId: "agent-a", model: "openai/luna" }),
        ),
      );
      return null;
    },
  );
  expect(failures[0]).toMatchObject({
    _tag: "CapabilityFailed",
    namespace: "agents",
    operation: "setModel",
    cause: {
      kind: "OperationFailed",
      message: "model:rejected: Local model is not registered: openai/luna",
    },
  });
  await vi.waitFor(() => {
    const retained = report.mock.calls
      .flatMap((args: unknown[]) => args)
      .filter(Redacted.isRedacted)
      .map(Redacted.value);
    expect(retained).toContain(catalogFailure);
  });
  const logged = JSON.stringify(report.mock.calls);
  expect(logged).toContain("agent-control.model-catalog");
  expect(logged).not.toContain(marker);
  expect(JSON.stringify(failures)).not.toContain(marker);
});

it("create returns a usable sessionId", async () => {
  const sessions = new Set<string>();
  const creationRequests: string[] = [];
  const sends: string[] = [];
  let released = 0;
  const session = testSession((text) => sends.push(text));
  const agent: SessionAgent = {
    capabilities: allSessionCapabilities,
    createSession: (requestId) => {
      creationRequests.push(requestId);
      sessions.add("session-first");
      return Promise.resolve("session-first");
    },
    deleteSession: () => Promise.resolve(false),
    listSessions: () => Promise.resolve({ sessions: [], next: undefined }),
    extensions: {
      list: () => Promise.resolve([]),
      resume: () => Promise.reject(new Error("unused")),
      call: () => Promise.reject(new Error("unused")),
    },
    session: (sessionId) => {
      if (!sessions.has(sessionId)) throw new Error("Session does not exist");
      return session;
    },
    close: () => Promise.resolve(),
  };
  const directory: Parameters<typeof createAgentControlSource>[0] = {
    list: () => Promise.resolve([]),
    create: () => Promise.resolve({ agentId: "agent-new", name: "New Agent" }),
    send: (request, sourceSessionId) => {
      expect(sourceSessionId).toBe("parent-session");
      if (request.sessionId === undefined)
        return Promise.reject(new Error("steer needs the returned Session"));
      return agent.session(request.sessionId).send(request.text, {
        requestId: request.requestId,
        delivery: request.delivery,
      });
    },
    open: (agentId: string) => {
      expect(agentId).toBe("agent-new");
      return Promise.resolve({
        agent,
        release: () => {
          released += 1;
          return Promise.resolve();
        },
      });
    },
  };
  const created: z.core.util.JSONType[] = [];
  await runAgentCode(
    directory,
    async (tools) => {
      if (tools.create === undefined) throw new Error("create missing");
      created.push(z.json().parse(await tools.create({ requestId: "spawn" })));
      created.push(z.json().parse(await tools.create({ requestId: "spawn" })));
      return null;
    },
    "parent-session",
  );
  expect(created[0]).toMatchObject({
    agentId: "agent-new",
    sessionId: "session-first",
  });
  expect(created[1]).toEqual(created[0]);
  const target = z
    .object({ agentId: z.string(), sessionId: z.string() })
    .parse(created[0]);
  await runAgentCode(
    directory,
    async (tools) => {
      if (tools.send === undefined) throw new Error("send missing");
      await tools.send({
        ...target,
        requestId: "work",
        text: "start work",
        delivery: "steer",
      });
      return null;
    },
    "parent-session",
  );
  expect(creationRequests).toEqual(["spawn", "spawn"]);
  expect(sends).toEqual(["start work"]);
  expect(released).toBe(2);
});

it("lists only host-offered models and keeps valid setModel a null result", async () => {
  const changes: unknown[] = [];
  const results: z.core.util.JSONType[] = [];
  const parts = await runAgentCode(
    {
      list: () => Promise.resolve([]),
      models: () =>
        Promise.resolve([
          { address: "openai/gpt-6-luna", name: "GPT-6 Luna" },
          { address: "openai/gpt-6-sol", name: "GPT-6 Sol" },
        ]),
      setModel: (input) => {
        changes.push(input);
        return Promise.resolve();
      },
      open: () => Promise.reject(new Error("unused")),
    },
    async (tools) => {
      const { models, setModel } = tools;
      if (models === undefined || setModel === undefined)
        throw new Error("Model operations missing");
      results.push(
        z.json().parse(await models({})),
        z
          .json()
          .parse(
            await setModel({ agentId: "agent-a", model: "openai/gpt-6-luna" }),
          ),
      );
      return null;
    },
  );
  expect(parts[0]).toMatchObject({ result: { isError: false } });
  expect(results).toEqual([
    {
      models: [
        { address: "openai/gpt-6-luna", name: "GPT-6 Luna" },
        { address: "openai/gpt-6-sol", name: "GPT-6 Sol" },
      ],
      truncated: false,
    },
    null,
  ]);
  expect(changes).toEqual([
    {
      agentId: "agent-a",
      model: { providerId: "openai", modelId: "gpt-6-luna" },
    },
  ]);
});

function assistantMessage(
  commandId: string,
  sequence: number,
  content: AssistantMessage["content"],
): SessionMessage {
  return {
    id: `message-${String(sequence)}`,
    sequence,
    commandId,
    value: {
      role: "assistant",
      content,
      api: "openai-responses",
      provider: "openai",
      model: "gpt-6-luna",
      usage: {
        input: 0,
        output: 0,
        cacheRead: 0,
        cacheWrite: 0,
        totalTokens: 0,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
      },
      stopReason: "stop",
      timestamp: sequence,
    },
  };
}

async function waitWithHistory(
  outcome: SessionTerminal["outcome"],
  messages: readonly SessionMessage[],
) {
  const terminal: SessionTerminal = {
    commandId: "target",
    outcome,
    sequence: 10,
    diagnostic: outcome === "failed" ? "provider refused" : null,
  };
  const snapshot: SessionSnapshot = {
    ...baseline,
    messages,
    terminals: [terminal],
  };
  const session: Session = {
    ...testSession(undefined, () =>
      Promise.resolve({
        acceptedSender: null,
        waitingOnYou: [],
        delegator: null,
        terminal,
        content:
          messages
            .flatMap((message) =>
              message.commandId === "target" &&
              message.value.role === "assistant"
                ? [message.value]
                : [],
            )
            .at(-1)
            ?.content.flatMap((part) =>
              part.type === "text" ? [part.text] : [],
            )
            .join("") ?? "",
        usage: [],
        toolCalls: 0,
      }),
    ),
    read: () => Promise.resolve(snapshot),
  };
  const agent: SessionAgent = {
    capabilities: allSessionCapabilities,
    createSession: () => Promise.reject(new Error("unused")),
    deleteSession: () => Promise.resolve(false),
    listSessions: () => Promise.resolve({ sessions: [], next: undefined }),
    extensions: {
      list: () => Promise.resolve([]),
      resume: () => Promise.reject(new Error("unused")),
      call: () => Promise.reject(new Error("unused")),
    },
    session: () => session,
    close: () => Promise.resolve(),
  };
  const results: z.core.util.JSONType[] = [];
  await runAgentCode(
    {
      list: () => Promise.resolve([]),
      open: () => Promise.resolve({ agent, release: () => Promise.resolve() }),
    },
    async (tools) => {
      const wait = tools.wait;
      if (wait === undefined) throw new Error("Agent wait missing");
      results.push(
        z.json().parse(
          await wait({
            agentId: "agent-a",
            sessionId: "session-a",
            commandId: "target",
            timeoutMs: 1000,
          }),
        ),
      );
      return null;
    },
    "calling-session",
  );
  return results[0];
}

it("the terminal-only wait helper admits an expired budget as a typed capability failure", async () => {
  const signal = new AbortController().signal;
  const readSettlement = vi.fn<Session["readSettlement"]>(() =>
    Promise.resolve(undefined),
  );
  await expect(
    waitForAgentSettlement(
      testSession(undefined, readSettlement),
      "target",
      1000,
      signal,
      Date.now() - 2000,
    ),
  ).rejects.toMatchObject({
    _tag: "CapabilityFailed",
    namespace: "agents",
    operation: "wait",
    cause: {
      kind: "OperationFailed",
      message: "Agent wait timed out; no terminal observed. Call wait again.",
    },
  });
  expect(readSettlement).toHaveBeenCalledExactlyOnceWith("target", {
    timeoutMs: 0,
    signal,
  });
});

it("wait returns a completed command's final assistant text", async () => {
  await expect(
    waitWithHistory("completed", [
      assistantMessage("target", 1, [{ type: "text", text: "Working." }]),
      assistantMessage("other", 2, [{ type: "text", text: "Not mine." }]),
      assistantMessage("target", 3, [
        { type: "thinking", thinking: "private" },
        { type: "text", text: "Done: " },
        { type: "text", text: "three files." },
      ]),
    ]),
  ).resolves.toEqual({
    commandId: "target",
    outcome: "completed",
    text: "Done: three files.",
    truncated: false,
  });
});

it.each(["failed", "cancelled"] as const)(
  "wait returns a %s outcome without assistant text",
  async (outcome) => {
    const result = await waitWithHistory(outcome, [
      assistantMessage("target", 1, [{ type: "text", text: "partial" }]),
    ]);
    expect(result).toEqual(
      outcome === "failed"
        ? { commandId: "target", outcome, diagnostic: "provider refused" }
        : { commandId: "target", outcome },
    );
  },
);

it.each([
  { channel: true, origin: "member" },
  { channel: false, origin: "member" },
  { channel: false, origin: "outside" },
  { channel: false, origin: "unknown" },
] as const)(
  "tells why another Agent's work failed only to member work (channel: $channel, origin: $origin)",
  async ({ channel, origin }) => {
    const outside = channel || origin !== "member";
    const diagnostic = "reason_unavailable: provider=private-provider";
    const answer: SessionMessage = {
      id: "answer",
      sequence: 1,
      commandId: "target",
      value: {
        ...fauxAssistantMessage("Earlier answer"),
        provider: "openai",
      },
    };
    const refusal: SessionMessage = {
      id: "refusal",
      sequence: 2,
      commandId: "target",
      value: {
        ...fauxAssistantMessage("A card payment is disputed", {
          stopReason: "error",
          errorMessage: "credit_disputed",
        }),
        providerError: "private provider body",
        modelFailure: {
          provider: "private-provider",
          cause: { code: "insufficient_credit" },
        },
        diagnostics: [{ type: "host_text", timestamp: 1 }],
      },
    };
    // Kept as answers, yet each still carries why it ended.
    const cutShort = (["aborted", "length"] as const).map(
      (stopReason, index): SessionMessage => ({
        ...refusal,
        id: stopReason,
        sequence: index + 4,
        commandId: stopReason,
        value: {
          ...refusal.value,
          ...fauxAssistantMessage(`Half an answer (${stopReason})`, {
            stopReason,
            errorMessage: "private stop reason",
          }),
          diagnostics: [{ type: "private_detail", timestamp: 1 }],
        },
      }),
    );
    const notice = {
      id: "notice",
      sequence: 6,
      at: 1,
      trigger: "threshold",
      result: "failed",
      diagnostic:
        "The credit that is left does not cover shortening this chat.",
    } as const;
    const snapshot: SessionSnapshot = {
      ...baseline,
      messages: [answer, refusal, ...cutShort],
      compactionNotices: [notice],
      terminals: [
        {
          commandId: "target",
          outcome: "failed",
          sequence: 3,
          diagnostic,
          meta: { cancelledBy: "private_member" },
        },
      ],
    };
    const session: Session = {
      ...testSession(undefined, () =>
        Promise.resolve({
          acceptedSender: null,
          waitingOnYou: [],
          delegator: null,
          terminal: {
            commandId: "target",
            outcome: "failed",
            sequence: 3,
            diagnostic,
          },
          content: "A card payment is disputed",
          usage: [],
          toolCalls: 0,
        }),
      ),
      read: () => Promise.resolve(snapshot),
    };
    const agent: SessionAgent = {
      capabilities: allSessionCapabilities,
      createSession: () => Promise.reject(new Error("unused")),
      deleteSession: () => Promise.resolve(false),
      listSessions: () => Promise.resolve({ sessions: [], next: undefined }),
      extensions: {
        list: () => Promise.resolve([]),
        resume: () => Promise.reject(new Error("unused")),
        call: () => Promise.reject(new Error("unused")),
      },
      session: () => session,
      close: () => Promise.resolve(),
    };
    const seen: unknown[] = [];
    await runAgentCode(
      {
        list: () => Promise.resolve([]),
        isOutsideSession: () => channel,
        open: () =>
          Promise.resolve({ agent, release: () => Promise.resolve() }),
      },
      async (tools) => {
        const { wait, read } = tools;
        if (wait === undefined || read === undefined)
          throw new Error("Agent tools missing");
        const target = { agentId: "agent-a", sessionId: "session-a" };
        seen.push(
          await wait({ ...target, commandId: "target", timeoutMs: 1000 }),
          await read(target),
        );
        return null;
      },
      "calling-session",
      origin === "member"
        ? undefined
        : origin === "unknown"
          ? { workOrigin: { kind: "unknown" } }
          : {
              workOrigin: {
                kind: "outside",
                sources: [
                  {
                    sessionId: "visitor-session",
                    bindingId: "website-binding",
                    provider: "web",
                  },
                ],
              },
            },
    );
    const [waited, page] = seen;
    const neutral = "The Agent could not answer this. Please try again later.";
    expect(waited).toEqual({
      commandId: "target",
      outcome: "failed",
      diagnostic: outside ? neutral : diagnostic,
    });
    expect(JSON.stringify(page)).toContain("Earlier answer");
    if (outside) {
      expect(JSON.stringify(page)).toContain(neutral);
      expect(JSON.stringify(seen)).not.toMatch(
        /disputed|private|insufficient_credit|reason_unavailable|credit/u,
      );
      expect(JSON.stringify(page)).toContain("Half an answer (aborted)");
      expect(JSON.stringify(page)).toContain("Half an answer (length)");
      expect(page).toMatchObject({
        compactionNotices: [{ ...notice, diagnostic: null }],
      });
    } else expect(page).toEqual(snapshot);
  },
);

it("wait truncates long final text and flags it", async () => {
  const result = z
    .object({ text: z.string(), truncated: z.boolean() })
    .parse(
      await waitWithHistory("completed", [
        assistantMessage("target", 1, [
          { type: "text", text: "a".repeat(20_000) },
        ]),
      ]),
    );
  expect(result.truncated).toBe(true);
  expect(result.text).toBe("a".repeat(16_384));
});

// Runtime: Node 24, `node:sqlite`, through the public Mycelium door.
it("read pages back with before through a full Woodstock history", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    Effect.runSync(prepareWoodstockSchema(fixture.owner));
    const history = writeLargeSession(fixture.owner, {
      sessionId: "session-a",
      turns: 160,
      compactEvery: 50,
      keepTurns: 5,
    });
    const reads: unknown[] = [];
    const session: Session = {
      ...testSession(),
      read: (options) => {
        reads.push(options);
        return Promise.resolve(
          readClientSnapshot(
            fixture.owner,
            "session-a",
            decodeClientReadOptions(options),
            { facts: idleActivity, toolOutput: [], readProgress: () => null },
          ),
        );
      },
    };
    const agent: SessionAgent = {
      capabilities: allSessionCapabilities,
      createSession: () => Promise.reject(new Error("unused")),
      deleteSession: () => Promise.resolve(false),
      listSessions: () => Promise.resolve({ sessions: [], next: undefined }),
      extensions: {
        list: () => Promise.resolve([]),
        resume: () => Promise.reject(new Error("unused")),
        call: () => Promise.reject(new Error("unused")),
      },
      session: () => session,
      close: () => Promise.resolve(),
    };
    const page = z.object({
      hasMore: z.boolean(),
      oldestCursor: z.string().nullable(),
      messages: z.array(z.object({ id: z.string() })),
    });
    const pages: z.infer<typeof page>[] = [];
    await runAgentCode(
      {
        list: () => Promise.resolve([]),
        open: () =>
          Promise.resolve({ agent, release: () => Promise.resolve() }),
      },
      async (tools) => {
        const read = tools.read;
        if (read === undefined) throw new Error("Agent read missing");
        let before: string | null = null;
        for (;;) {
          const current = page.parse(
            await read({ agentId: "agent-a", sessionId: "session-a", before }),
          );
          pages.push(current);
          if (!current.hasMore) break;
          before = current.oldestCursor;
        }
        return null;
      },
    );

    const ids = [...pages]
      .reverse()
      .flatMap(({ messages }) => messages.map(({ id }) => id));
    expect(ids).toEqual(
      history.turns.flatMap(({ commandId, assistantId }) => [
        commandId,
        assistantId,
      ]),
    );
    expect(ids.length).toBeGreaterThan(200);
    expect(pages.length).toBeGreaterThan(1);
    expect(reads[0]).toEqual({});
    expect(reads[1]).toEqual({ before: pages[0]?.oldestCursor });
  } finally {
    fixture.close();
  }
});

it("preserves the typed unknown cancellation result through the public Mycelium door", async () => {
  const session: Session = {
    ...testSession(),
    cancel: () => Promise.resolve({ status: "unknown" }),
  };
  const agent: SessionAgent = {
    capabilities: allSessionCapabilities,
    createSession: () => Promise.reject(new Error("unused")),
    deleteSession: () => Promise.resolve(false),
    listSessions: () => Promise.resolve({ sessions: [], next: undefined }),
    extensions: {
      list: () => Promise.resolve([]),
      resume: () => Promise.reject(new Error("unused")),
      call: () => Promise.reject(new Error("unused")),
    },
    session: () => session,
    close: () => Promise.resolve(),
  };
  const results: unknown[] = [];
  const parts = await runAgentCode(
    {
      list: () => Promise.resolve([]),
      open: () => Promise.resolve({ agent, release: () => Promise.resolve() }),
    },
    async ({ cancel }) => {
      if (cancel === undefined) throw new Error("Agent cancellation missing");
      results.push(
        await cancel({
          agentId: "agent-a",
          sessionId: "session-a",
          commandId: "missing",
        }),
      );
      return null;
    },
  );
  expect(parts[0]).toMatchObject({
    type: "result",
    result: { isError: false },
  });
  expect(results).toEqual([{ status: "unknown" }]);
});

it.each([true, false])(
  "host recall receives only the trusted invoking Session (present: %s)",
  async (hasSession) => {
    const calls: unknown[] = [];
    const options = {
      sources: [
        createAgentControlSource({
          list: () => Promise.resolve([]),
          open: () =>
            Promise.reject(
              new Error(
                "Host-scoped recall must not use the raw client request ID",
              ),
            ),
          recall: (task, sourceSessionId) => {
            calls.push({ task, sourceSessionId });
            return Promise.resolve({ status: "unknown" });
          },
        }),
      ],
      sandbox: directSandbox(async ({ agents }) => {
        const recall = agents?.recall;
        if (recall === undefined) throw new Error("Recall missing");
        const task = {
          agentId: "child",
          sessionId: "child-main",
          requestId: "caller-request",
        };
        await expect(
          recall({ ...task, sourceSessionId: "forged-parent" }),
        ).rejects.toThrow();
        await expect(
          recall({ ...task, author: "forged-author" }),
        ).rejects.toThrow();
        await expect(
          recall({ ...task, onlyIfPending: false }),
        ).rejects.toThrow();
        if (!hasSession) {
          await expect(recall(task)).rejects.toThrow(
            "Recall requires an invoking Session",
          );
          return null;
        }
        return recall(task);
      }),
    };
    const runtime = await Mycelium.make(
      hasSession
        ? { ...options, session: { sessionId: "trusted-parent" } }
        : options,
    );
    const lease = await runtime.acquire();
    try {
      const prepared = await Effect.runPromise(
        lease.executeTool.prepare({
          type: "toolCall",
          id: "host-recall",
          name: "execute",
          arguments: { code: "agents.recall" },
        }),
      );
      const result = await Effect.runPromise(
        Stream.runCollect(prepared.execute()),
      );
      expect(result[0]).toMatchObject({
        type: "result",
        result: { isError: false },
      });
      expect(calls).toEqual(
        hasSession
          ? [
              {
                task: {
                  agentId: "child",
                  sessionId: "child-main",
                  requestId: "caller-request",
                },
                sourceSessionId: "trusted-parent",
              },
            ]
          : [],
      );
    } finally {
      await lease.release();
      await runtime.close();
    }
  },
);

it("requires host request ownership before advertising send and recall", async () => {
  const advertised: boolean[] = [];
  await runAgentCode(
    {
      list: () => Promise.resolve([]),
      open: () => Promise.reject(new Error("no request owner was supplied")),
    },
    (tools) => {
      advertised.push(tools.send !== undefined, tools.recall !== undefined);
      return Promise.resolve(null);
    },
    "trusted-source-session",
  );
  expect(advertised).toEqual([false, false]);
});

it("agents.status shows an Agent that ended its turn with work still assigned, apart from working, waiting and finished ones", async () => {
  const goalSlot = (
    state: "active" | "paused",
    pauseCause: { kind: string; detail: string | null } | null,
  ) => ({
    status: "running" as const,
    revision: "r",
    value: {
      goal: {
        revision: "g",
        objective: "Land the mesh lane",
        state,
        startedAt: 1,
        pauseCause,
      },
      ended: [],
      omitted: 0,
    },
  });
  const person = { agentId: "director", sessionId: "director-session" };
  const snapshots = {
    acked: {
      parent: { ...person, name: "director" },
      extensions: { "botanical-session-goal": goalSlot("active", null) },
    },
    blocked: {
      parent: { ...person, name: "director" },
      extensions: {
        "botanical-session-goal": goalSlot("paused", {
          kind: "blocked",
          detail: null,
        }),
      },
    },
    busy: { parent: { ...person, name: "director" } },
    asks: {
      parent: { ...person, name: "director" },
      attention: [
        {
          id: "ask-1",
          kind: "question",
          summary: "Which branch?",
          since: 1,
          extensionId: "botanical-session-question",
          inbox: false,
          waitingOn: { ...person, name: "director" },
        },
      ],
    },
    done: { parent: { ...person, name: "director" } },
    later: { parent: { ...person, name: "director" } },
    stranger: {
      parent: { agentId: "other", sessionId: "other-session", name: "other" },
      extensions: { "botanical-session-goal": goalSlot("active", null) },
    },
  } satisfies Record<string, Partial<SessionSnapshot>>;
  const rowState = {
    acked: "done",
    blocked: "done",
    busy: "running",
    asks: "done",
    done: "done",
    later: "unknown",
    stranger: "done",
  } as const;
  const agent: SessionAgent = {
    capabilities: allSessionCapabilities,
    createSession: () => Promise.reject(new Error("unused")),
    deleteSession: () => Promise.reject(new Error("unused")),
    listSessions: () =>
      Promise.resolve({
        sessions: Object.entries(rowState).map(([sessionId, state]) => ({
          sessionId,
          createdAt: 1,
          lastActivityAt: 2,
          settledAt: 2,
          title: sessionId,
          state,
        })),
        next: undefined,
      }),
    extensions: {
      list: () => Promise.reject(new Error("unused")),
      resume: () => Promise.reject(new Error("unused")),
      call: () => Promise.reject(new Error("unused")),
    },
    session: (sessionId) => ({
      ...testSession(),
      read: () =>
        Promise.resolve({
          ...baseline,
          sessionId,
          ...Object.entries(snapshots).find(([id]) => id === sessionId)?.[1],
        }),
    }),
    close: () => Promise.resolve(),
  };
  let status: unknown;
  await runAgentCode(
    {
      callerAgentId: () => "director",
      list: () => Promise.resolve([]),
      open: () => Promise.resolve({ agent, release: () => Promise.resolve() }),
    },
    async (tools) => {
      if (tools.status === undefined) throw new Error("status missing");
      status = await tools.status({ agentId: "worker" });
      return null;
    },
    "director-session",
  );
  expect(status).toEqual({
    truncated: false,
    sessions: [
      {
        sessionId: "acked",
        title: "acked",
        lastActivityAt: 2,
        state: "stopped_with_work_assigned",
        objective: "Land the mesh lane",
      },
      {
        sessionId: "blocked",
        title: "blocked",
        lastActivityAt: 2,
        state: "stopped_with_work_assigned",
        objective: "Land the mesh lane",
        pausedBy: "blocked",
      },
      {
        sessionId: "busy",
        title: "busy",
        lastActivityAt: 2,
        state: "working",
      },
      {
        sessionId: "asks",
        title: "asks",
        lastActivityAt: 2,
        state: "waiting",
        waitingOn: "director",
      },
      {
        sessionId: "done",
        title: "done",
        lastActivityAt: 2,
        state: "finished",
      },
      {
        sessionId: "later",
        title: "later",
        lastActivityAt: 2,
        state: "unknown",
      },
    ],
  });
});

it("agents.status lists every Session of an Agent the caller's Agent created, mail-delegated ones from any of its Sessions, and no one else's", async () => {
  const delegated = new Set(["delegated"]);
  const agent: SessionAgent = {
    capabilities: allSessionCapabilities,
    createSession: () => Promise.reject(new Error("unused")),
    deleteSession: () => Promise.reject(new Error("unused")),
    listSessions: () =>
      Promise.resolve({
        sessions: ["steered", "unsent", "delegated"].map((sessionId) => ({
          sessionId,
          createdAt: 1,
          lastActivityAt: 2,
          settledAt: 2,
          title: sessionId,
          state: "running" as const,
        })),
        next: undefined,
      }),
    extensions: {
      list: () => Promise.reject(new Error("unused")),
      resume: () => Promise.reject(new Error("unused")),
      call: () => Promise.reject(new Error("unused")),
    },
    session: (sessionId) => ({
      ...testSession(),
      read: () => {
        const snapshot: SessionSnapshot = { ...baseline, sessionId };
        return Promise.resolve(
          delegated.has(sessionId)
            ? {
                ...snapshot,
                parent: {
                  agentId: "director",
                  sessionId: "director-session",
                  name: "director",
                },
              }
            : snapshot,
        );
      },
    }),
    close: () => Promise.resolve(),
  };
  const statusFor = async (callerAgentId: string, createdBy: string | null) => {
    let status: unknown;
    await runAgentCode(
      {
        callerAgentId: () => callerAgentId,
        list: () =>
          Promise.resolve([{ agentId: "worker", name: "Worker", createdBy }]),
        open: () =>
          Promise.resolve({ agent, release: () => Promise.resolve() }),
      },
      async (tools) => {
        if (tools.status === undefined) throw new Error("status missing");
        status = await tools.status({ agentId: "worker" });
        return null;
      },
      // A new Session of the parent Agent, not the one that sent the work.
      "new-director-session",
    );
    return status;
  };
  const sessionIds = (status: unknown) =>
    z
      .object({ sessions: z.array(z.object({ sessionId: z.string() })) })
      .parse(status)
      .sessions.map(({ sessionId }) => sessionId);
  // The caller's Agent made the worker: every one of its Sessions is listed.
  expect(sessionIds(await statusFor("director", "director"))).toEqual([
    "steered",
    "unsent",
    "delegated",
  ]);
  // A peer it delegated to by mail: only the Session that mail opened.
  expect(sessionIds(await statusFor("director", null))).toEqual(["delegated"]);
  expect(sessionIds(await statusFor("stranger", "director"))).toEqual([]);
});

it.each(["connected", "disconnected", "unknown"] as const)(
  "reports linked %s facts without opening hosted Sessions",
  async (connection) => {
    const facts = {
      kind: "linked" as const,
      connection,
      sessionState: "not_reported" as const,
      letters: [],
      truncated: false,
    };
    const open = vi.fn(() =>
      Promise.reject(
        new Error("linked status must not use hosted Session inventory"),
      ),
    );
    const linkedStatus = vi.fn(() => Promise.resolve(facts));
    let status: unknown;
    await runAgentCode(
      { list: () => Promise.resolve([]), open, linkedStatus },
      async (tools) => {
        if (tools.status === undefined) throw new Error("status missing");
        status = await tools.status({ agentId: "linked-worker" });
        return null;
      },
      "director-session",
    );
    expect(status).toEqual(facts);
    expect(linkedStatus).toHaveBeenCalledOnce();
    expect(open).not.toHaveBeenCalled();
    expect(status).not.toHaveProperty("sessions");
  },
);
