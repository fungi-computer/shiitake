import {
  getSystemMessageText,
  type Context,
  type Message,
} from "@earendil-works/pi-ai";
import {
  fauxAssistantMessage,
  fauxToolCall,
} from "@earendil-works/pi-ai/providers/faux";
import { fauxModel } from "@fungi.computer/mule/testing";
import { directSandbox } from "@fungi.computer/mycelium/testing";
import type { HostMetaOptions } from "@fungi.computer/session-wire/host-meta";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { SUMMARIZATION_SYSTEM_PROMPT } from "../../src/internal/compaction/utils.js";
import { Shiitake, type ModelAcquisition } from "../../src/index.js";
import {
  compatibilityRunDependencies,
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
} from "./native-sqlite-owner.fixture.js";
import { requestMessages } from "./model-context.js";

export type Reply = Parameters<
  ReturnType<typeof fauxModel>["setResponses"]
>[0][number];

function gate() {
  let open: () => void = () => undefined;
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { open, opened };
}

/** An assistant turn that runs the slow command. */
export const runCommand = (id = "slow-call") =>
  fauxAssistantMessage(
    fauxToolCall("execute", { code: "return await build();" }, { id }),
    { stopReason: "toolUse" },
  );

/** One request as `role: text` lines, in the order the model reads them. */
export function lines(context: Context | undefined): readonly string[] {
  const text = ({ content }: Message) =>
    Array.isArray(content)
      ? content
          .map((part) =>
            part.type === "text"
              ? part.text
              : part.type === "toolCall"
                ? `<${part.id}>`
                : "",
          )
          .join("")
      : content;
  return requestMessages(context).map(
    (message) => `${message.role}: ${text(message)}`,
  );
}

/** One Agent whose first command runs until the test ends it. */
export async function openSendNowAgent(
  replies: readonly Reply[],
  options: Readonly<{
    databasePath?: string;
    contextWindow?: number;
    /** Write answers at a pace, so a test can act on a half-written one. */
    tokensPerSecond?: number;
    meta?: HostMetaOptions;
    compaction?: Parameters<typeof Shiitake.make>[0]["compaction"];
    /** What the model door adds, such as its answer about held credit. */
    door?: Partial<ModelAcquisition>;
    /** What the host says became of a command after a restart. */
    recover?: () => Promise<string>;
  }> = {},
) {
  const fixture = createNativeSqliteOwnerFixture(options.databasePath);
  const runtime = createCompatibilityRuntimeHost();
  const dependencies = compatibilityRunDependencies();
  const faux = fauxModel(
    [],
    options.tokensPerSecond !== undefined
      ? {
          tokensPerSecond: options.tokensPerSecond,
          tokenSize: { min: 8, max: 8 },
        }
      : options.contextWindow === undefined
        ? undefined
        : {
            models: [
              {
                id: "faux-1",
                contextWindow: options.contextWindow,
                maxTokens: 100_000,
              },
            ],
            tokenSize: { min: 1000, max: 1000 },
          },
  );
  const requests: Context[] = [];
  const settled: string[] = [];
  const started = gate();
  const finish = gate();
  let stopped = false;
  let commands = 0;
  const script = [...replies];
  const answer: Reply = (context, ...rest) => {
    const [system] = context.messages;
    if (
      system?.role === "system" &&
      getSystemMessageText(system) === SUMMARIZATION_SYSTEM_PROMPT
    )
      return fauxAssistantMessage("SUMMARY");
    requests.push(structuredClone(context));
    const reply = script.shift();
    if (reply === undefined) throw new Error("No scripted reply is left");
    return "role" in reply ? reply : reply(context, ...rest);
  };
  // Summaries come on top of the script, one or two for each.
  faux.setResponses(Array.from({ length: replies.length + 4 }, () => answer));
  const agent = await Shiitake.make({
    ...dependencies,
    store: fixture.owner,
    runtime: runtime.runtime,
    ...(options.meta !== undefined && { meta: options.meta }),
    compaction: options.compaction ?? {},
    model: {
      acquire: () =>
        Promise.resolve({
          model: faux.model,
          retryable: () => false,
          stream: faux.stream,
          release: () => Promise.resolve(),
          ...options.door,
        }),
    },
    tools: {
      ...(options.recover !== undefined && {
        recoverInterruptedTool: options.recover,
      }),
      onToolSettled: ({ toolCallId }) => settled.push(toolCallId),
      sandbox: directSandbox(async (_bindings, signal) => {
        commands += 1;
        if (commands > 1) return "quick answer";
        started.open();
        signal.addEventListener("abort", () => {
          stopped = true;
        });
        await finish.opened;
        return "build is green";
      }),
    },
  });
  return {
    agent,
    owner: fixture.owner,
    requests,
    /** Calls the host was told are over. */
    settled,
    /** The command is running. */
    started: started.opened,
    /** Let the command end by itself. */
    finish: finish.open,
    /** Whether anything told the command to stop. */
    stopped: () => stopped,
    run: () => runtime.runNext(),
    session: (id = "chat", meta?: { author: string }) =>
      agent.withMeta(meta, "person").session(id),
    close: async () => {
      await agent.close();
      fixture.close();
    },
  };
}

/** A directory for a store file and the copy a crash would leave of it. */
export async function withStoreFiles(
  test: (paths: Readonly<{ live: string; crashed: string }>) => Promise<void>,
) {
  const directory = await mkdtemp(join(tmpdir(), "shiitake-send-now-"));
  try {
    await test({
      live: join(directory, "live.sqlite"),
      crashed: join(directory, "crashed.sqlite"),
    });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}
