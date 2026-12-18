import type { CloudflareShiitakeState } from "./runtime-state.js";
import { DatabaseSync } from "node:sqlite";
import { fromNodeSqlite } from "@fungi.computer/watchdog/node-sqlite";
import { fauxModel, type FauxResponseStep } from "@fungi.computer/mule/testing";
import { rejectingSandbox } from "@fungi.computer/mycelium/testing";
import type { ExtensionRosterV0, RosteredExtensionV0 } from "./extensions.js";
import { type Json } from "@fungi.computer/session-wire/extensions";
import * as Schema from "effect/Schema";
import * as z from "zod";
import {
  fauxAssistantMessage,
  fauxToolCall,
} from "@earendil-works/pi-ai/providers/faux";
import { GuestThrew, type Sandbox } from "@fungi.computer/mycelium";
import {
  Shiitake,
  type ModelSource,
  type RuntimeHost,
  type ShiitakeOwnerAgent,
  type ShiitakeOptions,
  type SqliteOwner,
} from "./index.js";
import { type SessionSnapshot } from "@fungi.computer/session-wire";

/** Product finalizer grace, exposed for tests that wait for durable queue settlement. */
export { runFinalizerGraceMs } from "./internal/run-scope.js";

const settlementBudgetSchema = z.int().min(1).max(1_000).default(1_000);

/** A deterministic model source for trusted tests; no provider account or I/O. */
export function fauxModelSource(
  replies: readonly FauxResponseStep[],
): ModelSource {
  return {
    acquire: ({ signal }) => {
      signal.throwIfAborted();
      const faux = fauxModel(replies);
      return Promise.resolve({
        model: faux.model,
        stream: faux.stream,
        retryable: faux.retryable,
        release: () => Promise.resolve(),
      });
    },
    describe: ({ signal }) => {
      signal.throwIfAborted();
      return Promise.resolve({
        contextWindow: fauxModel(replies).model.contextWindow,
      });
    },
  };
}

/** One scripted model tool call; the scripted sandbox runs exactly this call. */
export class ScriptedToolCall {
  constructor(
    /** `<alias>.<operation>` as the model would call it, e.g. `bookmarks.add`. */
    readonly path: string,
    readonly input: Json,
  ) {}
}

/** One model turn in a test script: a reply, a tool call, or a faux step. */
export type ScriptStep = string | ScriptedToolCall | FauxResponseStep;

/** Script one model turn that calls an operation with this input. */
export function callTool(path: string, input: Json = {}): ScriptedToolCall {
  return new ScriptedToolCall(path, input);
}

const systemMessage = z.object({
  role: z.literal("system"),
  content: z.string(),
});

/** Script one model turn that replies with the system prompt it received. */
export function echoSystemPrompt(): FauxResponseStep {
  return (context) => {
    const system = systemMessage.safeParse(context.messages[0]);
    return fauxAssistantMessage(
      system.success ? system.data.content : "(no system prompt)",
    );
  };
}

function scriptedCode(call: ScriptedToolCall): string {
  return `return await ${call.path}(${JSON.stringify(call.input)});`;
}

/**
 * A deterministic model plus a sandbox that runs only the scripted calls,
 * through the operations the host admitted. It evaluates no JavaScript.
 */
type ScriptedRun = Readonly<{ model: ModelSource; sandbox: Sandbox }>;

const isReplyText = Schema.is(Schema.String);
const thrownMessage = z.object({ message: z.string() });

function scriptedRun(steps: readonly ScriptStep[]): ScriptedRun {
  const calls = new Map<string, ScriptedToolCall>();
  const replies: FauxResponseStep[] = steps.map((step) => {
    if (isReplyText(step)) return fauxAssistantMessage(step);
    if (step instanceof ScriptedToolCall) {
      const code = scriptedCode(step);
      calls.set(code, step);
      return fauxAssistantMessage(fauxToolCall("execute", { code }), {
        stopReason: "toolUse",
      });
    }
    return step;
  });
  return {
    model: fauxModelSource(replies),
    sandbox: {
      execute: async (request, signal) => {
        signal.throwIfAborted();
        const call = calls.get(request.code);
        if (call === undefined)
          throw new Error("The scripted sandbox runs only scripted calls");
        const dot = call.path.indexOf(".");
        const operation =
          request.bindings[call.path.slice(0, dot)]?.[call.path.slice(dot + 1)];
        if (dot < 1 || operation === undefined)
          // Model code calling an operation this run lacks fails in the guest.
          throw new GuestThrew({
            name: "ReferenceError",
            message: `${call.path} is not available to this run`,
          });
        try {
          return await operation(call.input);
        } catch (cause) {
          // An uncaught rejection in model code is a guest exception.
          throw new GuestThrew({
            name: "Error",
            message:
              thrownMessage.safeParse(cause).data?.message ?? String(cause),
          });
        }
      },
    },
  };
}

/** Optional canonical Agent inputs and a borrowed owner; defaults are in-memory. */
export type MemoryHostOptions = Partial<
  Omit<ShiitakeOptions, "store" | "runtime" | "extensions">
> &
  Readonly<{
    /** Borrow this owner without closing it; otherwise own a Node memory database. */
    owner?: SqliteOwner;
    /**
     * An explicit roster and grants, or a plain list of extensions. A list is
     * granted exactly what each extension requests: test hosts only;
     * `Shiitake.make` always takes explicit grants.
     */
    extensions?: ExtensionRosterV0 | readonly RosteredExtensionV0[];
    /**
     * Script the model turns. Tool calls run through a sandbox that only runs
     * these calls. Use instead of `model` and `tools.sandbox`.
     */
    script?: readonly ScriptStep[];
  }>;

/** Grant each listed extension exactly the capabilities it requests. */
function requestedRoster(
  extensions: ExtensionRosterV0 | readonly RosteredExtensionV0[],
): ExtensionRosterV0 {
  if ("roster" in extensions) return extensions;
  return {
    roster: extensions,
    grants: extensions.map((extension) => ({
      id: extension.manifest.id,
      capabilities: extension.manifest.requests,
    })),
  };
}

/** Explicitly driven in-process host for trusted tests and runnable examples. */
export type MemoryHost = Readonly<{
  /** The canonical public Shiitake Agent. */
  agent: ShiitakeOwnerAgent;
  /** Invoke one canonical reconciliation tick; no timer runs in the background. */
  reconcile: () => Promise<void>;
  /** Drain pending Agent work with a 1–1,000 tick budget (default 1,000).
   * The optional test hook runs after pending work ends, before the snapshot
   * context read, so load tests can end a timed turn at the terminal.
   */
  settle: (
    sessionId: string,
    maxTicks?: number,
    beforeRead?: () => Promise<void>,
  ) => Promise<SessionSnapshot>;
  /** Close the Agent and only the database owned by this helper. */
  close: () => Promise<void>;
}>;

/**
 * Compose the real Shiitake runtime over an optional borrowed SQLite owner.
 * Call reconcile/settle explicitly after acceptance. Defaults use a faux model
 * and rejecting sandbox; custom callbacks are NOT isolation and retain host
 * privileges. No submitted JavaScript is evaluated by this helper.
 */
export async function memoryHost(
  options: MemoryHostOptions = {},
): Promise<MemoryHost> {
  const { owner, script, extensions, ...agentOptions } = options;
  if (
    script !== undefined &&
    (options.model !== undefined || options.tools !== undefined)
  )
    throw new Error("Use script, or model and tools, not both");
  const scripted = script === undefined ? undefined : scriptedRun(script);
  const storage =
    owner === undefined ? openMemoryOwner() : { owner, close: () => undefined };
  let released = false;
  let bound: Parameters<RuntimeHost["bind"]>[0] | undefined;
  let closed = false;
  const runtime: RuntimeHost = {
    bind: (input) => {
      bound = input;
      return Promise.resolve({
        commit: (mutation) => mutation(),
        requestWake: () => Promise.resolve(),
        close: () => {
          closed = true;
          return Promise.resolve();
        },
      });
    },
  };
  const requireBound = () => {
    if (closed || bound === undefined)
      throw new Error("Memory host is closed or unbound");
    return bound;
  };
  try {
    const agent = await Shiitake.make({
      ...agentOptions,
      store: storage.owner,
      runtime,
      model:
        scripted?.model ??
        options.model ??
        fauxModelSource([fauxAssistantMessage("complete")]),
      instructions: options.instructions ?? {
        load: () =>
          Promise.resolve({
            revision: "memory-host-v1",
            text: "Complete this test run.",
          }),
      },
      extensions:
        extensions === undefined
          ? { roster: [], grants: [] }
          : requestedRoster(extensions),
      tools:
        scripted === undefined
          ? (options.tools ?? {
              sandbox: rejectingSandbox("Memory host has no direct tools"),
            })
          : { sandbox: scripted.sandbox },
    });
    return {
      agent,
      reconcile: async () => {
        const host = requireBound();
        await Promise.all([host.reconcile(), host.reconcileHost?.()]);
      },
      settle: async (sessionId, maxTicks, beforeRead) => {
        const budget = settlementBudgetSchema.parse(maxTicks);
        for (let tick = 0; tick < budget; tick += 1) {
          const host = requireBound();
          if (!(await host.pendingWork()).pending) {
            await beforeRead?.();
            return agent.session(sessionId).read();
          }
          await Promise.all([host.reconcile(), host.reconcileHost?.()]);
        }
        throw new Error(
          `Memory host did not settle within ${String(budget)} reconciliation ticks`,
        );
      },
      close: async () => {
        if (released) return;
        released = true;
        try {
          await agent.close();
        } finally {
          storage.close();
        }
      },
    };
  } catch (cause) {
    storage.close();
    throw cause;
  }
}

function openMemoryOwner() {
  const database = new DatabaseSync(":memory:");
  database.exec("PRAGMA foreign_keys = ON");
  return {
    owner: fromNodeSqlite(database),
    close: () => {
      database.close();
    },
  };
}

/**
 * Deliver due native alarms in Node fixtures over the host's actual storage.
 * `waitUntil` observes delivery for test settlement; it never owns product turns.
 * Future alarms use unreferenced Node timers; restart laws use native hosts.
 * Returns a disposer to stop delivery before the fixture closes its owner.
 */
export function deliverCloudflareAlarms(
  state: CloudflareShiitakeState,
  alarm: () => Promise<void>,
): () => void {
  const setAlarm = state.storage.setAlarm.bind(state.storage);
  let closed = false;
  let driving = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const schedule = (at: number | null) => {
    if (timer !== undefined) clearTimeout(timer);
    timer = undefined;
    if (closed || at === null) return;
    const delay = at - Date.now();
    if (delay <= 0) drive();
    else if (delay === 1) {
      // Watchdog commits immediate work for the next millisecond. Register
      // delivery before callers settle, then recheck storage when it is due.
      state.waitUntil(
        new Promise<void>((resolve) => setTimeout(resolve, delay)).then(() => {
          drive(at);
        }),
      );
    } else {
      timer = setTimeout(drive, Math.min(delay, 2 ** 31 - 1));
      timer.unref();
    }
  };
  const drive = (deliveredAt = Date.now()) => {
    if (driving || closed) return;
    driving = true;
    const task = Promise.resolve().then(async () => {
      try {
        while (!closed) {
          const due = await state.storage.getAlarm();
          // A timer can elapse while the fixture's wall clock is frozen.
          if (due === null || due > Math.max(deliveredAt, Date.now())) return;
          await state.storage.deleteAlarm();
          await alarm();
        }
      } finally {
        driving = false;
        if (!closed) schedule(await state.storage.getAlarm());
      }
    });
    state.waitUntil(task);
  };
  state.storage.setAlarm = async (at, options) => {
    await setAlarm(at, options);
    schedule(at instanceof Date ? at.getTime() : at);
  };
  drive();
  return () => {
    closed = true;
    if (timer !== undefined) clearTimeout(timer);
    state.storage.setAlarm = setAlarm;
  };
}
