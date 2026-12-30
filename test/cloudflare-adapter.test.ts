import { alarmDrivenShiitake } from "./fixtures/cloudflare-alarm.fixture.js";
import { fauxModel } from "@fungi.computer/mule/testing";
import type { WatchdogTickResult } from "@fungi.computer/watchdog";
import { flow } from "effect/Function";
import { cloudflareStorageFixture } from "./fixtures/cloudflare-storage.fixture.js";
import { writeLargeSession } from "./fixtures/large-session.fixture.js";
import { damageOutsideWoodstock } from "./fixtures/lineage-damage.fixture.js";
import { prepareWoodstockSchema } from "../src/internal/woodstock/index.js";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { expect, it, vi } from "vitest";
import { z } from "zod";
import { TurnLeaseLost, turnLeases } from "../src/internal/woodstock/index.js";

import {
  makeCloudflareShiitake,
  ShiitakeOwner,
  type CloudflareShiitakeState,
  type CloudflareShiitakeOptions,
} from "../src/cloudflare.js";
import {
  parseAccepted,
  parseSessionSnapshot,
  type ModelPreference,
} from "@fungi.computer/session-wire";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  defineExtension,
  type RosteredExtensionV0,
} from "../src/extensions.js";
import { ExtensionId } from "@fungi.computer/session-wire/extension-contract";
import {
  createNativeSqliteOwnerFixture,
  noExtensions,
} from "./fixtures/native-sqlite-owner.fixture.js";
import { ReplyFanOutError } from "../src/internal/run-failure-reason.js";

/** The one structured shape `ShiitakeDO.alarm()` logs through Effect's logger. */
type AlarmFailureLog = Readonly<{
  event: string;
  cause: string | undefined;
  attempt: number | undefined;
  retryInMs: number | undefined;
  object: string | undefined;
}>;

const AlarmLogArguments = Schema.Tuple([
  Schema.String,
  Schema.String,
  Schema.Struct({
    cause: Schema.optional(Schema.String),
    attempt: Schema.optional(Schema.Number),
    retryInMs: Schema.optional(Schema.Number),
    object: Schema.optional(Schema.String),
  }),
]);
const decodeAlarmLogArguments = Schema.decodeUnknownSync(AlarmLogArguments);

/** Decode Effect's native console prefix, message and annotation arguments. */
const parseAlarmFailureLog = flow(
  decodeAlarmLogArguments,
  ([, event, annotations]): AlarmFailureLog => {
    return {
      event,
      cause: annotations.cause,
      attempt: annotations.attempt,
      retryInMs: annotations.retryInMs,
      object: annotations.object,
    };
  },
);

const automaticShiitake = alarmDrivenShiitake(makeCloudflareShiitake);

function fixedModelSource(
  faux: ReturnType<typeof fauxModel>,
  observe?: (input: {
    sessionId: string;
    preference: ModelPreference | null;
    signal: AbortSignal;
  }) => void,
  release: () => Promise<void> = () => Promise.resolve(),
) {
  return {
    acquire: (input: {
      sessionId: string;
      preference: ModelPreference | null;
      signal: AbortSignal;
    }) => {
      input.signal.throwIfAborted();
      observe?.(input);
      return Promise.resolve({
        model: faux.model,
        retryable: () => false,
        stream: faux.stream,
        release,
      });
    },
  };
}

function promiseGate() {
  let resolve: () => void = () => undefined;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

it("keeps a live turn and its queued prompt across alarm cycles", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const storage = cloudflareStorageFixture(fixture.owner);
  const held = promiseGate();
  const release = promiseGate();
  let signal: AbortSignal | undefined;
  let loads = 0;
  const faux = fauxModel([]);
  faux.setResponses([
    fauxAssistantMessage("first"),
    fauxAssistantMessage("next"),
  ]);
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  const agent = await makeCloudflareShiitake(
    { storage, waitUntil: () => undefined },
    {
      extensions: noExtensions,
      model: fixedModelSource(faux),
      instructions: {
        load: async (input) => {
          loads += 1;
          if (loads === 1) {
            signal = input.signal;
            held.resolve();
            await release.promise;
          }
          return { revision: "live", text: "Reply." };
        },
      },
    },
  );
  try {
    const session = agent.session("live-turn");
    const first = await session.send("hold", {
      requestId: "live-first",
      delivery: "followUp",
    });
    const alarm = agent.alarm();
    await held.promise;
    const queued = await session.send("next", {
      requestId: "live-next",
      delivery: "followUp",
    });
    await vi.advanceTimersByTimeAsync(2 * 5 * 60_000 + 1);
    await agent.alarm();
    expect(signal?.aborted).toBe(false);
    expect(loads).toBe(1);
    expect(await storage.getAlarm()).toBeGreaterThan(Date.now());
    release.resolve();
    await alarm;
    for (let attempt = 0; attempt < 3; attempt += 1) await agent.alarm();
    expect(
      await agent.readSettlement("live-turn", first.commandId),
    ).toMatchObject({ terminal: { outcome: "completed" } });
    expect(
      await agent.readSettlement("live-turn", queued.commandId),
    ).toMatchObject({ terminal: { outcome: "completed" } });
    expect(loads).toBe(2);
  } finally {
    release.resolve();
    const closing = agent.close();
    await vi.runOnlyPendingTimersAsync();
    await closing;
    fixture.close();
    vi.useRealTimers();
  }
});

it("reclaims an orphaned turn on its alarm and runs the next prompt", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const storage = cloudflareStorageFixture(fixture.owner);
  const tasks: Promise<unknown>[] = [];
  let entered: () => void = () => undefined;
  const started = new Promise<void>((resolve) => {
    entered = resolve;
  });
  let loads = 0;
  const faux = fauxModel([]);
  faux.setResponses([
    fauxAssistantMessage("recovered preparation"),
    fauxAssistantMessage("next prompt answered"),
  ]);
  const logs = vi.spyOn(console, "log").mockImplementation(() => undefined);
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  const agent = await makeCloudflareShiitake(
    { storage, waitUntil: (task) => tasks.push(task) },
    {
      extensions: noExtensions,
      model: fixedModelSource(faux),
      instructions: {
        load: () => {
          loads += 1;
          if (loads === 1) {
            entered();
            return new Promise(() => undefined);
          }
          return Promise.resolve({ revision: "recovered", text: "Reply." });
        },
      },
    },
  );
  try {
    const session = agent.session("orphaned-turn");
    await session.send("hang", { requestId: "hung", delivery: "followUp" });
    const firstAlarm = agent.alarm();
    await started;
    const deadline = turnLeases(fixture.owner).read("agent")?.deadline;
    expect(deadline).toBeDefined();
    const next = await session.send("reply", {
      requestId: "next",
      delivery: "followUp",
    });
    // Simulate the runtime dropping the former event's timers/heartbeat.
    vi.clearAllTimers();
    vi.setSystemTime((deadline ?? 0) + 1);
    for (let attempt = 0; attempt < 3; attempt += 1) {
      await agent.alarm();
      // Deliver the persisted retry alarm, bounded to the owner's five-second
      // retry cadence rather than assuming every pending pass is due in 1 s.
      const retryAt = await storage.getAlarm();
      await vi.advanceTimersByTimeAsync(
        Math.min(5_000, Math.max(1_000, (retryAt ?? Date.now()) - Date.now())),
      );
    }
    expect(
      await agent.readSettlement("orphaned-turn", next.commandId),
    ).toMatchObject({
      terminal: { outcome: "completed" },
    });
    await firstAlarm;
    expect(loads).toBe(3);
    expect(logs).toHaveBeenCalledWith(
      expect.any(String),
      "shiitake_turn_slot_reclaimed",
      expect.objectContaining({ code: "turn_slot_reclaimed", slot: "agent" }),
      expect.objectContaining({ slot: "agent" }),
    );
  } finally {
    await agent.abortActive();
    const closing = agent.close();
    await vi.runOnlyPendingTimersAsync();
    await closing;
    await Promise.allSettled(tasks);
    vi.useRealTimers();
    fixture.close();
    logs.mockRestore();
  }
});

it("never records a reclaimed run as cancelled while its answer goes on", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const storage = cloudflareStorageFixture(fixture.owner);
  const asked = promiseGate();
  const askedAgain = promiseGate();
  const answer = promiseGate();
  const faux = fauxModel([]);
  faux.setResponses([
    async () => {
      asked.resolve();
      await new Promise(() => undefined);
      return fauxAssistantMessage("never sent");
    },
    async () => {
      askedAgain.resolve();
      await answer.promise;
      return fauxAssistantMessage("recovered");
    },
  ]);
  const logs = vi.spyOn(console, "log").mockImplementation(() => undefined);
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  const agent = await makeCloudflareShiitake(
    { storage, waitUntil: () => undefined },
    {
      extensions: noExtensions,
      model: fixedModelSource(faux),
      instructions: {
        load: () => Promise.resolve({ revision: "held", text: "Reply." }),
      },
    },
  );
  try {
    const session = agent.session("reclaimed-answer");
    const sent = await session.send("long answer", {
      requestId: "long",
      delivery: "followUp",
    });
    void agent.alarm();
    await asked.promise;
    const deadline = turnLeases(fixture.owner).read("agent")?.deadline ?? 0;
    // The runtime ended the event: its timers and heartbeat are gone.
    vi.clearAllTimers();
    vi.setSystemTime(deadline + 1);
    for (let step = 0; step < 10; step += 1) {
      void agent.alarm();
      await vi.advanceTimersByTimeAsync(1_000);
    }
    await askedAgain.promise;
    expect((await session.read()).terminals).toEqual([]);
    answer.resolve();
    await vi.advanceTimersByTimeAsync(1_000);
    const { terminals } = await session.read();
    expect(terminals).toMatchObject([
      { commandId: sent.commandId, outcome: "completed" },
    ]);
  } finally {
    answer.resolve();
    await agent.abortActive();
    const closing = agent.close();
    await vi.runOnlyPendingTimersAsync();
    await closing;
    vi.useRealTimers();
    fixture.close();
    logs.mockRestore();
  }
});

it("starts later host modules while one is pending and fences an expired pass", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const storage = cloudflareStorageFixture(fixture.owner);
  const first = promiseGate();
  const second = promiseGate();
  const entered = promiseGate();
  const replaced = promiseGate();
  let runs = 0;
  let laterModules = 0;
  let lateCommit: TurnLeaseLost | "accepted" | undefined;
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  const logs = vi.spyOn(console, "log").mockImplementation(() => undefined);
  const agent = await makeCloudflareShiitake(
    {
      storage,
      waitUntil: () => {
        throw new Error("Turns must belong to alarms");
      },
    },
    {
      extensions: grantAll([wakeExtension]),
      model: fixedModelSource(fauxModel([])),
      instructions: {
        load: () => Promise.resolve({ revision: "idle", text: "Wait." }),
      },
      hostWork: [
        {
          pending: () => ({ due: false, nextWakeAt: null }),
          run: () => {
            runs += 1;
            if (runs === 1) {
              entered.resolve();
              return first.promise.then(async () => {
                try {
                  await agent.extensions.call("test-wake", "arm", { dueAt: 0 });
                  lateCommit = "accepted";
                } catch (error) {
                  if (error instanceof TurnLeaseLost) lateCommit = error;
                  throw error;
                }
              });
            }
            replaced.resolve();
            return second.promise;
          },
        },
        {
          pending: () => ({ due: false, nextWakeAt: null }),
          run: () => {
            laterModules += 1;
            return Promise.resolve();
          },
        },
      ],
    },
  );
  try {
    // Model the abandoned event: its promise need not ever settle.
    void agent.alarm();
    await entered.promise;
    await vi.advanceTimersByTimeAsync(1);
    expect(laterModules).toBe(1);
    const deadline = await storage.getAlarm();
    expect(deadline).not.toBeNull();
    await agent.wake();
    await agent.alarm();
    expect(runs).toBe(1);
    await vi.advanceTimersByTimeAsync(1);
    vi.clearAllTimers();
    vi.setSystemTime((deadline ?? 0) + 1);
    const replacement = agent.alarm();
    await replaced.promise;
    const nextDeadline = await storage.getAlarm();
    first.resolve();
    await vi.advanceTimersByTimeAsync(1);
    await agent.wake();
    await agent.alarm();
    await vi.advanceTimersByTimeAsync(1);
    expect(lateCommit).toBeInstanceOf(TurnLeaseLost);
    expect(runs).toBe(2);
    expect(laterModules).toBe(2);
    expect(
      storage.sql.exec("SELECT * FROM shiitake_extension_timers").toArray(),
    ).toEqual([]);
    expect(await storage.getAlarm()).not.toBeNull();
    expect(nextDeadline).toBeGreaterThan(deadline ?? 0);
    second.resolve();
    await replacement;
    expect(laterModules).toBe(2);
    expect(await storage.getAlarm()).toBeNull();
    await expect(
      agent.extensions.call("test-wake", "arm", { dueAt: Date.now() + 60_000 }),
    ).resolves.toEqual({});
  } finally {
    first.resolve();
    second.resolve();
    const closing = agent.close();
    await vi.runOnlyPendingTimersAsync();
    await closing;
    vi.useRealTimers();
    logs.mockRestore();
    fixture.close();
  }
});

it("retries delivery inside the alarm while the Agent executor is still running", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const storage = cloudflareStorageFixture(fixture.owner);
  const held = promiseGate();
  const release = promiseGate();
  let deliveries = 0;
  const faux = fauxModel([]);
  faux.setResponses([
    async () => {
      held.resolve();
      await release.promise;
      return fauxAssistantMessage("done");
    },
  ]);
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  const logs = vi.spyOn(console, "log").mockImplementation(() => undefined);
  const agent = await makeCloudflareShiitake(
    { storage, waitUntil: () => undefined },
    {
      extensions: noExtensions,
      instructions: {
        load: () => Promise.resolve({ revision: "retry", text: "Wait." }),
      },
      model: fixedModelSource(faux),
      hostWork: [
        {
          pending: () => ({ due: false, nextWakeAt: null }),
          run: () => {
            deliveries += 1;
            return deliveries === 1
              ? Promise.reject(new Error("Delivery unavailable"))
              : Promise.resolve();
          },
        },
      ],
    },
  );
  try {
    await agent.session("held-agent").send("hold", { delivery: "followUp" });
    const alarm = agent.alarm();
    await held.promise;
    await vi.advanceTimersByTimeAsync(5_001);
    const observed = { deliveries, active: await agent.activeSessions() };
    release.resolve();
    await alarm;
    expect(observed.deliveries).toBe(2);
    expect(observed.active).toEqual(["held-agent"]);
  } finally {
    release.resolve();
    const closing = agent.close();
    await vi.runOnlyPendingTimersAsync();
    await closing;
    fixture.close();
    vi.useRealTimers();
    logs.mockRestore();
  }
});

it("runs one fixed Pi model through a Cloudflare-hosted Session", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const state: CloudflareShiitakeState = {
    storage: cloudflareStorageFixture(fixture.owner),
    waitUntil: (task) => {
      tasks.push(task);
    },
  };
  const faux = fauxModel([]);
  const acquisitions: {
    sessionId: string;
    preference: ModelPreference | null;
    aborted: boolean;
  }[] = [];
  let releases = 0;
  let instructionReleases = 0;
  const instructionSessions: string[] = [];
  faux.setResponses([fauxAssistantMessage("cloudflare adapter completed")]);
  const opening = automaticShiitake(state, {
    extensions: noExtensions,
    model: fixedModelSource(
      faux,
      ({ sessionId, preference, signal }) => {
        acquisitions.push({ sessionId, preference, aborted: signal.aborted });
      },
      () => {
        releases += 1;
        return Promise.resolve();
      },
    ),
    instructions: {
      load: ({ sessionId }) => {
        instructionSessions.push(sessionId);
        return Promise.resolve({
          revision: "fixed-model-test-v1",
          text: "Answer through the fixed model.",
          release: () => {
            instructionReleases += 1;
          },
        });
      },
    },
    tools: [],
  });

  try {
    const agent = await opening;
    try {
      const session = agent.session("cloudflare-adapter-session");
      await session.command({
        requestId: "cloudflare-adapter-command",
        delivery: "followUp",

        type: "prompt",
        text: "Run through the adapter.",
      });
      for (const task of tasks) await task;

      await vi.waitFor(async () => {
        const assistant = (await session.read()).messages.find(
          ({ value }) => value.role === "assistant",
        );
        expect(assistant?.value).toMatchObject({
          role: "assistant",
          content: [{ type: "text", text: "cloudflare adapter completed" }],
        });
      });
      expect(acquisitions).toEqual([
        {
          sessionId: "cloudflare-adapter-session",
          preference: null,
          aborted: false,
        },
      ]);
      expect(instructionSessions).toEqual(["cloudflare-adapter-session"]);
    } finally {
      await agent.close();
    }
  } finally {
    fixture.close();
  }
  expect(releases).toBe(1);
  expect(instructionReleases).toBe(1);
});

it("reads an owner-local non-idle Session head synchronously in the caller's transaction", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const state: CloudflareShiitakeState = {
    storage: cloudflareStorageFixture(fixture.owner),
    waitUntil: (task) => {
      tasks.push(task);
    },
  };
  const agent = await automaticShiitake(state, {
    extensions: noExtensions,
    model: fixedModelSource(fauxModel([])),
    instructions: {
      load: () => Promise.resolve({ revision: "busy-v1", text: "Test." }),
    },
    tools: [],
  });
  try {
    expect(
      fixture.owner.transactionSync(() => agent.busySync()),
    ).toBeUndefined();
    const sessionId = await agent.createSession("busy-test");
    const admitted = await agent.session(sessionId).command({
      type: "prompt",
      requestId: "busy-prompt",
      text: "Check the queue",
      delivery: "followUp",
    });
    expect(fixture.owner.transactionSync(() => agent.busySync())).toEqual({
      kind: "session",
      sessionId,
      commandId: admitted.commandId,
    });
  } finally {
    await agent.close();
    const settled = await Promise.allSettled(tasks);
    expect(settled.every((task) => task.status === "fulfilled")).toBe(true);
    fixture.close();
  }
});

it("joins an extension timer onto the shared Durable Object alarm", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const storage = cloudflareStorageFixture(fixture.owner);
  let alarmAt: number | null = null;
  storage.getAlarm = () => Promise.resolve(alarmAt);
  storage.setAlarm = (at) => {
    alarmAt = at instanceof Date ? at.getTime() : at;
    return Promise.resolve();
  };
  storage.deleteAlarm = () => {
    alarmAt = null;
    return Promise.resolve();
  };
  const state: CloudflareShiitakeState = {
    storage,
    waitUntil: (task) => tasks.push(task),
  };
  const faux = fauxModel([]);
  const agent = await automaticShiitake(state, {
    extensions: grantAll([wakeExtension]),
    model: fixedModelSource(faux),
    instructions: {
      load: () => Promise.resolve({ revision: "timer-wake-v1", text: "Wait." }),
    },
    tools: [],
  });
  try {
    await Promise.all(tasks);
    const dueAt = Date.now() + 3_600_000;
    await agent.extensions.call("test-wake", "arm", { dueAt });
    await Promise.all(tasks);
    await vi.waitFor(() => {
      expect(alarmAt).toBe(dueAt);
    });

    // Simulate delivery of the current shared alarm, then verify that
    // reconciliation replaces recovery with the owner’s next due candidate.
    alarmAt = null;
    await agent.alarm();
    await Promise.all(tasks);
    await vi.waitFor(() => {
      expect(alarmAt).toBe(dueAt);
    });
  } finally {
    await agent.close();
    fixture.close();
  }
});

it("shares asynchronous options across cold requests and retries a rejected load", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const state: CloudflareShiitakeState = {
    storage: cloudflareStorageFixture(fixture.owner),
    waitUntil: (task) => {
      tasks.push(task);
    },
  };
  let attempts = 0;
  let release: (() => void) | undefined;
  const loaded = new Promise<void>((resolve) => {
    release = resolve;
  });
  class Agent extends ShiitakeOwner<Readonly<Record<string, never>>> {
    protected override async shiitakeOptions(): Promise<CloudflareShiitakeOptions> {
      attempts += 1;
      if (attempts === 1) throw new Error("Options load failed");
      await loaded;
      return {
        extensions: noExtensions,
        model: fixedModelSource(fauxModel([])),
        instructions: {
          load: () => Promise.resolve({ revision: "async-options", text: "" }),
        },
        tools: [],
      };
    }
  }
  const owner = new Agent(state, {});
  try {
    await expect(owner.shiitake()).rejects.toThrow("Options load failed");
    const first = owner.shiitake();
    const second = owner.shiitake();
    await Promise.resolve();
    expect(attempts).toBe(2);
    release?.();
    const [a, b] = await Promise.all([first, second]);
    expect(a).toBe(b);
    expect(attempts).toBe(2);
    await owner.closeShiitake();
  } finally {
    release?.();
    await Promise.all(tasks);
    fixture.close();
  }
});

it("retries failed initialization and serves command acceptance through the raw Durable Object route", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const state: CloudflareShiitakeState = {
    storage: cloudflareStorageFixture(fixture.owner),
    waitUntil: (task) => {
      tasks.push(task);
    },
  };
  const faux = fauxModel([]);
  faux.setResponses([fauxAssistantMessage("raw DO route completed")]);
  const options: CloudflareShiitakeOptions = {
    extensions: noExtensions,
    model: fixedModelSource(faux),
    instructions: {
      load: () =>
        Promise.resolve({
          revision: "raw-route-test-v1",
          text: "Answer through the raw Durable Object route.",
        }),
    },
    tools: [],
  };

  class TestShiitakeDO extends ShiitakeOwner<Readonly<Record<string, never>>> {
    protected override shiitakeOptions(): CloudflareShiitakeOptions {
      return options;
    }
  }

  const durableObject = new TestShiitakeDO(state, {});
  const setAlarm = state.storage.setAlarm.bind(state.storage);
  let rejectInitialization = true;
  state.storage.setAlarm = (...args) => {
    if (rejectInitialization) {
      rejectInitialization = false;
      return Promise.reject(new Error("Initial native alarm unavailable"));
    }
    return setAlarm(...args);
  };
  try {
    const failedOpening = await durableObject.fetch(
      new Request("http://shiitake.test/sessions/do-session"),
    );
    expect(failedOpening.status).toBe(503);
    const response = await durableObject.fetch(
      new Request("http://shiitake.test/sessions/do-session/command", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          command: {
            requestId: "do-command",
            delivery: "followUp",

            type: "prompt",
            text: "Run through the DO route.",
          },
        }),
      }),
    );
    const receipt = parseAccepted(await response.text());
    await durableObject.alarm();
    for (const task of tasks) await task;

    expect(response.status).toBe(200);
    expect(receipt.status).toBe("accepted");
    expect(receipt.commandId.length).toBeGreaterThan(0);
    expect(receipt.commandId).not.toBe("do-command");
    const snapshotResponse = await durableObject.fetch(
      new Request("http://shiitake.test/sessions/do-session"),
    );
    const snapshot = parseSessionSnapshot(await snapshotResponse.text());
    expect(snapshot.sessionId).toBe("do-session");
    const assistant = snapshot.messages.find(
      ({ value }) => value.role === "assistant",
    );
    expect(assistant?.value).toMatchObject({
      role: "assistant",
      content: [{ type: "text", text: "raw DO route completed" }],
    });
  } finally {
    fixture.close();
  }
});

it("alarm failure re-arms with backoff", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const state: CloudflareShiitakeState = {
    storage: cloudflareStorageFixture(fixture.owner),
    waitUntil: (task) => {
      tasks.push(task);
    },
    id: { toString: () => "0af3", name: "agent-backoff" },
  };
  const faux = fauxModel([]);
  faux.setResponses([fauxAssistantMessage("alarm recovery completed")]);
  const options: CloudflareShiitakeOptions = {
    extensions: noExtensions,
    model: fixedModelSource(faux),
    instructions: {
      load: () =>
        Promise.resolve({
          revision: "alarm-backoff-test-v1",
          text: "Answer after the native alarm recovers.",
        }),
    },
    tools: [],
  };

  // Each construction attempt (one per failed `alarm()` call) arms exactly
  // one reject for owner construction's own first native setAlarm, leaving
  // ShiitakeDO's own explicit backoff re-arm call untouched.
  let constructionFailuresRemaining = 2;
  let failNextSetAlarm = false;
  class TestShiitakeDO extends ShiitakeOwner<Readonly<Record<string, never>>> {
    protected override shiitakeOptions(): CloudflareShiitakeOptions {
      if (constructionFailuresRemaining > 0) {
        constructionFailuresRemaining -= 1;
        failNextSetAlarm = true;
      }
      return options;
    }
  }

  const durableObject = new TestShiitakeDO(state, {});
  const setAlarm = state.storage.setAlarm.bind(state.storage);
  state.storage.setAlarm = (at) => {
    if (failNextSetAlarm) {
      failNextSetAlarm = false;
      return Promise.reject(new Error("Simulated owner construction failure"));
    }
    return setAlarm(at);
  };
  const errors = vi.spyOn(console, "log").mockImplementation(() => undefined);
  try {
    // Three deliveries of the native alarm with no inbound request at all:
    // the first two hit a construction failure, the third succeeds. None of
    // these awaits may reject: a failed construction is caught, logged, and
    // explicitly re-armed by ShiitakeDO itself rather than rethrown for the
    // platform's own alarm retry to pick up.
    await durableObject.alarm();
    await durableObject.alarm();
    await durableObject.alarm();
    for (const task of tasks) await task;

    const failureLogs = errors.mock.calls
      .map((args) => parseAlarmFailureLog(args))
      .filter((entry) => entry.event === "shiitake_alarm_failed");
    expect(failureLogs).toHaveLength(2);
    // The line names which object failed, for whoever is told about it.
    expect(failureLogs[0]).toMatchObject({
      attempt: 1,
      object: "agent-backoff",
    });
    expect(failureLogs[1]).toMatchObject({ attempt: 2 });
    // The runtime wraps the storage rejection in its own ShiitakeError; the
    // cause field still carries that message through to the structured log.
    expect(String(failureLogs[0]?.cause)).toContain(
      "Shiitake durable wake is unavailable",
    );

    // Bounded exponential growth in the re-arm delay itself, never past the
    // 30s cap, instead of relying on platform alarm retries.
    const firstRetryInMs = Number(failureLogs[0]?.retryInMs);
    const secondRetryInMs = Number(failureLogs[1]?.retryInMs);
    expect(firstRetryInMs).toBeGreaterThanOrEqual(900);
    expect(firstRetryInMs).toBeLessThan(30_000);
    expect(secondRetryInMs).toBeGreaterThan(firstRetryInMs);
    expect(secondRetryInMs).toBeLessThanOrEqual(30_000);
    // No "rearm itself failed" escalation: the explicit re-arm call it took
    // to reach attempt 2 (and recovery) succeeded both times.
    expect(
      errors.mock.calls.some(
        (args) =>
          parseAlarmFailureLog(args).event === "shiitake_alarm_rearm_failed",
      ),
    ).toBe(false);

    // The third call recovered; no further failure was logged, and the
    // recovered owner is actually usable (proving no stuck construction).
    const response = await durableObject.fetch(
      new Request("http://shiitake.test/sessions/backoff-session/command", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          command: {
            requestId: "backoff-command",
            delivery: "followUp",
            type: "prompt",
            text: "Run after alarm recovery.",
          },
        }),
      }),
    );
    for (const task of tasks) await task;
    expect(response.status).toBe(200);
    const stillFailureLogs = errors.mock.calls
      .map((args) => parseAlarmFailureLog(args))
      .filter((entry) => entry.event === "shiitake_alarm_failed");
    expect(stillFailureLogs).toHaveLength(2);
  } finally {
    errors.mockRestore();
    fixture.close();
  }
});

it("a successful alarm settles quietly and does not re-arm with backoff", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const state: CloudflareShiitakeState = {
    storage: cloudflareStorageFixture(fixture.owner),
    waitUntil: (task) => {
      tasks.push(task);
    },
  };
  const faux = fauxModel([]);
  faux.setResponses([fauxAssistantMessage("quiet alarm completed")]);
  const options: CloudflareShiitakeOptions = {
    extensions: noExtensions,
    model: fixedModelSource(faux),
    instructions: {
      load: () =>
        Promise.resolve({
          revision: "quiet-alarm-test-v1",
          text: "Answer without any induced failure.",
        }),
    },
    tools: [],
  };

  class TestShiitakeDO extends ShiitakeOwner<Readonly<Record<string, never>>> {
    protected override shiitakeOptions(): CloudflareShiitakeOptions {
      return options;
    }
  }

  const durableObject = new TestShiitakeDO(state, {});
  const errors = vi.spyOn(console, "log").mockImplementation(() => undefined);
  try {
    await durableObject.alarm();
    for (const task of tasks) await task;

    const failureLogs = errors.mock.calls
      .map((args) => parseAlarmFailureLog(args))
      .filter((entry) => entry.event === "shiitake_alarm_failed");
    expect(failureLogs).toHaveLength(0);
  } finally {
    errors.mockRestore();
    fixture.close();
  }
});

it("keeps a host-owned due time on the shared alarm through reconciliation", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const storage = cloudflareStorageFixture(fixture.owner);
  let hostDue: number | null = Date.now() + 60_000;
  const agent = await automaticShiitake(
    { storage, waitUntil: (task) => tasks.push(task) },
    {
      extensions: grantAll([wakeExtension]),
      model: fixedModelSource(fauxModel([])),
      instructions: {
        load: () =>
          Promise.resolve({ revision: "host-wake-v1", text: "Wait." }),
      },
      tools: [],
      hostWork: [
        {
          pending: () => ({ due: false, nextWakeAt: hostDue }),
          run: () => Promise.resolve(),
        },
      ],
    },
  );
  try {
    for (const task of tasks) await task;
    // Idle Shiitake would delete the alarm; the host's due time survives.
    await agent.alarm();
    for (const task of tasks) await task;
    await vi.waitFor(async () => {
      expect(await storage.getAlarm()).toBe(hostDue);
    });
    // A later Shiitake timer never postpones the earlier host due time.
    await agent.extensions.call("test-wake", "arm", {
      dueAt: Date.now() + 3_600_000,
    });
    for (const task of tasks) await task;
    await vi.waitFor(async () => {
      expect(await storage.getAlarm()).toBe(hostDue);
    });
    // With no host work left, Shiitake's own timer is the wake.
    hostDue = null;
    await agent.alarm();
    for (const task of tasks) await task;
    await vi.waitFor(async () => {
      expect(await storage.getAlarm()).toBeGreaterThan(Date.now() + 3_000_000);
    });
  } finally {
    for (const task of tasks) await task;
    await agent.close();
    fixture.close();
  }
});

it("runs a host lane through Shiitake's one Watchdog", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const storage = cloudflareStorageFixture(fixture.owner);
  const executed: string[] = [];
  let enqueue: (() => void) | undefined;
  let tick: (() => Promise<WatchdogTickResult>) | undefined;
  const agent = await automaticShiitake(
    { storage, waitUntil: (task) => tasks.push(task) },
    {
      extensions: noExtensions,
      model: fixedModelSource(fauxModel([])),
      instructions: {
        load: () => Promise.resolve({ revision: "host-job-v1", text: "Wait." }),
      },
      tools: [],
      hostWork: [
        {
          pending: () => ({ due: false, nextWakeAt: null }),
          run: async () => {
            if (tick === undefined) throw new Error("Host lane did not open");
            await tick();
          },
        },
      ],
      hostJobs: {
        lane: "post",
        open: ({ transactional, tickConcurrent }) => {
          tick = tickConcurrent;
          enqueue = () => {
            storage.transactionSync(() => {
              transactional.enqueueAcceptedJob({
                jobId: "host-job-1",
                queue: "host-queue",
                lane: "post",
                priority: 0,
                payload: {},
                state: "queued",
              });
            });
          };
          return {
            execute: (job) => {
              executed.push(job.jobId);
              return Promise.resolve({ kind: "completed" });
            },
          };
        },
      },
    },
  );
  try {
    for (const task of tasks) await task;
    if (enqueue === undefined) throw new Error("Host lane did not open");
    enqueue();
    await agent.alarm();
    for (const task of tasks) await task;
    expect(executed).toEqual(["host-job-1"]);
    expect(await storage.getAlarm()).toBeNull();
  } finally {
    await agent.close();
    fixture.close();
  }
});

it("does not disarm a command committed after the current reconciliation inspected pending work", async () => {
  const gate = () => {
    let release: () => void = () => undefined;
    const promise = new Promise<void>((resolve) => {
      release = resolve;
    });
    return { promise, release };
  };
  const idleReached = gate();
  const allowIdle = gate();
  const commandCommitted = gate();
  const allowCommand = gate();
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const storage = cloudflareStorageFixture(fixture.owner);
  const delivered: string[] = [];
  const timer = createWakeExtension(() => {
    delivered.push("wake");
  });
  const agent = await makeCloudflareShiitake(
    { storage, waitUntil: (task) => tasks.push(task) },
    {
      extensions: grantAll([timer]),
      model: fixedModelSource(fauxModel([])),
      instructions: {
        load: () =>
          Promise.resolve({ revision: "stale-idle-v1", text: "Wait." }),
      },
      tools: [],
    },
  );
  let touched: Promise<unknown> | undefined;
  try {
    // Drive this race explicitly: native alarms cannot overlap each other.
    await agent.alarm();
    for (const task of tasks) await task;
    expect(await storage.getAlarm()).toBeNull();

    const transaction = storage.transaction.bind(storage);
    let holdIdle = true;
    let transactions = 0;
    let holdCommand = false;
    storage.transaction = async (operation) => {
      // Hold before the idle transaction begins: a real command transaction
      // remains free to commit while this older reconciliation is suspended.
      // Two durable claims precede completion. Suspend a completion after
      // its mutation stamp was captured, rather than suspending acquisition.
      transactions += 1;
      if (holdIdle && transactions === 3) {
        holdIdle = false;
        idleReached.release();
        await allowIdle.promise;
      }
      const result = await transaction(operation);
      // Hold after commit, before the command can request its live wake.
      // The command returns {}; claims return their stamp and completions void.
      // Select its actual result rather than whichever transaction starts next.
      if (holdCommand && z.strictObject({}).safeParse(result).success) {
        holdCommand = false;
        commandCommitted.release();
        await allowCommand.promise;
      }
      return result;
    };
    const beforeAlarm = tasks.length;
    const staleAlarm = agent.alarm();
    await idleReached.promise;
    const staleReconciliations = tasks.slice(beforeAlarm);
    holdCommand = true;
    touched = agent.extensions.call("test-wake", "arm", { dueAt: 0 });
    await commandCommitted.promise;
    allowIdle.release();
    await staleAlarm;
    await Promise.all(staleReconciliations);
    // Alarm-owned work may finish before the admission acknowledgement.
    // Work which has not run must retain its durable wake.
    const wake = await storage.getAlarm();
    expect(wake !== null || delivered.length > 0).toBe(true);
  } finally {
    allowIdle.release();
    allowCommand.release();
    await touched;
    for (const task of tasks) await task;
    await agent.close();
    fixture.close();
  }
});

/** A test-only extension whose one Agent command arms a durable timer. */
const wakeExtension = createWakeExtension();
function createWakeExtension(onWake: () => void = () => undefined) {
  return defineExtension({
    id: ExtensionId.make("test-wake"),
    version: "1.0.0",
  }).define({
    timers: true,
    hooks: { onTimer: () => Effect.sync(onWake) },
    commands: {
      specs: {
        arm: {
          scope: "agent",
          input: Schema.Struct({ dueAt: Schema.Number }),
          output: Schema.Struct({}),
        },
      },
      handlers: (ctx) => ({
        arm: ({ input }: { input: { dueAt: number } }) =>
          ctx.timers.set("wake", input.dueAt).pipe(Effect.as({})),
      }),
    },
  });
}

function grantAll(roster: readonly RosteredExtensionV0[]) {
  return {
    roster,
    grants: roster.map(({ manifest }) => ({
      id: manifest.id,
      capabilities: manifest.requests,
    })),
  };
}

it("seeds extension state before cold queued work, retaining work when startup fails", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const storage = cloudflareStorageFixture(fixture.owner);
  const state = {
    storage,
    waitUntil: (task: Promise<unknown>) => tasks.push(task),
  };
  const order: string[] = [];
  let queued = false;
  let tick: (() => Promise<WatchdogTickResult>) | undefined;
  const options: CloudflareShiitakeOptions = {
    extensions: grantAll([wakeExtension]),
    model: fixedModelSource(fauxModel([])),
    instructions: {
      load: () => Promise.resolve({ revision: "startup", text: "Wait." }),
    },
    tools: [],
    initialize: () => Promise.reject(new Error("seed unavailable")),
    hostWork: [
      {
        pending: () => ({ due: false, nextWakeAt: null }),
        run: async () => {
          if (tick === undefined) throw new Error("Host lane did not open");
          await tick();
        },
      },
    ],
    hostJobs: {
      lane: "post",
      open: ({ transactional, tickConcurrent }) => {
        tick = tickConcurrent;
        if (!queued) {
          storage.transactionSync(() => {
            transactional.enqueueAcceptedJob({
              jobId: "cold-start-job",
              queue: "cold-start-queue",
              lane: "post",
              priority: 0,
              payload: {},
              state: "queued",
            });
          });
          queued = true;
        }
        return {
          execute: () => {
            order.push("job");
            return Promise.resolve({ kind: "completed" });
          },
        };
      },
    },
  };
  try {
    await expect(automaticShiitake(state, options)).rejects.toThrow(
      "seed unavailable",
    );
    for (const task of tasks) await task;
    expect(order).toEqual([]);
    const agent = await automaticShiitake(state, {
      ...options,
      initialize: async (owner) => {
        await owner.extensions.call("test-wake", "arm", {
          dueAt: Date.now() + 60_000,
        });
        order.push("seed");
      },
    });
    try {
      for (const task of tasks) await task;
      expect(order).toEqual(["seed", "job"]);
    } finally {
      await agent.close();
    }
  } finally {
    fixture.close();
  }
});

type HostPending = ReturnType<
  NonNullable<CloudflareShiitakeOptions["hostWork"]>[number]["pending"]
>;

it("runs every host module and preserves the earliest wake through a failed pass", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const storage = cloudflareStorageFixture(fixture.owner);
  const now = Date.now();
  let inbox: HostPending = { due: false, nextWakeAt: now + 120_000 };
  let channel: HostPending = { due: false, nextWakeAt: now + 60_000 };
  let failInbox = false;
  let channelPasses = 0;
  const secretMarker = "synthetic-provider-credential-never-log";
  const inboxCause = new Error(`Synthetic inbox I/O failure ${secretMarker}`);
  const inboxFailure = new Error(`Synthetic inbox failure ${secretMarker}`, {
    cause: inboxCause,
  });
  const channelCause = new Error(
    `Synthetic channel I/O failure ${secretMarker}`,
  );
  const channelFailure = new Error(
    `Synthetic channel failure ${secretMarker}`,
    {
      cause: channelCause,
    },
  );
  let inboxRejects: Error = inboxFailure;
  const logs = vi.spyOn(console, "log").mockImplementation(() => undefined);
  const agent = await automaticShiitake(
    { storage, waitUntil: (task) => tasks.push(task) },
    {
      extensions: noExtensions,
      model: fixedModelSource(fauxModel([])),
      instructions: {
        load: () =>
          Promise.resolve({ revision: "host-list-v1", text: "Idle." }),
      },
      tools: [],
      hostWork: [
        {
          pending: () => inbox,
          run: () =>
            failInbox ? Promise.reject(inboxRejects) : Promise.resolve(),
        },
        {
          pending: () => channel,
          run: () => {
            channelPasses += 1;
            return failInbox
              ? Promise.reject(channelFailure)
              : Promise.resolve();
          },
        },
      ],
    },
  );
  try {
    for (const task of tasks) await task;
    await vi.waitFor(async () => {
      for (const task of tasks) await task;
      expect(await storage.getAlarm()).toBe(channel.nextWakeAt);
    });

    failInbox = true;
    const before = channelPasses;
    await agent.alarm();
    for (const task of tasks) await task;
    expect(channelPasses).toBe(before + 1);
    const decodeLine = Schema.decodeUnknownSync(
      Schema.Record(
        Schema.String,
        Schema.Union([Schema.String, Schema.Number]),
      ),
    );
    const lines = () =>
      logs.mock.calls
        .filter(([, event]) => event === "shiitake_reconciliation_failed")
        .map(([, , annotations]) => decodeLine(annotations));
    const failed = { boundary: "runtime" };
    expect(lines()).toEqual([
      {
        ...failed,
        errorName: "Error",
        operation: "host-work.run",
        moduleIndex: 0,
      },
      {
        ...failed,
        errorName: "Error",
        operation: "host-work.run",
        moduleIndex: 1,
      },
      {
        ...failed,
        errorName: "AggregateError",
        operation: "durable-wake.reconcile",
        retryInMs: 5_000,
      },
    ]);
    // A pass that keeps failing waits longer each time.
    for (const retryInMs of [10_000, 20_000]) {
      logs.mockClear();
      await agent.alarm();
      for (const task of tasks) await task;
      expect(lines().at(-1)).toEqual(expect.objectContaining({ retryInMs }));
    }
    expect(JSON.stringify(logs.mock.calls)).not.toContain(secretMarker);
    expect(await storage.getAlarm()).toBeLessThan(now + 60_000);
    // A failed reply fan-out names its step, never what it carried.
    logs.mockClear();
    inboxRejects = new ReplyFanOutError(
      "reply_disclosure_unavailable",
      new TypeError(secretMarker),
    );
    await agent.alarm();
    for (const task of tasks) await task;
    expect(lines()[0]).toMatchObject({
      reason: "reply_disclosure_unavailable",
      errorName: "TypeError",
    });
    inboxRejects = inboxFailure;
    // The backed-off pass never pushes out another owner's due wake.
    const dueSoon = Date.now() + 8_000;
    channel = { due: false, nextWakeAt: dueSoon };
    await agent.alarm();
    for (const task of tasks) await task;
    expect(await storage.getAlarm()).toBeLessThanOrEqual(dueSoon);
    channel = { due: false, nextWakeAt: null };
    inbox = { due: false, nextWakeAt: null };
    const before40 = Date.now();
    await agent.alarm();
    for (const task of tasks) await task;
    // With nothing else to wake for, the backoff holds.
    expect(await storage.getAlarm()).toBeGreaterThanOrEqual(before40 + 40_000);

    failInbox = false;
    channel = { due: false, nextWakeAt: null };
    await agent.alarm();
    for (const task of tasks) await task;
    expect(await storage.getAlarm()).toBe(inbox.nextWakeAt);

    inbox = { due: true, nextWakeAt: null };
    await agent.alarm();
    for (const task of tasks) await task;
    expect(await storage.getAlarm()).not.toBeNull();

    inbox = { due: false, nextWakeAt: null };
    await agent.alarm();
    for (const task of tasks) await task;
    expect(await storage.getAlarm()).toBeNull();
  } finally {
    for (const task of tasks) await task;
    await agent.close();
    fixture.close();
    logs.mockRestore();
  }
});

it("keeps host work on the shared alarm until it is done", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const storage = cloudflareStorageFixture(fixture.owner);
  let alarmAt: number | null = null;
  storage.getAlarm = () => Promise.resolve(alarmAt);
  storage.setAlarm = (at) => {
    alarmAt = at instanceof Date ? at.getTime() : at;
    return Promise.resolve();
  };
  storage.deleteAlarm = () => {
    alarmAt = null;
    return Promise.resolve();
  };
  const state: CloudflareShiitakeState = {
    storage,
    waitUntil: (task) => tasks.push(task),
  };
  const retryAt = Date.now() + 60_000;
  let host: HostPending = { due: true, nextWakeAt: null };
  let runs = 0;
  const agent = await automaticShiitake(state, {
    extensions: noExtensions,
    model: fixedModelSource(fauxModel([])),
    instructions: {
      load: () => Promise.resolve({ revision: "host-work-v1", text: "Idle." }),
    },
    tools: [],
    hostWork: [
      {
        pending: () => host,
        run: () => {
          runs += 1;
          return Promise.resolve();
        },
      },
    ],
  });
  try {
    await Promise.all(tasks);
    await vi.waitFor(() => {
      expect(runs).toBe(1);
    });
    await Promise.all(tasks);
    // Due host work keeps the recovery alarm armed.
    expect(alarmAt).not.toBeNull();

    host = { due: false, nextWakeAt: retryAt };
    await agent.alarm();
    await Promise.all(tasks);
    expect(runs).toBe(2);
    expect(alarmAt).toBe(retryAt);

    host = { due: false, nextWakeAt: null };
    await agent.alarm();
    await Promise.all(tasks);
    expect(alarmAt).toBeNull();
  } finally {
    await agent.close();
    fixture.close();
  }
});

it("shares one protected runtime with HTTP and retries only a failed ACP factory", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const state: CloudflareShiitakeState = {
    storage: cloudflareStorageFixture(fixture.owner),
    waitUntil: (task) => {
      tasks.push(task);
    },
  };
  const faux = fauxModel([]);
  let openings = 0;
  class TestShiitakeDO extends ShiitakeOwner<Readonly<Record<string, never>>> {
    protected override shiitakeOptions(): CloudflareShiitakeOptions {
      return {
        extensions: noExtensions,
        model: fixedModelSource(faux),
        instructions: {
          load: () =>
            Promise.resolve({ revision: "handle-proof", text: "Wait." }),
        },
        acp: (agent) => {
          openings += 1;
          if (openings === 1)
            return Promise.reject(new Error("ACP factory unavailable"));
          return Promise.resolve({
            handleRequest: async () => {
              const page = await agent.listSessions();
              return Response.json(page);
            },
          });
        },
      };
    }
    owned() {
      return this.shiitake();
    }
  }
  const host = new TestShiitakeDO(state, {});
  const agent = await host.owned();
  try {
    const id = await agent.createSession("direct-create");
    const response = await host.fetch(
      new Request(`https://host.test/sessions/${id}`),
    );
    expect(parseSessionSnapshot(await response.text()).sessionId).toBe(id);
    expect(openings).toBe(0);
    const request = () => new Request("https://host.test/acp");
    await expect(host.fetch(request())).rejects.toThrow(
      "ACP factory unavailable",
    );
    const responses = await Promise.all([
      host.fetch(request()),
      host.fetch(request()),
    ]);
    expect(responses.every(({ status }) => status === 200)).toBe(true);
    expect(await responses[0].json()).toMatchObject({
      sessions: [{ sessionId: id }],
    });
    expect(openings).toBe(2);
    expect(await host.owned()).toBe(agent);
  } finally {
    for (const task of tasks) await task;
    await agent.close();
    fixture.close();
  }
});

it("shutdown sees acquisition-stage runs", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const load = vi.fn(
    ({ signal }: { signal: AbortSignal }) =>
      new Promise<{ revision: string; text: string }>(() => {
        // This host source deliberately ignores cancellation; the runtime
        // still stops the run when acquisition is aborted.
        expect(signal.aborted).toBe(false);
      }),
  );
  const model = fixedModelSource(fauxModel([]));
  const acquire = vi.spyOn(model, "acquire");
  const agent = await automaticShiitake(
    {
      storage: cloudflareStorageFixture(fixture.owner),
      waitUntil: (task) => {
        tasks.push(task);
      },
    },
    {
      extensions: noExtensions,
      instructions: { load },
      model,
      tools: [],
    },
  );
  try {
    const sessionId = await agent.createSession("shutdown");
    await agent.session(sessionId).command({
      type: "prompt",
      requestId: "shutdown-acquisition",
      delivery: "followUp",
      text: "wait for instructions",
    });
    await vi.waitFor(() => {
      expect(load).toHaveBeenCalledOnce();
    });
    expect(await agent.activeSessions()).toEqual([sessionId]);
    await agent.abortActive();
    await vi.waitFor(async () => {
      expect(await agent.activeSessions()).toEqual([]);
    });
    expect(acquire).not.toHaveBeenCalled();
  } finally {
    await agent.close();
    await Promise.all(tasks);
    fixture.close();
  }
});

it("preserves a failed delivery pass's retry when Agent reconciliation finishes successfully", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const storage = cloudflareStorageFixture(fixture.owner);
  let failDelivery = true;
  const logs = vi.spyOn(console, "log").mockImplementation(() => undefined);
  const agent = await automaticShiitake(
    {
      storage,
      waitUntil: (task) => {
        tasks.push(task);
      },
    },
    {
      extensions: noExtensions,
      model: fixedModelSource(fauxModel([])),
      instructions: {
        load: () =>
          Promise.resolve({ revision: "failed-host-pass", text: "Wait." }),
      },
      tools: [],
      hostWork: [
        {
          pending: () => ({ due: false, nextWakeAt: null }),
          run: () =>
            failDelivery
              ? Promise.reject(
                  new Error("Transient staging failure before durable work"),
                )
              : Promise.resolve(),
        },
      ],
    },
  );
  try {
    for (const task of tasks) await task;
    expect(await storage.getAlarm()).not.toBeNull();
    failDelivery = false;
    await agent.alarm();
    for (const task of tasks) await task;
    expect(await storage.getAlarm()).toBeNull();
  } finally {
    await agent.close();
    logs.mockRestore();
    fixture.close();
  }
});

it("close joins both active passes even when one recovery alarm fails", async () => {
  const gate = () => {
    let release: () => void = () => undefined;
    const promise = new Promise<void>((resolve) => {
      release = resolve;
    });
    return { promise, release };
  };
  const agentEntered = gate();
  const releaseAgent = gate();
  const alarmEntered = gate();
  const failAlarm = gate();
  const fixture = createNativeSqliteOwnerFixture();
  const storage = cloudflareStorageFixture(fixture.owner);
  const tasks: Promise<unknown>[] = [];
  let failDelivery = false;
  let rejectAlarm = false;
  const getAlarm = storage.getAlarm.bind(storage);
  storage.getAlarm = async () => {
    if (rejectAlarm) {
      rejectAlarm = false;
      alarmEntered.release();
      await failAlarm.promise;
      throw new Error("Proof recovery alarm unavailable");
    }
    return getAlarm();
  };
  const logs = vi.spyOn(console, "log").mockImplementation(() => undefined);
  const faux = fauxModel([]);
  // Hold the acquired provider, whose custody close must drain. Instruction
  // loading is cancellable preparation and no longer holds an active run open.
  faux.setResponses([
    async () => {
      agentEntered.release();
      await releaseAgent.promise;
      return fauxAssistantMessage("finished after release");
    },
  ]);
  const agent = await automaticShiitake(
    {
      storage,
      waitUntil: (task) => {
        tasks.push(task);
      },
    },
    {
      extensions: noExtensions,
      model: fixedModelSource(faux),
      instructions: {
        load: () => Promise.resolve({ revision: "held-close", text: "Wait." }),
      },
      tools: [],
      hostWork: [
        {
          pending: () => ({ due: false, nextWakeAt: null }),
          run: () => {
            if (failDelivery) {
              rejectAlarm = true;
              return Promise.reject(new Error("Proof host pass unavailable"));
            }
            return Promise.resolve();
          },
        },
      ],
    },
  );
  try {
    for (const task of tasks) await task;
    const baseline = tasks.length;
    await agent.session("held-close").send("hold", { delivery: "followUp" });
    await agentEntered.promise;
    // Fail an actual recovery read, including when the arbiter correctly skips
    // a redundant alarm write. Start it after acceptance, while the Agent holds custody.
    failDelivery = true;
    await agent.alarm();
    await alarmEntered.promise;
    let closeDone = false;
    const closing = agent.close().then(
      () => {
        closeDone = true;
        return "closed";
      },
      () => {
        closeDone = true;
        return "failed";
      },
    );
    await expect
      .poll(() =>
        agent.alarm().then(
          () => false,
          () => true,
        ),
      )
      .toBe(true);
    failAlarm.release();
    // Other reconciliation passes may already have succeeded. Observe the failed
    // pass itself rather than repeatedly racing it against an earlier success.
    let failedPass = false;
    for (const task of tasks.slice(baseline))
      void task.then(
        () => undefined,
        () => {
          failedPass = true;
        },
      );
    await expect.poll(() => failedPass).toBe(true);
    expect(closeDone).toBe(false);
    releaseAgent.release();
    expect(await closing).toBe("failed");
    await Promise.allSettled(tasks);
  } finally {
    failDelivery = false;
    failAlarm.release();
    releaseAgent.release();
    await agent.close();
    logs.mockRestore();
    fixture.close();
  }
});

it("serves a bounded read-only cold-Session page through the Durable Object owner", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const tasks: Promise<unknown>[] = [];
  const state: CloudflareShiitakeState = {
    storage: cloudflareStorageFixture(fixture.owner),
    waitUntil: (task) => {
      tasks.push(task);
    },
  };
  const faux = fauxModel([]);
  faux.setResponses([fauxAssistantMessage("cold read answered")]);
  const options: CloudflareShiitakeOptions = {
    extensions: noExtensions,
    model: fixedModelSource(faux),
    instructions: {
      load: () =>
        Promise.resolve({ revision: "cold-read-v1", text: "Answer briefly." }),
    },
    tools: [],
  };

  class TestShiitakeDO extends ShiitakeOwner<Readonly<Record<string, never>>> {
    protected override shiitakeOptions(): CloudflareShiitakeOptions {
      return options;
    }
  }

  const durableObject = new TestShiitakeDO(state, {});
  try {
    expect(await durableObject.readColdSessions({})).toEqual({ sessions: [] });
    const response = await durableObject.fetch(
      new Request("http://shiitake.test/sessions/cold-session/command", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          command: {
            requestId: "cold-command",
            delivery: "followUp",
            type: "prompt",
            text: "Fill the store a little.",
          },
        }),
      }),
    );
    expect(response.status).toBe(200);
    await durableObject.alarm();
    for (const task of tasks) await task;

    const page = await durableObject.readColdSessions({ limit: 1 });
    expect(page.sessions).toHaveLength(1);
    expect(page.sessions[0]).toMatchObject({
      sessionId: "cold-session",
      idle: true,
    });
    expect(page.sessions[0]?.bytes).toBeGreaterThan(0);
    await expect(
      durableObject.readColdSessions({ limit: 201 }),
    ).rejects.toMatchObject({ boundary: "contract", cause: "invalid" });
  } finally {
    await durableObject.closeShiitake();
    fixture.close();
  }
});

it("names its Durable Object when it refuses a Session with a broken lineage", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    Effect.runSync(prepareWoodstockSchema(fixture.owner));
    writeLargeSession(fixture.owner, { sessionId: "damaged", turns: 2 });
    damageOutsideWoodstock(
      fixture.owner,
      "DELETE FROM session_entries WHERE session_id = ? AND sequence = 2",
      "damaged",
    );
    const state: CloudflareShiitakeState = {
      storage: cloudflareStorageFixture(fixture.owner),
      waitUntil: () => undefined,
      id: { toString: () => "agent-do-1" },
    };
    class TestShiitakeDO extends ShiitakeOwner<
      Readonly<Record<string, never>>
    > {
      protected override shiitakeOptions(): CloudflareShiitakeOptions {
        return {
          extensions: noExtensions,
          model: fixedModelSource(fauxModel([])),
          instructions: {
            load: () => Promise.resolve({ revision: "v1", text: "Unused." }),
          },
          tools: [],
        };
      }
    }
    const agent = await new TestShiitakeDO(state, {}).shiitake();
    try {
      await expect(agent.session("damaged").read()).rejects.toThrow(
        'Durable Object agent-do-1: Woodstock Session damaged holds a broken lineage (this store has 1 damaged Session, first damaged); a store never repairs itself — delete this Session with deleteSession("damaged"), or reset the owning store:',
      );
    } finally {
      await agent.close();
    }
  } finally {
    fixture.close();
  }
});

it("yields to host I/O when an active pass reports an overdue wake", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const storage = cloudflareStorageFixture(fixture.owner);
  let holding = false;
  let done = false;
  let inspections = 0;
  const agent = await makeCloudflareShiitake(
    {
      storage,
      waitUntil: () => {
        throw new Error("Request-owned turn");
      },
    },
    {
      extensions: noExtensions,
      model: fixedModelSource(fauxModel([])),
      instructions: {
        load: () => Promise.resolve({ revision: "idle", text: "Idle" }),
      },
      tools: [],
      hostWork: [
        {
          pending: () => {
            // Bound the old microtask spin so it reports the defect instead of
            // starving both the collaborator and Vitest's own timeout timer.
            if (++inspections > 10)
              throw new Error("Overdue work starved host I/O");
            return {
              due: holding && !done,
              nextWakeAt: holding && !done ? 0 : null,
            };
          },
          run: async () => {
            if (!holding) return;
            await new Promise<void>((resolve) => setTimeout(resolve, 100));
            done = true;
          },
        },
      ],
    },
  );
  try {
    await agent.alarm();
    holding = true;
    inspections = 0;
    await agent.alarm();
    expect(done).toBe(true);
    expect(inspections).toBeLessThan(10);
    expect(await storage.getAlarm()).toBeNull();
  } finally {
    await agent.close();
    fixture.close();
  }
});
