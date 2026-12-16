import { createSessionClient } from "@fungi.computer/session-wire";
import { createSessionHttpRoutes } from "@fungi.computer/session-wire/http-routes";
import { expect, it, vi } from "vitest";
import { Shiitake } from "../src/index.js";
import { type ModelPreference } from "@fungi.computer/session-wire/model-preference";
import {
  createCompatibilityRuntimeHost,
  compatibilityRunDependencies,
  createNativeSqliteOwnerFixture,
} from "./fixtures/native-sqlite-owner.fixture.js";

type Deferred<T> = {
  promise: Promise<T>;
  resolve: (value: T | PromiseLike<T>) => void;
};

function deferred<T>(): Deferred<T> {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>((next) => {
    resolve = next;
  });
  return { promise, resolve };
}

it("freezes the prepared preference while queued runs use later changes and clearing", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const dependencies = compatibilityRunDependencies();
  const entered = deferred<undefined>();
  const release = deferred<undefined>();
  const acquired: (ModelPreference | null)[] = [];
  let loads = 0;
  const agent = await Shiitake.make({
    ...dependencies,
    store: fixture.owner,
    runtime: runtime.runtime,
    instructions: {
      load: async () => {
        if (loads++ === 0) {
          entered.resolve(undefined);
          await release.promise;
        }
        return dependencies.instructions.load();
      },
    },
    model: {
      acquire: ({ preference }) => {
        acquired.push(preference);
        return dependencies.model.acquire();
      },
    },
  });
  let running: Promise<void> | undefined;
  try {
    const sessionId = "preference-runs";
    const session = agent.session(sessionId);
    const first = { providerId: "faux", modelId: "first" };
    const second = { providerId: "faux", modelId: "second" };
    await session.modelPreference.set(first);
    expect(await session.modelPreference.read()).toEqual(first);
    await session.command({
      delivery: "followUp",

      type: "prompt",
      requestId: "first",
      text: "First run",
    });
    await session.command({
      delivery: "followUp",

      type: "prompt",
      requestId: "second",
      text: "Queued run",
    });
    running = runtime.runNext();
    await entered.promise;
    await session.modelPreference.set(second);
    expect(acquired).toEqual([]);
    release.resolve(undefined);
    await running;
    running = undefined;
    expect(acquired).toEqual([first]);
    await runtime.runNext();
    expect(acquired).toEqual([first, second]);
    await session.modelPreference.set(null);
    expect(await session.modelPreference.read()).toBeNull();
    await session.command({
      delivery: "followUp",

      type: "prompt",
      requestId: "third",
      text: "Inherit again",
    });
    await runtime.runNext();
    expect(acquired).toEqual([first, second, null]);
  } finally {
    release.resolve(undefined);
    await running;
    await agent.close();
    fixture.close();
  }
});

it("shares preference set, read and clear over HTTP without replacing the owner", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const agent = await Shiitake.make({
    ...compatibilityRunDependencies(),
    store: fixture.owner,
    runtime: runtime.runtime,
  });
  const app = createSessionHttpRoutes(
    (id) => agent.session(id),
    agent.listSessions,
    agent.createSession,
    agent.deleteSession,
    () => agent.extensions,
    () => agent.capabilities(),
  );
  vi.stubGlobal("fetch", (input: RequestInfo | URL, init?: RequestInit) =>
    app.fetch(new Request(input, init)),
  );
  const remote = createSessionClient({ baseUrl: "http://shiitake.test" });
  try {
    const session = remote.session("preferences-http");
    expect(await session.modelPreference.read()).toBeNull();
    const preference = { providerId: "faux", modelId: "selected" };
    await session.modelPreference.set(preference);
    expect(await session.modelPreference.read()).toEqual(preference);
    expect(
      await agent.session("preferences-http").modelPreference.read(),
    ).toEqual(preference);
    const invalid = await app.request(
      "/sessions/preferences-http/model-preference",
      {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ providerId: "", modelId: "selected" }),
      },
    );
    expect(invalid.status).toBe(400);
    expect(await session.modelPreference.read()).toEqual(preference);
    await session.modelPreference.set(null);
    expect(await session.modelPreference.read()).toBeNull();
    expect((await session.read()).messages).toEqual([]);
  } finally {
    await remote.close();
    vi.unstubAllGlobals();
    await agent.close();
    fixture.close();
  }
});

it("reads the effective default over HTTP before the first turn without storing an override", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const dependencies = compatibilityRunDependencies();
  const released = vi.fn(() => Promise.resolve());
  let inherited: ModelPreference = {
    providerId: "provider",
    modelId: "default-model",
    reasoning: "high",
  };
  const acquire = vi.fn(
    async ({ preference }: { preference: ModelPreference | null }) => {
      const base = await dependencies.model.acquire();
      const chosen = preference ?? inherited;
      return {
        ...base,
        model: {
          ...base.model,
          provider: chosen.providerId,
          id: chosen.modelId,
        },
        preference: chosen,
        release: released,
      };
    },
  );
  const agent = await Shiitake.make({
    ...dependencies,
    store: fixture.owner,
    runtime: runtime.runtime,
    model: { acquire },
  });
  const app = createSessionHttpRoutes(
    (id) => agent.session(id),
    agent.listSessions,
    agent.createSession,
    agent.deleteSession,
    () => agent.extensions,
    () => agent.capabilities(),
  );
  vi.stubGlobal("fetch", (input: RequestInfo | URL, init?: RequestInit) =>
    app.fetch(new Request(input, init)),
  );
  const client = createSessionClient({ baseUrl: "http://effective.test" });
  try {
    const session = client.session("fresh-default");
    expect(await session.modelPreference.read({ effective: true })).toEqual({
      providerId: "provider",
      modelId: "default-model",
      reasoning: "high",
    });
    expect(await session.modelPreference.read()).toBeNull();
    expect(acquire).toHaveBeenCalledOnce();
    expect(released).toHaveBeenCalledOnce();
    inherited = {
      providerId: "provider",
      modelId: "changed-default",
      reasoning: "low",
    };
    expect(await session.modelPreference.read({ effective: true })).toEqual(
      inherited,
    );
    await session.modelPreference.set({ ...inherited, reasoning: "high" });
    expect(await session.modelPreference.read({ effective: true })).toEqual({
      providerId: "provider",
      modelId: "changed-default",
      reasoning: "high",
    });
    expect(runtime.snapshot().reconciles).toBe(0);
  } finally {
    await client.close();
    await agent.close();
    fixture.close();
    vi.unstubAllGlobals();
  }
});

it("effective reads preserve an admission refusal and release its placeholder model", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const dependencies = compatibilityRunDependencies();
  const cause = { code: "provider_not_connected" };
  const { ShiitakeError } = await import("@fungi.computer/session-wire");
  const refusal = new ShiitakeError(
    "model",
    "rejected",
    "No model provider is connected. Connect one in Settings.",
    undefined,
    cause,
  );
  const release = vi.fn(() => Promise.resolve());
  const agent = await Shiitake.make({
    ...dependencies,
    store: fixture.owner,
    runtime: runtime.runtime,
    model: {
      acquire: async () => ({
        ...(await dependencies.model.acquire()),
        refusal,
        release,
      }),
    },
  });
  try {
    await expect(
      agent.session("refused-model").modelPreference.read({ effective: true }),
    ).rejects.toMatchObject({
      boundary: "model",
      cause: "rejected",
      underlying: cause,
      message: refusal.message,
    });
    expect(release).toHaveBeenCalledOnce();
    expect(
      await agent.session("refused-model").modelPreference.read(),
    ).toBeNull();
  } finally {
    await agent.close();
    fixture.close();
  }
});
