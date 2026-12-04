import { grantAll, recorderExtension } from "./fixtures/fixture-extensions.js";
import { expect, it, vi } from "vitest";
import { createSessionClient } from "@fungi.computer/session-wire";
import { Shiitake } from "../src/index.js";
import { createSessionHttpRoutes } from "@fungi.computer/session-wire/http-routes";
import {
  compatibilityRunDependencies,
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
} from "./fixtures/native-sqlite-owner.fixture.js";

it("uses the host-bound fetch for ordinary Agent and Session HTTP operations", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const owner = await Shiitake.make({
    store: fixture.owner,
    runtime: runtime.runtime,
    ...compatibilityRunDependencies(),
  });
  const routes = createSessionHttpRoutes(
    owner.session,
    owner.listSessions,
    owner.createSession,
    owner.deleteSession,
    () => owner.extensions,
    () => owner.capabilities(),
  );
  const globalFetch = vi.fn(() =>
    Promise.reject(new Error("Public network is forbidden")),
  );
  vi.stubGlobal("fetch", globalFetch);
  const requests: string[] = [];
  const client = createSessionClient({
    baseUrl: "https://agent.internal",
    fetch: (input, init) => {
      const request = new Request(input, init);
      requests.push(new URL(request.url).pathname);
      return Promise.resolve(routes.fetch(request));
    },
  });
  try {
    expect(await client.capabilities()).toEqual({
      deleteSession: true,
      branch: true,
      fork: true,
      title: true,
      modelPreference: true,
      extensions: true,
    });
    const sessionId = await client.createSession("bound-fetch-create-session");
    expect((await client.listSessions()).sessions).toEqual([
      expect.objectContaining({ sessionId, title: "", state: "done" }),
    ]);
    const session = client.session(sessionId);
    expect((await session.read()).sessionId).toBe(sessionId);
    expect(await session.withdraw("late-network-request")).toEqual({
      status: "unknown",
    });
    await expect(
      session.send("Late", { requestId: "late-network-request" }),
    ).rejects.toThrow("Request was withdrawn");
    await expect(
      session.extension("unrostered").call("read", {}),
    ).rejects.toMatchObject({ boundary: "extensions", cause: "unavailable" });
    expect(globalFetch).not.toHaveBeenCalled();
    expect(requests).toEqual([
      "/capabilities",
      "/sessions",
      "/sessions",
      `/sessions/${sessionId}`,
      `/sessions/${sessionId}/withdraw`,
      `/sessions/${sessionId}/command`,
      `/sessions/${sessionId}/extensions/unrostered/commands/read`,
    ]);
  } finally {
    vi.unstubAllGlobals();
    await client.close();
    await owner.close();
    fixture.close();
  }
});

it("calls, lists and resumes rostered extensions through the existing client route", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const owner = await Shiitake.make({
    ...compatibilityRunDependencies(),
    store: fixture.owner,
    runtime: runtime.runtime,
    extensions: grantAll([recorderExtension()]),
  });
  const routes = createSessionHttpRoutes(
    owner.session,
    owner.listSessions,
    owner.createSession,
    owner.deleteSession,
    () => owner.extensions,
    () => owner.capabilities(),
  );
  const client = createSessionClient({
    baseUrl: "https://agent.internal",
    fetch: (input, init) =>
      Promise.resolve(routes.fetch(new Request(input, init))),
  });
  try {
    await expect(
      client
        .session("remote-extension-session")
        .extension("test-recorder")
        .call("arm", { key: "later", dueAt: Date.now() + 60_000 }),
    ).resolves.toEqual({ armed: true });
    await expect(
      client.extensions.call("test-recorder", "seen", {}),
    ).resolves.toEqual({ count: 0 });
    await expect(client.extensions.list()).resolves.toMatchObject([
      { id: "test-recorder", status: "running" },
    ]);
    await expect(
      client.extensions.resume("test-recorder"),
    ).resolves.toMatchObject({ id: "test-recorder", status: "running" });
    await expect(
      client.extensions.call("test-recorder", "missing", {}),
    ).rejects.toMatchObject({ boundary: "contract", cause: "invalid" });
  } finally {
    await client.close();
    await owner.close();
    fixture.close();
  }
});
