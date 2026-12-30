import { inspect } from "node:util";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fauxModel } from "@fungi.computer/mule/testing";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import { afterEach, expect, it, vi } from "vitest";
import { make } from "../src/effect.js";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import { Shiitake, type TurnPhase } from "../src/index.js";
import { waitForAgentSettlement } from "../src/agent-control.js";
import { manualExtensionRuntime } from "./fixtures/extension-host.fixture.js";
import {
  createNativeSqliteOwnerFixture,
  createCompatibilityRuntimeHost,
  noExtensions,
} from "./fixtures/native-sqlite-owner.fixture.js";

afterEach(() => vi.restoreAllMocks());

it.each([
  "lease",
  "message",
  "insufficient_credit",
  "setup_required",
  "tools_unsupported",
  "request_failed",
  "4xx",
  "5xx",
] as const)(
  "keeps typed model failure facts from the %s through recording and reopen",
  async (source) => {
    const directory = mkdtempSync(join(tmpdir(), "typed-model-failure-"));
    const databasePath = join(directory, "agent.sqlite");
    const faux = fauxModel([]);
    const response = fauxAssistantMessage("", { stopReason: "error" });
    const cause =
      source === "lease" || source === "message"
        ? ({ code: "usage-limit-reached", cause: "quota" } as const)
        : source === "4xx" || source === "5xx"
          ? ({
              code: "provider_rejected",
              status: source === "4xx" ? 400 : 502,
            } as const)
          : ({ code: source } as const);
    const failure = { provider: response.provider, cause };
    if (source !== "lease") Object.assign(response, { modelFailure: failure });
    response.errorMessage = "Synthetic usage limit reached.";
    faux.setResponses([response]);
    const phases: TurnPhase[] = [];
    const open = async () => {
      const fixture = createNativeSqliteOwnerFixture(databasePath);
      const runtime = createCompatibilityRuntimeHost();
      const agent = await Shiitake.make({
        store: fixture.owner,
        observeTurn: (event) => phases.push(event),
        extensions: noExtensions,
        runtime: runtime.runtime,
        instructions: {
          load: () => Promise.resolve({ revision: "v1", text: "Reply." }),
        },
        model: {
          acquire: () =>
            Promise.resolve({
              model: faux.model,
              retryable: () => false,
              rejection: () =>
                source === "lease" && cause.code === "usage-limit-reached"
                  ? cause
                  : undefined,
              failureReason: () => "Synthetic usage limit reached.",
              stream: faux.stream,
              release: () => Promise.resolve(),
            }),
        },
      });
      return { fixture, runtime, agent };
    };
    let current = await open();
    try {
      const session = current.agent.session("typed-failure");
      const data =
        "R0lGODlhAQABAIAAAP///wAAACH5BAEAAAAALAAAAAABAAEAAAICRAEAOw==";
      const image = { type: "image", data, mimeType: "image/gif" } as const;
      const imageCount = source === "lease" ? "1" : "2-4";
      await session.send("inspect private-file.gif", {
        requestId: "typed-failure",
        images: source === "lease" ? [image] : [image, image],
      });
      await current.runtime.runNext();
      expect(phases[0]).toMatchObject({
        phase: "start",
        hasImage: true,
        imageCount,
      });
      expect(phases.at(-1)).toMatchObject({
        phase: "settle",
        outcome: "failed",
        failure:
          source === "lease" || source === "message"
            ? "payment"
            : source === "4xx"
              ? "bad_request"
              : source === "5xx"
                ? "upstream_error"
                : source,
        supplierCode: cause.code,
        ...(source === "4xx" && { statusClass: source, imageInContext: true }),
        ...(source === "5xx" && { statusClass: source }),
        failedPhase: "first_event",
        turnRecovery: "none",
        hasImage: true,
        imageCount,
      });
      if (source !== "4xx")
        expect(phases.at(-1)).not.toHaveProperty("imageInContext");
      for (const secret of [
        "inspect",
        "private-file.gif",
        data,
        response.errorMessage,
      ])
        expect(JSON.stringify(phases)).not.toContain(secret);
      const failed = (await session.read()).messages.find(
        ({ value }) =>
          value.role === "assistant" && value.stopReason === "error",
      );
      expect(failed?.value).toMatchObject({ modelFailure: failure });
      await current.agent.close();
      current.fixture.close();
      current = await open();
      const reloaded = await current.agent.session("typed-failure").read();
      expect(
        reloaded.messages.find(({ id }) => id === failed?.id)?.value,
      ).toMatchObject({ modelFailure: failure });
    } finally {
      await current.agent.close();
      current.fixture.close();
      rmSync(directory, { recursive: true, force: true });
    }
  },
);

it.each([
  undefined,
  "synthetic-returned-private-provider-body",
  "x".repeat(220),
])(
  "settles a returned failure once, without trusting provider text, through control reads and reopen (%s)",
  async (errorMessage) => {
    const directory = mkdtempSync(join(tmpdir(), "failed-run-diagnostic-"));
    const databasePath = join(directory, "agent.sqlite");
    let announceRelease: (() => void) | undefined;
    let allowRelease: (() => void) | undefined;
    const releaseStarted = new Promise<void>((resolve) => {
      announceRelease = resolve;
    });
    const releaseAllowed = new Promise<void>((resolve) => {
      allowRelease = resolve;
    });
    const faux = fauxModel([]);
    // Pi can end with an error message that supplies no errorMessage.
    const response = fauxAssistantMessage("", { stopReason: "error" });
    if (errorMessage !== undefined) response.errorMessage = errorMessage;
    faux.setResponses([response]);
    const open = async () => {
      const fixture = createNativeSqliteOwnerFixture(databasePath);
      const runtime = createCompatibilityRuntimeHost();
      const agent = await Shiitake.make({
        store: fixture.owner,
        extensions: noExtensions,
        runtime: runtime.runtime,
        instructions: {
          load: () => Promise.resolve({ revision: "v1", text: "Reply." }),
        },
        model: {
          acquire: () =>
            Promise.resolve({
              model: faux.model,
              retryable: () => false,
              stream: faux.stream,
              release: () => {
                announceRelease?.();
                return releaseAllowed;
              },
            }),
        },
      });
      return { fixture, runtime, agent };
    };
    let current = await open();
    let running: Promise<void> | undefined;
    try {
      const session = current.agent.session("returned-failure");
      const accepted = await session.send("fixture", {
        requestId: "returned-failure",
      });
      const firstWait = waitForAgentSettlement(
        session,
        accepted.commandId,
        1000,
        new AbortController().signal,
      ).then(({ terminal }) => terminal);
      running = current.runtime.runNext();
      // Hold actual acquired-model cleanup open: Mule has finished, but
      // Watchdog settlement cannot yet add or repair a terminal diagnostic.
      await releaseStarted;
      const early = await firstWait;
      expect(early).toMatchObject({ outcome: "failed" });
      expect(early.diagnostic).toContain("reason_unavailable");
      expect(early.diagnostic).toContain("run=mule_run_");
      expect(early.diagnostic).toContain("provider=faux");
      expect(early.diagnostic).toContain(`model=${faux.model.id}`);
      expect(early.diagnostic).not.toContain(
        "synthetic-returned-private-provider-body",
      );
      allowRelease?.();
      await running;
      const terminals = (await session.read()).terminals.filter(
        (terminal) => terminal.commandId === accepted.commandId,
      );
      const terminal = terminals[0];
      expect(terminal).toMatchObject({
        commandId: accepted.commandId,
        outcome: "failed",
      });
      expect(terminal?.diagnostic).toContain("reason_unavailable");
      expect(terminal?.diagnostic).toContain("run=mule_run_");
      expect(terminal?.diagnostic).toContain("provider=faux");
      expect(terminal?.diagnostic).toContain(`model=${faux.model.id}`);
      expect(terminal?.diagnostic).not.toContain(
        "synthetic-returned-private-provider-body",
      );
      expect(
        current.fixture.owner.sql
          .exec(
            "SELECT failure_reason FROM watchdog_jobs WHERE job_id = ?",
            accepted.commandId,
          )
          .one().failure_reason,
      ).toBe(terminal?.diagnostic);
      expect(terminals).toHaveLength(1);
      expect(await firstWait).toMatchObject({
        diagnostic: terminal?.diagnostic,
      });
      expect(
        await waitForAgentSettlement(
          session,
          accepted.commandId,
          1000,
          new AbortController().signal,
        ).then(({ terminal }) => terminal),
      ).toMatchObject({ diagnostic: terminal?.diagnostic });
      await current.agent.close();
      current.fixture.close();
      current = await open();
      expect(
        (
          await current.agent.session("returned-failure").read()
        ).terminals.filter((value) => value.commandId === accepted.commandId),
      ).toEqual([terminal]);
      const settled = await waitForAgentSettlement(
        current.agent.session("returned-failure"),
        accepted.commandId,
        1000,
        new AbortController().signal,
      ).then(({ terminal }) => terminal);
      expect(settled).toMatchObject({ diagnostic: terminal?.diagnostic });
    } finally {
      allowRelease?.();
      await running;
      await current.agent.close();
      current.fixture.close();
      rmSync(directory, { recursive: true, force: true });
    }
  },
);

it("keeps Mule's safe model-phase reason after its failed run terminal", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const faux = fauxModel([]);
  const privateMarker = "synthetic-private-provider-body";
  const phases: TurnPhase[] = [];
  const agent = await Shiitake.make({
    store: fixture.owner,
    observeTurn: (event) => phases.push(event),
    runtime: runtime.runtime,
    extensions: noExtensions,
    instructions: {
      load: () => Promise.resolve({ revision: "v1", text: "Reply." }),
    },
    model: {
      acquire: () =>
        Promise.resolve({
          model: faux.model,
          retryable: () => false,
          stream: () => {
            throw new Error(privateMarker);
          },
          release: () => Promise.resolve(),
        }),
    },
  });
  try {
    const session = agent.session("stream-failure");
    const accepted = await session.send("fixture", {
      requestId: "stream-failure",
    });
    const firstWait = waitForAgentSettlement(
      session,
      accepted.commandId,
      1000,
      new AbortController().signal,
    ).then(({ terminal }) => terminal);
    await runtime.runNext();
    const settled = await waitForAgentSettlement(
      session,
      accepted.commandId,
      1000,
      new AbortController().signal,
    ).then(({ terminal }) => terminal);
    expect(settled).toMatchObject({
      outcome: "failed",
      diagnostic: "model:rejected: Pi model stream could not start",
    });
    expect(await firstWait).toMatchObject({
      diagnostic: "model:rejected: Pi model stream could not start",
    });
    expect((await session.read()).terminals).toHaveLength(1);
    expect(phases.at(-1)).toMatchObject({
      failure: "model",
      outcome: "failed",
    });
    expect(JSON.stringify(phases)).not.toContain(privateMarker);
    expect(JSON.stringify(await session.read())).not.toContain(privateMarker);
  } finally {
    await agent.close();
    fixture.close();
  }
});

it.each([
  ["model", "model"],
  ["extensions", "extensions"],
  ["store", "store_unavailable"],
  ["tools", "tools"],
] as const)(
  "reports a failed accepted run with its redacted original %s cause",
  async (boundary, expected) => {
    const phases: TurnPhase[] = [];
    const marker = "synthetic-model-secret-marker";
    const original = new Error(`Model I/O failed ${marker}`, {
      cause: new Error(`Nested failure ${marker}`),
    });
    const failure = new ShiitakeError(
      boundary,
      "unavailable",
      "Model unavailable",
      undefined,
      original,
    );
    const report = vi.spyOn(console, "log").mockImplementation(() => undefined);
    const fixture = createNativeSqliteOwnerFixture();
    const runtime = manualExtensionRuntime();
    try {
      const agent = await Effect.runPromise(
        make({
          store: fixture.owner,
          extensions: noExtensions,
          runtime: runtime.runtime,
          instructions: {
            load: () => Effect.succeed({ revision: "v1", text: "Reply." }),
          },
          observeTurn: (event) => phases.push(event),
          model: { acquire: () => Effect.fail(failure) },
        }),
      );
      try {
        const session = agent.session("failure-report");
        await Effect.runPromise(
          session.send("fixture", { requestId: "report-failure" }),
        );
        await runtime.drain();
        const retained = report.mock.calls
          .flatMap((args: unknown[]) => args)
          .filter(Redacted.isRedacted)
          .map(Redacted.value);
        expect(retained).toContain(failure);
        expect(retained.find((value) => value === failure)).toBe(failure);
        expect(JSON.stringify(report.mock.calls)).toContain(
          "shiitake_run_failed",
        );
        expect(phases.at(-1)).toMatchObject({
          outcome: "failed",
          failure: expected,
        });
        expect(JSON.stringify(phases)).not.toContain(marker);
        expect(JSON.stringify(report.mock.calls)).toContain(
          `${boundary}:unavailable`,
        );
        expect(JSON.stringify(report.mock.calls)).not.toContain(marker);
        expect(inspect(report.mock.calls, { depth: null })).not.toContain(
          marker,
        );
        expect(
          (await Effect.runPromise(session.read())).terminals.at(-1)?.outcome,
        ).toBe("failed");
      } finally {
        await Effect.runPromise(agent.close);
      }
    } finally {
      fixture.close();
    }
  },
);

it("reports an aborted model without Stop intent as a cancellation of unknown origin", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const runtime = createCompatibilityRuntimeHost();
  const faux = fauxModel([]);
  faux.setResponses([
    fauxAssistantMessage("", {
      stopReason: "aborted",
      errorMessage: "client_gone",
    }),
  ]);
  const phases: TurnPhase[] = [];
  const agent = await Shiitake.make({
    store: fixture.owner,
    runtime: runtime.runtime,
    extensions: noExtensions,
    observeTurn: (event) => phases.push(event),
    instructions: {
      load: () => Promise.resolve({ revision: "v1", text: "Reply." }),
    },
    model: {
      acquire: () =>
        Promise.resolve({
          model: faux.model,
          stream: faux.stream,
          retryable: () => false,
          release: () => Promise.resolve(),
        }),
    },
  });
  try {
    await agent.session("aborted").send("fixture", { requestId: "aborted" });
    await runtime.runNext();
    expect(phases.at(-1)).toMatchObject({
      phase: "settle",
      outcome: "cancelled",
      cancelCause: "unknown",
    });
    expect(phases.at(-1)).not.toHaveProperty("failure");
  } finally {
    await agent.close();
    fixture.close();
  }
});
