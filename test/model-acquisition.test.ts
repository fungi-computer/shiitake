import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Exit from "effect/Exit";
import * as Cause from "effect/Cause";
import { expect, it, vi } from "vitest";

import { fauxModel } from "@fungi.computer/mule/testing";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import type { ModelAcquisition } from "../src/internal/contracts.js";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import {
  acquireModelPromise,
  acquireOwnedModel,
} from "../src/internal/model-acquisition.js";
import * as failure from "@fungi.computer/session-wire/failure";

it.each(["sync", "async"] as const)(
  "logs one safe event for an unexpected %s acquisition error",
  async (mode) => {
    const report = vi
      .spyOn(failure, "reportCatchFailure")
      .mockImplementation(() => undefined);
    const cause = Object.assign(new TypeError("private-credential-marker"), {
      code: "EACCES",
    });
    try {
      const result = await Effect.runPromise(
        Effect.result(
          acquireModelPromise(() => {
            if (mode === "sync") throw cause;
            return Promise.reject(cause);
          }),
        ),
      );
      expect(result).toMatchObject({
        _tag: "Failure",
        failure: {
          message: "Model acquisition failed",
          underlying: cause,
        },
      });
      expect(report).toHaveBeenCalledExactlyOnceWith(
        "model-acquisition",
        cause,
        { errorName: "TypeError", errorCode: "EACCES" },
      );
      expect(JSON.stringify(report.mock.calls[0]?.[2])).not.toContain(
        "private-credential-marker",
      );
    } finally {
      report.mockRestore();
    }
  },
);

it("tells the run whether a cut-off request may be sent again", async () => {
  const acquired = await Effect.runPromise(
    acquireModelPromise(() =>
      Promise.resolve({
        model: fauxModel([]).model,
        retryable: () => false,
        retryAfterLimit: true,
        release: () => Promise.resolve(),
      }),
    ),
  );
  expect(acquired.retryAfterLimit).toBe(true);
});

it("preserves a known refusal without logging it as an unexpected failure", async () => {
  const report = vi
    .spyOn(failure, "reportCatchFailure")
    .mockImplementation(() => undefined);
  const cause = new ShiitakeError("model", "rejected", "Pick another model.");
  try {
    expect(
      await Effect.runPromise(
        Effect.result(acquireModelPromise(() => Promise.reject(cause))),
      ),
    ).toMatchObject({ _tag: "Failure", failure: cause });
    expect(report).not.toHaveBeenCalled();
  } finally {
    report.mockRestore();
  }
});

it.each([
  Object.assign(new Error("private-credential-marker"), {
    name: "private-credential-marker",
    code: "private-credential-marker",
  }),
])("does not copy arbitrary thrown fields into log metadata", async (cause) => {
  const report = vi
    .spyOn(failure, "reportCatchFailure")
    .mockImplementation(() => undefined);
  try {
    await Effect.runPromise(
      Effect.result(acquireModelPromise(() => Promise.reject(cause))),
    );
    const metadata = report.mock.calls[0]?.[2];
    expect(metadata).toEqual({
      errorName: "OtherError",
    });
    expect(JSON.stringify(metadata)).not.toContain("private-credential-marker");
  } finally {
    report.mockRestore();
  }
});

it("writes error identity but not credential text through the existing logger", async () => {
  const log = vi.spyOn(console, "log").mockImplementation(() => undefined);
  const error = vi.spyOn(console, "error").mockImplementation(() => undefined);
  try {
    failure.reportCatchFailure(
      "model-acquisition",
      new TypeError("private-credential-marker"),
      { errorName: "TypeError", errorCode: "EACCES" },
    );
    const events = () =>
      [...log.mock.calls, ...error.mock.calls]
        .map((call) => JSON.stringify(call))
        .filter((call) => call.includes("shiitake_operation_failed"));
    await vi.waitFor(() => {
      expect(events()).toHaveLength(1);
    });
    expect(events()[0]).toContain("TypeError");
    expect(events()[0]).toContain("EACCES");
    expect(events()[0]).not.toContain("private-credential-marker");
  } finally {
    log.mockRestore();
    error.mockRestore();
  }
});

function resource(release: () => Promise<void>): ModelAcquisition {
  const faux = fauxModel([]);
  return { model: faux.model, retryable: faux.retryable, release };
}

it.each([
  { withStream: false, withRetryAfter: false },
  { withStream: true, withRetryAfter: false },
  { withStream: false, withRetryAfter: true },
  { withStream: true, withRetryAfter: true },
])(
  "preserves the typed retry decision with stream=$withStream, Retry-After=$withRetryAfter",
  async ({ withStream, withRetryAfter }) => {
    const faux = fauxModel([]);
    const refused = fauxAssistantMessage("", { stopReason: "error" });
    const unknown = fauxAssistantMessage("", { stopReason: "error" });
    const retryable: ModelAcquisition["retryable"] = (message) =>
      message === refused;
    let acquisition: ModelAcquisition = {
      ...resource(() => Promise.resolve()),
      retryable,
      rejection: (message) =>
        message === refused ? { code: "usage-limit-reached" } : undefined,
    };
    if (withStream) acquisition = { ...acquisition, stream: faux.stream };
    if (withRetryAfter)
      acquisition = { ...acquisition, retryAfterMs: () => 1_000 };
    const acquired = await Effect.runPromise(
      acquireModelPromise(() => Promise.resolve(acquisition)),
    );
    try {
      expect(acquired.retryable).toBe(retryable);
      expect(acquired.retryable(refused)).toBe(true);
      expect(acquired.retryable(unknown)).toBe(false);
      expect(acquired.rejection?.(refused)).toEqual({
        code: "usage-limit-reached",
      });
      expect(acquired.rejection?.(unknown)).toBeUndefined();
    } finally {
      await Effect.runPromise(acquired.release);
    }
  },
);

it("waits for a late acquisition and releases it after interruption", async () => {
  let resolveAcquisition!: (value: ModelAcquisition) => void;
  let resolveSignalAbort!: () => void;
  let releases = 0;
  const signalAborted = new Promise<void>((resolve) => {
    resolveSignalAbort = resolve;
  });
  const acquisition = new Promise<ModelAcquisition>((resolve) => {
    resolveAcquisition = resolve;
  });
  const fiber = Effect.runFork(
    acquireModelPromise((signal) => {
      signal.addEventListener("abort", resolveSignalAbort, { once: true });
      return acquisition;
    }),
  );
  await Promise.resolve();
  const interrupted = Effect.runPromise(Fiber.interrupt(fiber));
  await signalAborted;
  resolveAcquisition(
    resource(() => {
      releases += 1;
      return Promise.resolve();
    }),
  );
  await interrupted;
  expect(releases).toBe(1);
});

it("transfers a successful acquisition before an interrupt and releases once", async () => {
  let resolveAcquired!: () => void;
  const acquiredReady = new Promise<void>((resolve) => {
    resolveAcquired = resolve;
  });
  let releases = 0;
  const run = Effect.scoped(
    Effect.gen(function* () {
      const acquired = yield* acquireOwnedModel(
        acquireModelPromise(() =>
          Promise.resolve(
            resource(() => {
              releases += 1;
              return Promise.resolve();
            }),
          ),
        ),
      );
      expect(acquired).toBeDefined();
      resolveAcquired();
      yield* Effect.never;
    }),
  );
  const fiber = Effect.runFork(run);
  await acquiredReady;
  await Effect.runPromise(Fiber.interrupt(fiber));
  expect(releases).toBe(1);
});

it("reports a typed fatal boundary when late interruption cleanup fails", async () => {
  let resolveAcquisition!: (value: ModelAcquisition) => void;
  let resolveSignalAbort!: () => void;
  const signalAborted = new Promise<void>((resolve) => {
    resolveSignalAbort = resolve;
  });
  const acquisition = new Promise<ModelAcquisition>((resolve) => {
    resolveAcquisition = resolve;
  });
  const fiber = Effect.runFork(
    acquireModelPromise((signal) => {
      signal.addEventListener("abort", resolveSignalAbort, { once: true });
      return acquisition;
    }),
  );
  await Promise.resolve();
  const interrupted = Effect.runPromise(Fiber.interrupt(fiber));
  await signalAborted;
  resolveAcquisition(
    resource(() => Promise.reject(new Error("late release failed"))),
  );
  await interrupted;
  const result = await Effect.runPromise(Fiber.await(fiber));
  expect(Exit.isFailure(result)).toBe(true);
  if (Exit.isFailure(result))
    expect(Cause.pretty(result.cause)).toContain("Model release failed");
});

it("preserves ordinary acquisition, rejection, and release outcomes", async () => {
  let releases = 0;
  const acquired = await Effect.runPromise(
    acquireModelPromise(() =>
      Promise.resolve(
        resource(() => {
          releases += 1;
          return Promise.resolve();
        }),
      ),
    ),
  );
  await Effect.runPromise(acquired.release);
  expect(releases).toBe(1);

  expect(
    await Effect.runPromise(
      Effect.result(
        acquireModelPromise(() => Promise.reject(new Error("acquire"))),
      ),
    ),
  ).toMatchObject({
    _tag: "Failure",
    failure: { boundary: "model", cause: "rejected" },
  });

  const releaseError = new ShiitakeError(
    "model",
    "rejected",
    "Model release failed",
  );
  const failing = await Effect.runPromise(
    acquireModelPromise(() =>
      Promise.resolve(resource(() => Promise.reject(releaseError))),
    ),
  );
  expect(await Effect.runPromise(Effect.result(failing.release))).toMatchObject(
    {
      _tag: "Failure",
      failure: { boundary: "model", cause: "rejected" },
    },
  );
});
