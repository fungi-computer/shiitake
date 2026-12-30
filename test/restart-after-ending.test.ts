import { existsSync } from "node:fs";
import { readFile, rm } from "node:fs/promises";
import * as Effect from "effect/Effect";
import { expect, it } from "vitest";
import { makeCloudflareShiitake } from "../src/cloudflare.js";
import {
  appendSessionEntry,
  prepareSessionRun,
  prepareSessionStore,
  readSelectedPath,
  recordWorkSettlement,
} from "../src/internal/woodstock/index.js";
import { admitStoredCommand } from "./fixtures/admission-door.fixture.js";
import { cloudflareStorageFixture } from "./fixtures/cloudflare-storage.fixture.js";
import {
  compatibilityRunDependencies,
  createNativeSqliteOwnerFixture,
} from "./fixtures/native-sqlite-owner.fixture.js";
import { finished, killed, withDatabase } from "./fixtures/restart.fixture.js";

const fixture = "restart-ending";

/** Stop one turn after its ending, then reopen the same store. */
async function restarted(
  path: string,
  crash: string,
  checkpoint: string,
  finish: string,
) {
  await killed(path, crash, checkpoint, fixture);
  await rm(path + ".calls");
  const snapshot = await finished(path, finish, fixture);
  const calls = existsSync(path + ".calls")
    ? await readFile(path + ".calls", "utf8")
    : "";
  return {
    endings: snapshot.terminals.map(({ outcome }) => outcome),
    roles: snapshot.messages.map(({ value }) => value.role),
    diagnostics: snapshot.terminals.map(({ diagnostic }) => diagnostic),
    calls: calls.split("\n").filter((line) => line !== ""),
  };
}

it.each(["finish", "finish-without-model"])(
  "keeps an answered message completed once and asks nothing (%s)",
  (finish) =>
    withDatabase(async (path) => {
      expect(
        await restarted(path, "crash-completed", "ending-stored", finish),
      ).toEqual({
        endings: ["completed"],
        roles: ["user", "assistant"],
        diagnostics: [null],
        calls: [],
      });
    }),
);

it.each(["finish", "finish-without-model"])(
  "keeps a failed message failed once, for its own reason (%s)",
  (finish) =>
    withDatabase(async (path) => {
      const result = await restarted(
        path,
        "crash-failed",
        "ending-stored",
        finish,
      );
      expect(result).toMatchObject({ endings: ["failed"], calls: [] });
      expect(await readFile(path + ".settle", "utf8")).toContain(
        '"failure":"model"',
      );
      expect(result.diagnostics[0]).toMatch(/^reason_unavailable: /u);
    }),
);

it("goes on with the message that waited behind an answered one", () =>
  withDatabase(async (path) => {
    expect(
      await restarted(path, "crash-queued", "ending-stored", "finish"),
    ).toEqual({
      endings: ["completed", "completed"],
      roles: ["user", "assistant", "user", "assistant"],
      diagnostics: [null, null],
      calls: ["instructions", "acquire", "answer"],
    });
  }));

it("leaves a summary that was still open to the next message", () =>
  withDatabase(async (path) => {
    expect(
      await restarted(path, "crash-summary-open", "summary-open", "finish"),
    ).toMatchObject({ endings: ["completed"], calls: [] });
    expect(
      (await finished(path, "finish-next", fixture)).terminals.map(
        ({ outcome }) => outcome,
      ),
    ).toEqual(["completed", "completed"]);
    expect(await readFile(path + ".calls", "utf8")).toBe(
      "instructions\nacquire\nsummary\nanswer\nwith-summary\n",
    );
  }));

it("uses a summary saved before the stop instead of paying for it again", () =>
  withDatabase(async (path) => {
    expect(
      await restarted(
        path,
        "crash-summary-saved",
        "summary-saved",
        "finish-next",
      ),
    ).toMatchObject({
      endings: ["completed", "completed"],
      calls: ["instructions", "acquire", "answer", "with-summary"],
    });
  }));

/** The model each stored shortening of this chat was asked from. */
function shorteningModels(path: string) {
  const { owner, close } = createNativeSqliteOwnerFixture(path);
  try {
    return readSelectedPath(owner, { sessionId: "restart" }).flatMap(
      ({ entry }) =>
        entry.kind === "compaction_selection" ? [entry.model.modelId] : [],
    );
  } finally {
    close();
  }
}

it("answers the next message with the model chosen since, not the open summary's", () =>
  withDatabase(async (path) => {
    expect(
      await restarted(
        path,
        "crash-summary-open",
        "summary-open",
        "finish-switched",
      ),
    ).toMatchObject({
      endings: ["completed", "completed"],
      calls: [
        "instructions",
        "acquire faux-2",
        "summary",
        "answer",
        "with-summary",
      ],
    });
    expect(shorteningModels(path)).toEqual(["faux-1", "faux-2"]);
  }));

it("places a saved summary on /compact, and asks for another only with instructions", () =>
  withDatabase(async (path) => {
    expect(
      await restarted(
        path,
        "crash-summary-saved",
        "summary-saved",
        "finish-compact",
      ),
    ).toMatchObject({
      endings: ["completed", "completed"],
      calls: ["acquire"],
    });
  }).then(() =>
    withDatabase(async (path) => {
      expect(
        await restarted(
          path,
          "crash-summary-saved",
          "summary-saved",
          "finish-compact-asked",
        ),
      ).toMatchObject({
        endings: ["completed", "completed"],
        calls: ["acquire", "summary"],
      });
    }),
  ));

/** Kinds of the shortenings stored in this chat, in order. */
function shortenings(path: string) {
  const { owner, close } = createNativeSqliteOwnerFixture(path);
  try {
    return readSelectedPath(owner, { sessionId: "restart" }).flatMap(
      ({ entry }) =>
        entry.kind === "compaction"
          ? ["placed"]
          : entry.kind === "compaction_notice"
            ? [entry.result]
            : [],
    );
  } finally {
    close();
  }
}

it("places a saved summary on /compact even when it helps little", () =>
  withDatabase(async (path) => {
    expect(
      await restarted(
        path,
        "crash-summary-saved-tight",
        "summary-saved",
        "finish-compact-tight",
      ),
    ).toMatchObject({
      endings: ["completed", "completed"],
      calls: ["acquire"],
    });
    expect(shortenings(path)).toEqual(["placed"]);
  }));

it("places the summary of a /compact that the host interrupted", () =>
  withDatabase(async (path) => {
    await killed(path, "crash-summary-saved-tight", "summary-saved", fixture);
    expect(
      await restarted(
        path,
        "stop-compact-asked-tight",
        "summary-open",
        "finish-tight",
      ),
    ).toMatchObject({
      endings: ["completed", "completed"],
      calls: ["acquire", "summary"],
    });
    expect(shortenings(path).at(-1)).toBe("placed");
  }));

it("keeps the ending when the host stopped too often before it settled", () =>
  withDatabase(async (path) => {
    await killed(path, "crash-completed", "ending-stored", fixture);
    const { owner, close } = createNativeSqliteOwnerFixture(path);
    owner.sql.exec(
      "UPDATE watchdog_jobs SET recovery_count=2, recovery_window_started_at=?",
      Date.now(),
    );
    close();
    expect(
      (await finished(path, "finish", fixture)).terminals.map(
        ({ outcome }) => outcome,
      ),
    ).toEqual(["completed"]);
  }));

it("ends work that gave up on its model when the host then stopped too often", () => {
  const { owner, close } = createNativeSqliteOwnerFixture();
  try {
    prepareSessionStore(owner);
    const sessionId = "gave-up";
    const { accepted } = admitStoredCommand(
      owner,
      sessionId,
      {
        type: "prompt",
        requestId: "request",
        text: "start",
        delivery: "followUp",
      },
      { enqueue: () => undefined },
    );
    const work = { sessionId, commandFactId: accepted.commandId };
    prepareSessionRun(owner, work);
    // The last try failed; the end of the run itself was never stored.
    appendSessionEntry(owner, {
      sessionId,
      id: "gave-up",
      entry: {
        kind: "live_retry",
        workId: accepted.commandId,
        event: {
          type: "auto_retry_end",
          run: { kind: "run", value: "run" },
          attempt: 3,
          success: false,
          finalError: "Model unavailable",
        },
      },
    });
    Effect.runSync(
      recordWorkSettlement(owner, {
        ...work,
        workId: accepted.commandId,
        outcome: "interrupted",
        diagnostic: "Restart recovery budget exhausted",
      }),
    );
    expect(
      readSelectedPath(owner, { sessionId }).flatMap(({ entry }) =>
        entry.kind === "work_terminal" ? [entry.outcome] : [],
      ),
    ).toEqual(["failed"]);
  } finally {
    close();
  }
});

it("keeps an ending on a hosted Agent beside a chat that cannot be read", () =>
  withDatabase(async (path) => {
    await killed(path, "crash-beside", "ending-stored", fixture);
    const { owner, close } = createNativeSqliteOwnerFixture(path);
    // Both chats hold a claim, and the store has marked the other as broken.
    owner.sql.exec(
      "UPDATE watchdog_jobs SET state='running', claim_token='lost' WHERE queue_name='damaged'",
    );
    owner.sql.exec(
      "INSERT INTO session_lineage_damage (session_id) VALUES ('damaged')",
    );
    const agent = await makeCloudflareShiitake(
      { storage: cloudflareStorageFixture(owner), waitUntil: () => undefined },
      compatibilityRunDependencies(),
    );
    try {
      await agent.alarm();
      expect(
        (await agent.session("restart").read()).terminals.map(
          ({ outcome }) => outcome,
        ),
      ).toEqual(["completed"]);
      expect(
        owner.sql
          .exec(
            "SELECT queue_name, outcome FROM watchdog_jobs WHERE queue_name='damaged'",
          )
          .toArray(),
      ).toEqual([{ queue_name: "damaged", outcome: "failed" }]);
    } finally {
      await agent.close();
      close();
    }
  }));
