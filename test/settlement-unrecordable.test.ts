import type { BirdDogMail } from "@fungi.computer/bird-dog";
import {
  BirdDogError,
  make as makeBirdDog,
  type BirdDogEffect,
} from "@fungi.computer/bird-dog/effect";
import type { PostEnvelope } from "@fungi.computer/carrier/post";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import { expect, it } from "vitest";

import { AgentMail, agentMailRoute } from "../src/delegation.js";
import { openRuntimeCore } from "../src/internal/runtime-core.js";
import type { TurnPhase } from "../src/internal/turn-observation.js";
import {
  completingRunOptions,
  manualExtensionRuntime,
} from "./fixtures/extension-host.fixture.js";
import {
  createNativeSqliteOwnerFixture,
  noExtensions,
  type NativeSqliteOwnerFixture,
} from "./fixtures/native-sqlite-owner.fixture.js";

const prompt = (requestId: string) => ({
  type: "prompt" as const,
  requestId,
  text: requestId,
  delivery: "followUp" as const,
});

const parent = {
  kind: "agent",
  agentId: "parent-agent",
  sessionId: "parent-session",
} as const;

const delegation: BirdDogMail = {
  key: "delegation-1",
  to: { kind: "agent", agentId: "child-agent", sessionId: "child-session" },
  from: parent,
  replyTo: [parent],
  content: "Look at the failing request",
  createdAt: 42,
};

/** A mail room whose staging refuses its first `refusals` batches. */
function mailRoom(refusals = 0) {
  const posted: BirdDogMail[] = [];
  let left = refusals;
  const room: BirdDogEffect = Effect.runSync(
    makeBirdDog({
      stage: (mail) =>
        Effect.suspend(() => {
          if (left > 0) {
            left -= 1;
            return Effect.fail(new BirdDogError("staging is down"));
          }
          posted.push(...mail);
          return Effect.void;
        }),
      now: () => 100,
    }),
  );
  return { room, posted };
}

async function open(fixture: NativeSqliteOwnerFixture, room?: BirdDogEffect) {
  const host = manualExtensionRuntime();
  const settled: TurnPhase[] = [];
  const core = await Effect.runPromise(
    openRuntimeCore(
      {
        ...completingRunOptions(fixture.owner, host.runtime, noExtensions),
        observeTurn: (event) => {
          if (event.phase === "settle") settled.push(event);
        },
      },
      room,
      "fail",
    ),
  );
  return { core, host, settled };
}

/** The host died while this Session's turn was running. */
function hostDiedRunning(fixture: NativeSqliteOwnerFixture, sessionId: string) {
  fixture.owner.sql.exec(
    "UPDATE watchdog_jobs SET state='running', claim_token='dead' WHERE queue_name=?",
    sessionId,
  );
}

const reasons = (events: readonly TurnPhase[], sessionId: string) =>
  events
    .filter((event) => event.sessionId === sessionId)
    .map(({ reason }) => reason);

/** A restart failed one Session's turn and nothing has settled it yet. */
async function failedUnsettled(fixture: NativeSqliteOwnerFixture) {
  const first = await open(fixture);
  const run = Effect.runPromise;
  const stuck = await run(first.core.agent.createSession("stuck"));
  const other = await run(first.core.agent.createSession("other"));
  await run(first.core.agent.session(stuck).command(prompt("hung")));
  hostDiedRunning(fixture, stuck);
  return { stuck, other };
}

it("drains a deleted Session's stuck ending in one pass and settles later turns", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    const { stuck, other } = await failedUnsettled(fixture);
    // Stored as production holds it: the job ended, the Session is gone, and
    // the cursor has not passed it.
    const second = await open(fixture);
    await Effect.runPromise(second.core.agent.deleteSession(stuck));
    await Effect.runPromise(
      second.core.agent.session(other).command(prompt("next")),
    );

    expect(Exit.isSuccess(await second.host.reconcileExit())).toBe(true);
    await second.host.drain();

    expect(reasons(second.settled, stuck)).toEqual(["session_missing"]);
    expect(
      second.settled.find((event) => event.sessionId === stuck)?.failure,
    ).toBe("session_missing");
    expect(reasons(second.settled, other)).toEqual(["recorded"]);
  } finally {
    fixture.close();
  }
});

it("answers the delegator of a deleted delegated Session once", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const { room, posted } = mailRoom();
  try {
    const first = await open(fixture, room);
    await Effect.runPromise(first.core.acceptMail(delegation));
    hostDiedRunning(fixture, "child-session");
    const second = await open(fixture, room);
    await Effect.runPromise(second.core.agent.deleteSession("child-session"));

    await second.host.drain();

    expect(reasons(second.settled, "child-session")).toEqual([
      "session_missing",
    ]);
    expect(posted).toHaveLength(1);
    expect(posted[0]).toMatchObject({
      key: "delegation-1:reply:0",
      to: parent,
      reply: { outcome: "failed" },
    });
  } finally {
    fixture.close();
  }
});

it.each([
  ["work_missing", "DELETE FROM session_command_admissions WHERE session_id=?"],
  [
    "work_payload_invalid",
    "UPDATE watchdog_jobs SET payload_json='{}' WHERE queue_name=?",
  ],
])("closes a %s ending once and moves past it", async (reason, damage) => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    const { stuck, other } = await failedUnsettled(fixture);
    const second = await open(fixture);
    fixture.owner.sql.exec(damage, stuck);
    await Effect.runPromise(
      second.core.agent.session(other).command(prompt("next")),
    );

    await second.host.drain();
    expect(Exit.isSuccess(await second.host.reconcileExit())).toBe(true);

    expect(reasons(second.settled, stuck)).toEqual([reason]);
    expect(
      second.settled.find((event) => event.sessionId === stuck)?.failure,
    ).toBe(reason);
    expect(reasons(second.settled, other)).toEqual(["recorded"]);
  } finally {
    fixture.close();
  }
});

it("keeps a transient failure for a later pass, then answers once", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const { room, posted } = mailRoom(1);
  try {
    const first = await open(fixture, room);
    await Effect.runPromise(first.core.acceptMail(delegation));
    hostDiedRunning(fixture, "child-session");
    const second = await open(fixture, room);

    expect(Exit.isFailure(await second.host.reconcileExit())).toBe(true);
    expect(posted).toEqual([]);
    await second.host.drain();

    expect(reasons(second.settled, "child-session")).toEqual([
      "retrying",
      "recorded",
    ]);
    expect(
      second.settled.map(({ attempt, failure }) => ({ attempt, failure })),
    ).toEqual([
      { attempt: 1, failure: "runtime_restarted" },
      { attempt: 2, failure: "runtime_restarted" },
    ]);
    expect(posted.map(({ key }) => key)).toEqual(["delegation-1:reply:0"]);
  } finally {
    fixture.close();
  }
});

it("lets Stop succeed on a turn that ended but has not settled", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    const { stuck } = await failedUnsettled(fixture);
    const second = await open(fixture);

    await Effect.runPromise(
      second.core.agent.session(stuck).command({ type: "abort" }),
    );
    await second.host.drain();

    expect(reasons(second.settled, stuck)).toEqual(["recorded"]);
    expect(
      fixture.owner.sql
        .exec(
          "SELECT type FROM session_entries WHERE session_id=? AND type IN ('work_terminal','cancellation')",
          stuck,
        )
        .toArray(),
    ).toEqual([{ type: "work_terminal" }]);
  } finally {
    fixture.close();
  }
});

/**
 * The hosts' mail room, AgentMail, over the child's own store: its disclosure
 * check reads the child's settlement, as Hub and Oyster do.
 */
function hostMail(fixture: NativeSqliteOwnerFixture) {
  const sent: PostEnvelope[] = [];
  const reads = { refusals: 0, refused: false };
  const team = { down: false, member: true };
  const recipientInTeam = () =>
    team.down
      ? Promise.reject(new Error("The Team directory is down"))
      : Promise.resolve(team.member);
  let core: Awaited<ReturnType<typeof open>>["core"] | undefined;
  const replySettlement: ConstructorParameters<
    typeof AgentMail
  >[0]["replySettlement"] = async (mail) => {
    if (reads.refusals > 0) {
      reads.refusals -= 1;
      throw new Error("The settlement read is down");
    }
    if (reads.refused) return undefined;
    if (
      core === undefined ||
      mail.from.kind !== "agent" ||
      mail.reply === undefined ||
      !("commandId" in mail.reply)
    )
      throw new Error("Expected a settled child reply");
    return Effect.runPromise(
      core.readSettlement(mail.from.sessionId, mail.reply.commandId),
    );
  };
  const mail = new AgentMail({
    storage: fixture.owner,
    identity: () => ({ scopeId: "team", agentId: "child-agent" }),
    post: () => ({
      send: (envelope) => {
        sent.push(envelope);
      },
      read: () => undefined,
      deadLetters: () => ({ letters: [], nextCursor: undefined }),
    }),
    workMeta: () => Promise.resolve(undefined),
    replySettlement,
    recipientInTeam,
    onUndeliverable: () => Promise.resolve("refused"),
    drain: () => Promise.resolve(),
    wake: () => Promise.resolve(),
  });
  const delivered: PostEnvelope[] = [];
  const route = agentMailRoute(
    {
      getByName: () => ({
        deliver: (envelope) => {
          delivered.push(envelope);
          return Promise.resolve("accepted" as const);
        },
      }),
    },
    replySettlement,
    fixture.owner,
    recipientInTeam,
  );
  return {
    room: mail.mailRoom(),
    sent,
    delivered,
    reads,
    team,
    bind: (opened: Awaited<ReturnType<typeof open>>["core"]) => {
      core = opened;
    },
    deliver: (envelope: PostEnvelope) =>
      route.namespace.getByName("parent-agent").deliver(envelope),
  };
}

/** A delegated turn that was running when the host died, plus another chat. */
async function failedDelegation(
  fixture: NativeSqliteOwnerFixture,
  mail: ReturnType<typeof hostMail>,
) {
  const first = await open(fixture, mail.room);
  await Effect.runPromise(first.core.acceptMail(delegation));
  const other = await Effect.runPromise(
    first.core.agent.createSession("other"),
  );
  hostDiedRunning(fixture, "child-session");
  const second = await open(fixture, mail.room);
  mail.bind(second.core);
  await Effect.runPromise(
    second.core.agent.session(other).command(prompt("next")),
  );
  return { second, other };
}

it.each([
  ["session_missing", undefined],
  ["work_missing", "DELETE FROM session_command_admissions WHERE session_id=?"],
])(
  "answers a delegator through the hosts' mail room when the work is %s",
  async (reason, damage) => {
    const fixture = createNativeSqliteOwnerFixture();
    const mail = hostMail(fixture);
    try {
      const { second, other } = await failedDelegation(fixture, mail);
      if (damage === undefined)
        await Effect.runPromise(
          second.core.agent.deleteSession("child-session"),
        );
      else fixture.owner.sql.exec(damage, "child-session");

      await second.host.drain(20);

      expect(reasons(second.settled, "child-session")).toEqual([reason]);
      expect(reasons(second.settled, other)).toEqual(["recorded"]);
      expect(mail.sent.map(({ key }) => key)).toEqual(["delegation-1:reply:0"]);
      const [reply] = mail.sent;
      if (reply === undefined) throw new Error("No reply was staged");
      expect(await mail.deliver(reply)).toBe("accepted");
      expect(mail.delivered).toEqual([reply]);
    } finally {
      fixture.close();
    }
  },
);

it("delivers a reply staged before its Session was deleted", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const mail = hostMail(fixture);
  try {
    const { second } = await failedDelegation(fixture, mail);
    await second.host.drain(20);
    await Effect.runPromise(second.core.agent.deleteSession("child-session"));
    const [reply] = mail.sent;
    if (reply === undefined) throw new Error("No reply was staged");

    expect(await mail.deliver(reply)).toBe("accepted");
  } finally {
    fixture.close();
  }
});

it("keeps a refusal for a deleted Session's staged reply", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const mail = hostMail(fixture);
  try {
    const { second } = await failedDelegation(fixture, mail);
    await second.host.drain(20);
    await Effect.runPromise(second.core.agent.deleteSession("child-session"));
    const [reply] = mail.sent;
    if (reply === undefined) throw new Error("No reply was staged");
    mail.reads.refused = true;

    expect(await mail.deliver(reply)).toBe("refused");
  } finally {
    fixture.close();
  }
});

it("asks the Team before sending a deleted Session's reply", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const mail = hostMail(fixture);
  try {
    const { second } = await failedDelegation(fixture, mail);
    await second.host.drain(20);
    await Effect.runPromise(second.core.agent.deleteSession("child-session"));
    const [reply] = mail.sent;
    if (reply === undefined) throw new Error("No reply was staged");
    // The read fails before it gets to membership.
    mail.reads.refusals = 3;

    mail.team.down = true;
    await expect(mail.deliver(reply)).rejects.toThrow("directory is down");
    mail.team.down = false;
    mail.team.member = false;
    expect(await mail.deliver(reply)).toBe("refused");
    expect(mail.delivered).toEqual([]);
    mail.team.member = true;
    expect(await mail.deliver(reply)).toBe("accepted");
  } finally {
    fixture.close();
  }
});

it("retries a failed settlement read and names that step", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const mail = hostMail(fixture);
  try {
    const { second } = await failedDelegation(fixture, mail);
    mail.reads.refusals = 1;

    const failed = await second.host.reconcileExit();
    expect(Exit.isFailure(failed) && Cause.squash(failed.cause)).toMatchObject({
      reason: "reply_disclosure_unavailable",
    });
    expect(mail.sent).toEqual([]);
    // Only the unsettled record is left, which a host may back off from.
    expect(await second.host.pendingWork()).toMatchObject({
      pending: true,
      queued: false,
    });
    await second.host.drain(20);

    expect(reasons(second.settled, "child-session")).toEqual([
      "retrying",
      "recorded",
    ]);
    expect(mail.sent.map(({ key }) => key)).toEqual(["delegation-1:reply:0"]);
  } finally {
    fixture.close();
  }
});
