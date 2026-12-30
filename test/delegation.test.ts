import { AcceptedSchema } from "@fungi.computer/session-wire/client-wire";
import * as Effect from "effect/Effect";
import {
  FungiMessageMetaSchema,
  mergeWorkMetadata,
  messageWorkOrigin,
} from "@fungi.computer/agar/agents";
import { makeHost } from "../src/index.js";
import {
  compatibilityRunDependencies,
  createCompatibilityRuntimeHost,
} from "./fixtures/native-sqlite-owner.fixture.js";
import { expect, it } from "vitest";
import {
  createAgentDirectory,
  createFleetCorrespondence,
  delegationReplyWorkMeta,
  type AgentGrant,
} from "../src/fleet.js";
import {
  AgentDelegation,
  machineAgentCodecs,
  machineAgentReservations,
} from "../src/delegation.js";
import type { BirdDogMail } from "@fungi.computer/bird-dog";
import { BirdDogMailSchema } from "@fungi.computer/bird-dog/effect";
import * as Schema from "effect/Schema";
import type { AgentControlDirectory } from "../src/agent-control.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";
import { memoryHost } from "@fungi.computer/shiitake/testing";

it.each(
  (["outside", "unknown", "member"] as const).flatMap((origin) =>
    (["failed", "cancelled"] as const).map((outcome) => ({ origin, outcome })),
  ),
)(
  "returns a $outcome reply to an ordinary helper using its verified $origin work origin",
  async ({ origin, outcome }) => {
    const fixture = createNativeSqliteOwnerFixture();
    const sent: BirdDogMail[] = [];
    const received: BirdDogMail[] = [];
    const meta =
      origin === "member"
        ? undefined
        : origin === "unknown"
          ? { workOrigin: { kind: "unknown" as const } }
          : {
              workOrigin: {
                kind: "outside" as const,
                sources: [
                  {
                    sessionId: "visitor-session",
                    bindingId: "website-binding",
                    provider: "web",
                  },
                ],
              },
            };
    const producer = createFleetCorrespondence({
      storage: fixture.owner,
      open: () => Promise.reject(new Error("No recipient read expected")),
      deliver: (mail) => {
        sent.push(mail);
        return Promise.resolve({
          status: "accepted",
          commandId: "remote-work",
        });
      },
    });
    const receiver = new AgentDelegation({
      storage: fixture.owner,
      expiresAt: () => Date.now() + 60_000,
      identity: () => ({ scopeId: "team", agentId: "helper" }),
      directory: () => ({
        list: () =>
          Promise.resolve([
            { agentId: "helper", name: "Helper" },
            { agentId: "second-helper", name: "Second helper" },
          ]),
        open: () => Promise.reject(new Error("Reply requires no Agent borrow")),
      }),
      isOutsideSession: () => false,
      deliver: () => Promise.reject(new Error("Receiver sends no work")),
      prepare: () => Promise.resolve(),
      stageAcceptedNotice: () => undefined,
      accept: (mail) => {
        received.push(mail);
        return Promise.resolve({ status: "accepted", commandId: "reply-work" });
      },
    });
    try {
      await producer.start(
        {
          agents: ["helper", "second-helper"],
          actions: ["delegate"],
          expiresAt: Date.now() + 60_000,
          provenance: {
            actor: "helper",
            session: { agentId: "helper", sessionId: "ordinary-helper" },
          },
          meta,
        },
        {
          requestId: "second-hop",
          agentId: "second-helper",
          sessionId: "second-helper-session",
          text: "Continue delegated work",
        },
      );
      const original = sent[0];
      if (original === undefined) throw new Error("No frozen send");
      if (original.to.sessionId === undefined || original.from.kind !== "agent")
        throw new Error(
          "The frozen send must address the second helper Session",
        );
      const content =
        outcome === "failed"
          ? "The Team's credit payment was disputed."
          : "Work cancelled by Fixture Member.";
      const reply: BirdDogMail = {
        key: `${original.key}:reply:0`,
        from: { ...original.to, sessionId: original.to.sessionId },
        to: original.from,
        replyTo: [],
        content,
        createdAt: Date.now(),
        reply:
          outcome === "failed"
            ? { commandId: "remote-work", outcome, diagnostic: content }
            : { commandId: "remote-work", outcome },
        meta: delegationReplyWorkMeta(meta, null),
      };
      expect(
        await receiver.receive({
          key: reply.key,
          kind: "agentMail",
          address: { scopeId: "team", agentId: "helper" },
          event: reply,
        }),
      ).toMatchObject({ status: "accepted" });
      const delivered = received[0];
      expect(delivered?.content).toBe(
        origin === "member"
          ? content
          : outcome === "cancelled"
            ? "The work was cancelled."
            : "The Agent could not answer this. Please try again later.",
      );
      if (origin !== "member")
        expect(JSON.stringify(delivered)).not.toMatch(
          /disputed|Fixture Member/u,
        );
    } finally {
      fixture.close();
    }
  },
);

it("lends the machine link Shiitake's own Session-creation and receipt grammar", () => {
  expect(machineAgentCodecs.sessionCreation({ requestId: "create-1" })).toEqual(
    { requestId: "create-1" },
  );
  expect(
    machineAgentCodecs.sessionCreation({ requestId: "create-1", extra: true }),
  ).toBeNull();
  expect(machineAgentCodecs.sessionCreation({ requestId: "" })).toBeNull();
  expect(() => {
    machineAgentCodecs.accepted({ status: "accepted", commandId: "work-1" });
  }).not.toThrow();
  expect(() => {
    machineAgentCodecs.accepted({
      status: "held",
      reason: "recipient_offline",
      message: "waiting: recipient offline",
    });
  }).not.toThrow();
  expect(() => {
    machineAgentCodecs.accepted({
      status: "held",
      reason: "recipient_offline",
    });
  }).toThrow();
  expect(() => {
    machineAgentCodecs.accepted({ status: "accepted", requestId: "caller-1" });
  }).toThrow();
  expect(() =>
    machineAgentCodecs.settlement('{"status":"accepted"}'),
  ).toThrow();
});

it.each([
  { goal: "Tend the orchard", expected: "Tend the orchard" },
  { goal: false, expected: false },
  { goal: undefined, expected: undefined },
] as const)(
  "preserves a new-Session send's goal intent in frozen addressed mail ($expected)",
  async ({ goal, expected }) => {
    const fixture = createNativeSqliteOwnerFixture();
    const delivered: BirdDogMail[] = [];
    const directory: AgentControlDirectory = {
      list: () =>
        Promise.resolve([
          { agentId: "sender", name: "Sender", createdBy: null },
          { agentId: "recipient", name: "Recipient", createdBy: null },
        ]),
      open: () => Promise.reject(new Error("No recipient read is needed")),
    };
    const sender = new AgentDelegation({
      isOutsideSession: () => false,
      storage: fixture.owner,
      expiresAt: () => Date.now() + 60_000,
      identity: () => ({ scopeId: "team", agentId: "sender" }),
      directory: () => directory,
      deliver: (mail) => {
        delivered.push(mail);
        return Promise.resolve({
          status: "accepted",
          sessionId: "recipient-session",
          commandId: "recipient-command",
        });
      },
      prepare: () => Promise.resolve(),
      stageAcceptedNotice: () => undefined,
      accept: () => Promise.reject(new Error("This Agent receives no replies")),
    });
    try {
      const base = {
        agentId: "recipient",
        requestId: "new-session-goal",
        text: "Start work",
        delivery: "followUp",
      } as const;
      const input = goal === undefined ? base : { ...base, goal };
      const first = await sender.send(
        input,
        "sender-session",
        new AbortController().signal,
        { toolCallId: "call-goal", sendIndex: 0 },
      );
      expect(first).toMatchObject({
        status: "accepted",
        sessionId: "recipient-session",
      });
      expect(delivered).toHaveLength(1);
      const mail = delivered[0];
      if (mail === undefined)
        throw new Error("New-Session mail was not delivered");
      expect(mail.to.sessionId).toBeUndefined();
      const meta = Schema.decodeUnknownSync(BirdDogMailSchema)(mail).meta;
      expect(meta).toMatchObject({
        delegation: {
          ancestors: ["sender"],
        },
      });
      if (expected === undefined)
        expect(meta).not.toHaveProperty("delegation.goal");
      else expect(meta).toHaveProperty("delegation.goal", expected);
    } finally {
      fixture.close();
    }
  },
);

it("reserves one directory identity per enrollment receipt, created by the enrolling member", () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    const { reserve, release } = machineAgentReservations(fixture.owner.sql);
    const reservation = {
      memberId: "member-1",
      requestId: "device-1:0",
      name: "Laptop Agent",
    };
    const first = reserve(reservation);
    expect(reserve(reservation)).toEqual(first);
    expect(() => reserve({ ...reservation, name: "Other" })).toThrow(
      "request_conflict",
    );
    const reader: AgentGrant = {
      agents: "all",
      actions: ["read"],
      expiresAt: Date.now() + 60_000,
      provenance: { actor: "auditor" },
    };
    const directory = createAgentDirectory(fixture.owner.sql);
    expect(directory.list(reader).map(({ agentId }) => agentId)).toEqual([
      first.agentId,
    ]);
    expect(
      directory.readCreator(
        reader,
        directory.list(reader)[0]?.agentId ?? first.agentId,
      ),
    ).toBe("member-1");
    release({ memberId: "member-1", agentId: first.agentId });
    expect(directory.list(reader)).toEqual([]);
    expect(directory.listErasureIds()).toEqual([first.agentId]);
    // The name is free, for another Agent than the removed one.
    const next = reserve({ ...reservation, requestId: "device-2:0" });
    expect(next.agentId).not.toBe(first.agentId);
  } finally {
    fixture.close();
  }
});

it("accepts recipient_left from the frozen correspondent after directory removal, but refuses changed authors and departed completed replies", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const parent = { agentId: "parent", name: "Parent" };
  const child = { agentId: "child", name: "Child" };
  const mailboxes = new Map<
    string,
    import("@fungi.computer/bird-dog").BirdDogMail
  >();
  const sender = createFleetCorrespondence({
    storage: fixture.owner,
    open: () => Promise.reject(new Error("unused")),
    deliver: (mail) => {
      mailboxes.set(mail.key, mail);
      return Promise.resolve({
        status: "accepted",
        commandId: "accepted-command",
      });
    },
  });
  const grant: AgentGrant = {
    agents: ["parent", "child"],
    actions: ["delegate"],
    expiresAt: Date.now() + 60_000,
    provenance: {
      actor: "parent",
      session: { agentId: "parent", sessionId: "parent-session" },
    },
  };
  const original = await sender.start(grant, {
    requestId: "left-child-request",
    agentId: child.agentId,
    sessionId: "child-session",
    text: "Work",
  });
  if (original.status !== "accepted")
    throw new Error("recipient was expected to accept mail");
  const sent = mailboxes.get("left-child-request");
  expect(original.commandId).toBe("accepted-command");
  expect(sent).toBeDefined();
  if (sent === undefined) throw new Error("send was not recorded");

  let delivered = 0;
  const shown: string[] = [];
  const roster = [parent];
  const directory: AgentControlDirectory = {
    list: () => Promise.resolve(roster),
    open: () =>
      Promise.reject(new Error("no Agent should be opened for a reply")),
  };
  const receiver = new AgentDelegation({
    isOutsideSession: () => false,
    storage: fixture.owner,
    expiresAt: () => Date.now() + 60_000,
    identity: () => ({ scopeId: "scope", agentId: parent.agentId }),
    directory: () => directory,
    deliver: () => Promise.resolve(original),
    prepare: () => Promise.resolve(),
    stageAcceptedNotice: () => undefined,
    accept: (mail) => {
      shown.push(mail.content);
      delivered += 1;
      return Promise.resolve(original);
    },
  });
  const envelope = (event: BirdDogMail) => ({
    key: event.key,
    kind: "agentMail" as const,
    address: { scopeId: "scope", agentId: parent.agentId },
    event,
  });

  const left = Schema.decodeUnknownSync(BirdDogMailSchema)({
    key: `${sent.key}:reply:0`,
    to: sent.from,
    from: sent.to,
    replyTo: [],
    content: "Your Team is out of credit. Sign in again.",
    createdAt: Date.now(),
    reply: { outcome: "undeliverable", reason: "recipient_left" },
  });
  expect(await receiver.receive(envelope(left))).toMatchObject({
    status: "accepted",
  });
  expect(delivered).toBe(1);
  expect(shown).toEqual(["Not delivered: the recipient left."]);

  expect(
    await receiver.receive(
      envelope(
        Schema.decodeUnknownSync(BirdDogMailSchema)({
          ...left,
          from: { ...left.from, agentId: "another-agent" },
        }),
      ),
    ),
  ).toBe("refused");

  const completed = {
    ...left,
    from: {
      kind: "agent" as const,
      agentId: "child",
      sessionId: "child-session",
    },
    content: "Done",
    reply: { commandId: "accepted-command", outcome: "completed" as const },
  };
  roster.push(child);
  for (const commandId of ["x:reply", "x:report:y:reply"]) {
    expect(
      await receiver.receive(
        envelope({
          ...completed,
          key: `${sent.key}:report:${commandId}:0`,
          reply: { commandId, outcome: "completed" },
        }),
      ),
    ).toBe("refused");
  }
  roster.pop();
  expect(await receiver.receive(envelope(completed))).toBe("refused");
  fixture.close();
});

it("recalls accepted sessionless hosted work by its returned Session", async () => {
  const fixture = createNativeSqliteOwnerFixture();
  const target = await memoryHost();
  const sessionId = await target.agent.createSession("hosted-sessionless");
  const agents = [
    { agentId: "sender", name: "Sender", createdBy: null },
    { agentId: "recipient", name: "Recipient", createdBy: null },
  ];
  const directory: AgentControlDirectory = {
    list: () => Promise.resolve(agents),
    open: () =>
      Promise.resolve({
        agent: target.agent,
        release: () => Promise.resolve(),
      }),
  };
  const sender = new AgentDelegation({
    isOutsideSession: () => false,
    storage: fixture.owner,
    expiresAt: () => Date.now() + 60_000,
    identity: () => ({ scopeId: "team", agentId: "sender" }),
    directory: () => directory,
    deliver: async (mail) => {
      if (mail.to.sessionId !== undefined)
        throw new Error("This test sends sessionless work");
      const accepted = await target.agent
        .session(sessionId)
        .send(mail.content, {
          requestId: mail.key,
          delivery: "followUp",
        });
      return { ...accepted, sessionId };
    },
    prepare: () => Promise.resolve(),
    stageAcceptedNotice: () => undefined,
    accept: () => Promise.reject(new Error("This test receives no replies")),
  });
  try {
    const receipt = await sender.send(
      {
        agentId: "recipient",
        requestId: "hosted-sessionless-request",
        text: "Work once",
        delivery: "followUp",
      },
      "sender-session",
      new AbortController().signal,
      { toolCallId: "call-1", sendIndex: 0 },
    );
    if (receipt.status !== "accepted")
      throw new Error("Sessionless hosted work was not accepted");
    expect(receipt.sessionId).toBe(sessionId);
    expect(
      await sender.recall(
        {
          agentId: "recipient",
          sessionId,
          requestId: "hosted-sessionless-request",
        },
        "sender-session",
        new AbortController().signal,
      ),
    ).toMatchObject({ status: "accepted" });
    expect(
      (await target.agent.session(sessionId).read()).pending.prompts,
    ).toEqual([]);
  } finally {
    await target.close();
    fixture.close();
  }
});

it.each([
  "no-metadata",
  "old-metadata",
  "member",
  "outside",
  "unknown",
] as const)(
  "keeps pre-provenance Agent mail unknown and preserves current causes (%s)",
  async (cause) => {
    const fixture = createNativeSqliteOwnerFixture();
    const runtime = createCompatibilityRuntimeHost();
    const senderStore = createNativeSqliteOwnerFixture();
    const host = await makeHost(
      {
        ...compatibilityRunDependencies(),
        store: fixture.owner,
        runtime: runtime.runtime,
        meta: { schema: FungiMessageMetaSchema, mergeWork: mergeWorkMetadata },
      },
      { fanOut: () => Effect.void, postMail: () => Effect.void },
    );
    try {
      const sessionId = await host.agent.createSession("older-mail-recipient");
      const receiver = new AgentDelegation({
        isOutsideSession: () => false,
        storage: fixture.owner,
        expiresAt: () => Date.now() + 60_000,
        identity: () => ({ scopeId: "fixture-scope", agentId: "recipient" }),
        directory: () => ({
          list: () =>
            Promise.resolve([
              { agentId: "sender", name: "Fixture sender" },
              { agentId: "recipient", name: "Fixture recipient" },
            ]),
          open: () => Promise.reject(new Error("No Agent borrow expected")),
        }),
        deliver: () => Promise.reject(new Error("No outgoing mail expected")),
        prepare: () => Promise.resolve(),
        stageAcceptedNotice: () => undefined,
        accept: (mail, reply, stage) =>
          host.acceptMail(mail, mail.meta, reply, stage),
      });
      // The released sender froze author/path but had no work-origin field.
      let mail: BirdDogMail = {
        key: "old-in-flight-mail",
        from: { kind: "agent", agentId: "sender", sessionId: "sender-session" },
        to: { kind: "agent", agentId: "recipient", sessionId },
        replyTo: [
          { kind: "agent", agentId: "sender", sessionId: "sender-session" },
        ],
        content: "Continue the controlled fixture work",
        createdAt: 1,
      };
      if (cause === "old-metadata") {
        mail = {
          ...mail,
          meta: {
            author: { kind: "agent", id: "sender", name: "Fixture sender" },
            delegation: { ancestors: ["sender"], maxDepth: 8 },
          },
        };
      }
      const outsideOrigin = {
        kind: "outside",
        sources: [
          {
            sessionId: "visitor-session",
            bindingId: "website-binding",
            provider: "web",
          },
        ],
      };
      if (cause === "member" || cause === "outside" || cause === "unknown") {
        const producer = createFleetCorrespondence({
          storage: senderStore.owner,
          open: () => Promise.reject(new Error("Mail is already addressed")),
          deliver: (produced) => {
            mail = produced;
            return Promise.resolve({
              status: "accepted",
              commandId: "transport-accepted",
            });
          },
        });
        let authority: AgentGrant = {
          agents: ["sender", "recipient"],
          actions: ["delegate"],
          expiresAt: Date.now() + 60_000,
          provenance: {
            actor: "sender",
            session: { agentId: "sender", sessionId: "sender-session" },
          },
        };
        if (cause !== "member")
          authority = {
            ...authority,
            meta: {
              workOrigin:
                cause === "outside" ? outsideOrigin : { kind: "unknown" },
            },
          };
        await producer.start(authority, {
          requestId: "new-in-flight-mail",
          agentId: "recipient",
          sessionId,
          text: "Continue the controlled fixture work",
        });
      }
      const result = await receiver.receive({
        key: mail.key,
        kind: "agentMail",
        address: { scopeId: "fixture-scope", agentId: "recipient" },
        event: mail,
      });
      const { receipt } = Schema.decodeUnknownSync(
        Schema.Struct({
          status: Schema.Literal("accepted"),
          receipt: AcceptedSchema,
        }),
      )(result);
      expect(
        messageWorkOrigin(
          await host.readWorkMeta(sessionId, receipt.commandId),
        ),
      ).toEqual(
        cause === "member"
          ? undefined
          : cause === "outside"
            ? outsideOrigin
            : { kind: "unknown" },
      );
      expect(
        await receiver.receive({
          key: mail.key,
          kind: "agentMail",
          address: { scopeId: "fixture-scope", agentId: "recipient" },
          event: mail,
        }),
      ).toEqual(result);
    } finally {
      await host.agent.close();
      fixture.close();
      senderStore.close();
    }
  },
);
