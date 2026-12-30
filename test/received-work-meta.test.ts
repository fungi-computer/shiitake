import { expect, it } from "vitest";
import { FungiMessageMetaSchema } from "@fungi.computer/agar/agents";
import {
  delegationSendMeta,
  delegationWorkMeta,
  receivedWorkMeta,
} from "../src/fleet.js";

const sender = { id: "child", name: "Child" };

// A repeat of work accepted before an update must compare equal as stored text.
it.each([
  { kind: "outside", sources: undefined },
  { kind: "unknown" },
  null,
] as const)("keeps the stored field order for work origin %o", (origin) => {
  const workOrigin =
    origin?.kind === "outside"
      ? {
          kind: "outside",
          sources: [{ sessionId: "s", bindingId: "b", provider: "discord" }],
        }
      : origin;
  const sent = {
    ...delegationSendMeta(sender, {
      delegation: { ancestors: ["parent"], maxDepth: 4 },
    }),
    delegation: { ancestors: ["parent", "child"], maxDepth: 4, steer: true },
    workOrigin,
  };
  expect(JSON.stringify(receivedWorkMeta(sent, sender))).toBe(
    JSON.stringify(delegationWorkMeta(sent)),
  );
});

it("accepts every Agent name a host accepts as the author of its work", () => {
  const name = "n".repeat(256);
  expect(
    FungiMessageMetaSchema.parse(
      receivedWorkMeta(undefined, { id: "child", name }),
    ).author?.name,
  ).toBe(name);
});
