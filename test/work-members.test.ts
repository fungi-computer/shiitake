import { expect, it } from "vitest";
import { z } from "zod";
import { createWorkMembers } from "../src/fleet.js";
import {
  prepareSessionWriters,
  recordSessionWriter,
} from "../src/internal/woodstock/index.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";

/** One store in which `writers` wrote in Session "s", in order. */
function session(...writers: readonly string[]) {
  const fixture = createNativeSqliteOwnerFixture();
  fixture.owner.sql.exec("CREATE TABLE IF NOT EXISTS sessions (id TEXT)");
  prepareSessionWriters(fixture.owner);
  const wrote = (writer: string) => {
    recordSessionWriter(fixture.owner, "s", writer, {
      schema: z.string(),
      writer: () => writer,
    });
  };
  writers.forEach(wrote);
  return {
    wrote,
    members: createWorkMembers(fixture.owner),
    close: fixture.close,
  };
}

it.each([
  [["member:levi"], ["levi"]],
  [
    ["member:levi", "member:bob"],
    ["levi", "bob"],
  ],
  // Anybody the host cannot name as a member hides who asked.
  [["member:levi", "channel:visitor:one"], null],
  [["member:levi", "app:site"], null],
  [["member:levi", "team-key:game"], null],
  [["member:levi", "unknown"], null],
  [["unrecorded"], null],
  [["agent:other"], null],
  [[], null],
] as const)("names the members behind %j", (writers, expected) => {
  const { close, members } = session(...writers);
  try {
    expect(members.ofSession("s")).toEqual(expected);
  } finally {
    close();
  }
});

it("keeps the member another Agent's mail stated, and joins every asker", () => {
  const { close, members, wrote } = session();
  try {
    members.recordMail("s", "first", ["levi"]);
    wrote("agent:first");
    expect(members.ofSession("s")).toEqual(["levi"]);
    // Delivered again, the same mail changes nothing.
    members.recordMail("s", "first", ["levi"]);
    expect(members.ofSession("s")).toEqual(["levi"]);
    members.recordMail("s", "second", ["bob"]);
    wrote("agent:second");
    expect(members.ofSession("s")).toEqual(["levi", "bob"]);
    members.recordMail("s", "first", null);
    expect(members.ofSession("s")).toBeNull();
    expect(members.ofMail("s")).toBeNull();
    expect(members.ofMail("elsewhere")).toBeUndefined();
  } finally {
    close();
  }
});

it("does not let later mail vouch for mail that stated nothing", () => {
  const { close, members } = session("agent:first");
  try {
    members.recordMail("s", "first", ["levi"]);
    expect(members.ofSession("s")).toBeNull();
  } finally {
    close();
  }
});

it("keeps the first mail's members when its acceptance callback runs after the first writer is stored", () => {
  const { close, members } = session("agent:first");
  try {
    members.recordMail("s", "first", ["levi"], true);
    expect(members.ofSession("s")).toEqual(["levi"]);
    members.recordMail("s", "first", null);
    expect(members.ofSession("s")).toBeNull();
  } finally {
    close();
  }
});
