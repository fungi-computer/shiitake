import { expect, it } from "vitest";
import {
  turnLeases,
  cloudflareTurnLeaseMs,
} from "../src/internal/woodstock/index.js";
import { createNativeSqliteOwnerFixture } from "./fixtures/native-sqlite-owner.fixture.js";

it("keeps a live slot exclusive and fences its old generation after expiry", () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    const slots = turnLeases(fixture.owner);
    const first = slots.claim("agent", 100);
    expect(first).toBeDefined();
    expect(
      slots.claim("agent", 100 + cloudflareTurnLeaseMs - 1),
    ).toBeUndefined();
    expect(slots.claim("host", 109)).toBeDefined();
    const next = slots.claim("agent", 100 + cloudflareTurnLeaseMs);
    expect(next?.previous).toEqual(first?.lease);
    if (first === undefined || next === undefined)
      throw new Error("Missing test lease");
    slots.release("agent", first.lease);
    expect(slots.read("agent")).toEqual(next.lease);
    expect(slots.owns("agent", first.lease)).toBe(false);
    expect(slots.owns("agent", next.lease)).toBe(true);
  } finally {
    fixture.close();
  }
});

it("respects a stored slot deadline across owner incarnations", () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    const original = turnLeases(fixture.owner);
    const first = original.claim("agent", 100);
    const reopened = turnLeases(fixture.owner);
    expect(reopened.claim("agent", 101)).toBeUndefined();
    const next = reopened.claim("agent", 100 + cloudflareTurnLeaseMs);
    expect(next?.previous).toEqual(first?.lease);
    if (first === undefined || next === undefined)
      throw new Error("Missing test lease");
    original.release("agent", first.lease);
    expect(reopened.read("agent")).toEqual(next.lease);
    expect(next.lease.owner).not.toBe(first.lease.owner);
  } finally {
    fixture.close();
  }
});

it("renews only a live generation and refuses stale writes or resurrection", () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    const slots = turnLeases(fixture.owner);
    const first = slots.claim("agent", 100);
    if (first === undefined) throw new Error("Missing test lease");
    const renewed = slots.renew("agent", first.lease, 200);
    expect(renewed?.deadline).toBe(200 + cloudflareTurnLeaseMs);
    expect(slots.claim("agent", 100 + cloudflareTurnLeaseMs)).toBeUndefined();
    const replacement = slots.claim("agent", 200 + cloudflareTurnLeaseMs);
    expect(replacement).toBeDefined();
    expect(
      slots.renew("agent", first.lease, 201 + cloudflareTurnLeaseMs),
    ).toBeUndefined();
    expect(() => {
      slots.assertCurrent("agent", first.lease, 201 + cloudflareTurnLeaseMs);
    }).toThrow("lost its execution lease");
  } finally {
    fixture.close();
  }
});

it("fences both previous-owner slots on confirmed actor restart before their deadline", () => {
  const fixture = createNativeSqliteOwnerFixture();
  try {
    const original = turnLeases(fixture.owner);
    const agent = original.claim("agent", 100);
    const host = original.claim("host", 100);
    if (agent === undefined || host === undefined)
      throw new Error("Missing test leases");
    const restarted = turnLeases(fixture.owner);
    restarted.retirePreviousOwner();
    for (const [slot, previous] of [
      ["agent", agent],
      ["host", host],
    ] as const) {
      expect(original.renew(slot, previous.lease, 101)).toBeUndefined();
      expect(() => {
        original.assertCurrent(slot, previous.lease, 101);
      }).toThrow("lost its execution lease");
      const current = restarted.claim(slot, 101);
      expect(current).toBeDefined();
      original.release(slot, previous.lease);
      expect(restarted.read(slot)).toEqual(current?.lease);
    }
  } finally {
    fixture.close();
  }
});
