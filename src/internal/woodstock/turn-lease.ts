import * as Schema from "effect/Schema";
import { defineIdFamily } from "@fungi.computer/cairn";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import type { SqliteOwner } from "../contracts.js";

/** Recover only after an execution has stopped renewing its durable lease. */
export const cloudflareTurnLeaseMs = 5 * 60_000;
export const cloudflareTurnHeartbeatMs = 30_000;
export type TurnSlot = "agent" | "host";
const ids = defineIdFamily({
  family: "shiitake-runtime",
  version: 1,
  kinds: {
    owner: { prefix: "shiitake_runtime_owner" },
    lease: { prefix: "shiitake_turn_lease" },
  },
});
const leaseSchema = Schema.Struct({
  generation: Schema.String,
  owner: Schema.String,
  deadline: Schema.Number,
});
const decodeLease = Schema.decodeUnknownSync(leaseSchema);
export type TurnLease = Schema.Schema.Type<typeof leaseSchema>;

/** Safe structured diagnostic; no provider, prompt or host exception text. */
export class TurnSlotReclaimed extends ShiitakeError {
  readonly code = "turn_slot_reclaimed";
  constructor(
    readonly slot: TurnSlot,
    readonly generation: string,
    readonly deadline: number,
  ) {
    super(
      "runtime",
      "unavailable",
      "An orphaned Agent turn slot was reclaimed",
    );
  }
}

/** An expired or replaced execution cannot write on its former owner's behalf. */
export class TurnLeaseLost extends ShiitakeError {
  readonly code = "turn_lease_lost";
  constructor(
    readonly slot: TurnSlot,
    readonly generation: string,
  ) {
    super(
      "runtime",
      "unavailable",
      "The turn lost its execution lease; its write was refused",
    );
  }
}

/** One durable fence per independent reconciliation lane, in the owner's SQL. */
export function turnLeases(store: SqliteOwner) {
  const owner = ids.owner.generate();
  store.sql.exec(`CREATE TABLE IF NOT EXISTS shiitake_turn_slots (
    slot TEXT PRIMARY KEY CHECK (slot IN ('agent', 'host')),
    generation TEXT NOT NULL, owner TEXT NOT NULL, deadline INTEGER NOT NULL
  )`);
  const read = (slot: TurnSlot): TurnLease | undefined => {
    const row = store.sql
      .exec(
        "SELECT generation, owner, deadline FROM shiitake_turn_slots WHERE slot = ?",
        slot,
      )
      .toArray()[0];
    return row === undefined ? undefined : decodeLease(row);
  };
  return {
    read,
    /** A newly constructed actor has no live passes; fence its prior incarnation. */
    retirePreviousOwner() {
      store.sql.exec("DELETE FROM shiitake_turn_slots WHERE owner <> ?", owner);
    },
    claim(slot: TurnSlot, now: number) {
      return store.transactionSync(() => {
        const previous = read(slot);
        if (previous !== undefined && previous.deadline > now) return undefined;
        const lease: TurnLease = {
          generation: ids.lease.generate(),
          owner,
          deadline: now + cloudflareTurnLeaseMs,
        };
        store.sql.exec(
          `INSERT INTO shiitake_turn_slots (slot, generation, owner, deadline)
           VALUES (?, ?, ?, ?) ON CONFLICT(slot) DO UPDATE SET
           generation = excluded.generation, owner = excluded.owner, deadline = excluded.deadline`,
          slot,
          lease.generation,
          lease.owner,
          lease.deadline,
        );
        return { lease, previous };
      });
    },
    owns(slot: TurnSlot, lease: TurnLease) {
      return read(slot)?.generation === lease.generation;
    },
    renew(
      slot: TurnSlot,
      lease: TurnLease,
      now: number,
    ): TurnLease | undefined {
      return store.transactionSync(() => {
        const held = read(slot);
        if (
          held?.generation !== lease.generation ||
          held.owner !== owner ||
          held.deadline <= now
        )
          return undefined;
        store.sql.exec(
          "UPDATE shiitake_turn_slots SET deadline = ? WHERE slot = ? AND generation = ? AND deadline > ?",
          now + cloudflareTurnLeaseMs,
          slot,
          lease.generation,
          now,
        );
        return { ...held, deadline: now + cloudflareTurnLeaseMs };
      });
    },
    assertCurrent(slot: TurnSlot, lease: TurnLease, now: number) {
      const held = read(slot);
      if (
        held?.generation !== lease.generation ||
        held.owner !== owner ||
        held.deadline <= now
      )
        throw new TurnLeaseLost(slot, lease.generation);
    },
    release(slot: TurnSlot, lease: TurnLease) {
      store.sql.exec(
        "DELETE FROM shiitake_turn_slots WHERE slot = ? AND generation = ?",
        slot,
        lease.generation,
      );
    },
  };
}
