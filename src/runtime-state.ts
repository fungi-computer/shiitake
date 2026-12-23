import type { SqliteOwner } from "./internal/contracts.js";

/** Structural storage/lifetime port, usable without a Workers runtime or ambient types. */
export type CloudflareShiitakeState = Readonly<{
  /** Owner-local SQLite and its native alarm/transaction operations. */
  storage: SqliteOwner & {
    /** Read the scheduled alarm's Unix milliseconds, or null when none is armed. */
    getAlarm(options?: { allowConcurrency?: boolean }): Promise<number | null>;
    /** Schedule the owner's native alarm at this instant. */
    setAlarm(
      at: number | Date,
      options?: { allowConcurrency?: boolean; allowUnconfirmed?: boolean },
    ): Promise<void>;
    /** Remove the pending native alarm. */
    deleteAlarm(options?: {
      allowConcurrency?: boolean;
      allowUnconfirmed?: boolean;
    }): Promise<void>;
    /** Commit an asynchronous mutation atomically through native storage. */
    transaction<A>(body: () => Promise<A>): Promise<A>;
  };
  /** Observe native lifetime work; turns themselves are alarm-owned. */
  waitUntil: (task: Promise<unknown>) => void;
  /** Native owner identity for store diagnostics. */
  id?: Readonly<{
    /** The identity as text, used to name the store in refusals. */
    toString: () => string;
    /** The name it was reached by, when the host gives one. */
    name?: string | undefined;
  }>;
}>;
