import type { SqliteOwner } from "../../src/internal/contracts.js";
import { readWoodstockStoreProtocol } from "../../src/effect.js";

/**
 * Mark a store with the first version this build does not know, and say which
 * one that is. It asks the product, so it stays right when a version is added.
 */
export function markStoreNewer(owner: SqliteOwner): number {
  for (let version = 1; version < 1_000; version += 1) {
    owner.sql.exec("UPDATE woodstock_schema SET version = ?", version);
    if (readWoodstockStoreProtocol(owner) === "newer") return version;
  }
  throw new Error("This build refuses no store version as newer");
}
