import { hangLimits } from "../../tooling/repository/scripts/test-limits.mjs";
import { defineConfig } from "vitest/config";

import unit from "./vitest.config.js";

export default defineConfig({
  ...unit,
  test: {
    ...hangLimits,
    ...unit.test,
    // Keep forced-overflow allocation outside the measured load workload.
    fileParallelism: false,
    include: [
      "test/load/live-updates.load.test.ts",
      "test/session-progress-continuity.test.ts",
    ],
    exclude: ["**/node_modules/**"],
    testTimeout: 1_200_000,
  },
});
