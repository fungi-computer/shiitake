import { hangLimits } from "../../tooling/repository/scripts/test-limits.mjs";
import { defineConfig } from "vitest/config";

const source = (path: string): string =>
  new URL(path, import.meta.url).pathname;

export default defineConfig({
  resolve: {
    alias: {
      "cloudflare:workers": source(
        "./test/fixtures/cloudflare-workers.fixture.ts",
      ),
    },
  },
  test: {
    ...hangLimits,
    environment: "node",
    include: ["test/**/*.test.ts"],
    exclude: ["test/load/**", "**/node_modules/**"],
    // compaction-background.test.ts collects garbage to prove the summarized
    // prefix is unreachable before placement reads the context again.
    execArgv: ["--expose-gc"],
  },
});
