import { builtinProviders } from "@earendil-works/pi-ai/providers/all";
import { expect, it } from "vitest";
import rawScores from "../src/model-scores.json" with { type: "json" };

import {
  agentModelListSchema,
  laterAgentModelListSchema,
  costLevel,
  jobCost,
  modelReleased,
  modelScore,
  modelScoreSource,
  modelSortOrder,
  modelSorts,
  publishedCost,
  brainLevel,
  brainNames,
  type RankedModel,
} from "../src/model-list.js";

const model = (
  providerId: string,
  id: string,
  cost?: RankedModel["cost"],
): RankedModel => ({ providerId, id, name: id, cost });

// Published scores and dates: sol 53.8 (11-17), terra 47.1 (10-26),
// mistral-large-4 24.4 (10-05), luna 24.4 (09-22). gpt-4o is unscored.
const sol = model("openai", "gpt-6.2-sol", { input: 5, output: 25 });
const terra = model("openai", "gpt-6.1-terra", { input: 2, output: 10 });
const mistral = model("mistral", "mistral-large-4", { input: 2, output: 6 });
const luna = model("openai", "gpt-6-luna", { input: 0.25, output: 2 });
const unscored = model("openai", "gpt-4o", { input: 2.5, output: 10 });
const names = (sort: (typeof modelSorts)[number], models: RankedModel[]) =>
  [...models].sort(modelSortOrder(sort)).map((entry) => entry.id);

it.each([
  [0, 1],
  [0.99, 1],
  [1, 2],
  [4.99, 2],
  [5, 3],
  [40, 3],
] as const)("bands a typical job of $%s as cost level %s", (usd, level) => {
  expect(costLevel(usd)).toBe(level);
});

it("prices the typical job at 800k tokens in and 200k out", () => {
  expect(jobCost(model("p", "m", { input: 1, output: 5 }))).toBeCloseTo(1.8);
  expect(jobCost(model("p", "m"))).toBeUndefined();
  expect(costLevel(undefined)).toBeUndefined();
});

const hosted = (id: string, upstream: string) => ({
  providerId: "@fungi",
  id,
  upstream,
});

it.each([
  ["Luna", hosted("luna", "openai/gpt-6-luna"), "Full brain"],
  ["hosted Sol", hosted("sol", "openai/gpt-6-sol"), "Giga brain"],
  ["hosted Kimi K3", hosted("trip", "moonshotai/kimi-k3"), "Giga brain"],
  [
    "Sol by its reply address",
    model("@fungi", "openai/gpt-6-sol"),
    "Giga brain",
  ],
  ["Haiku", model("anthropic", "claude-haiku-5-5"), "Full brain"],
  ["Sonnet", model("anthropic", "claude-sonnet-5-6"), "Giga brain"],
  ["Opus", model("anthropic", "claude-opus-5-6"), "Giga brain"],
  ["Opus 5, unscored", model("anthropic", "claude-opus-5"), "Giga brain"],
  ["Fable", model("anthropic", "claude-fable-5-2"), "Ultra giga brain"],
  ["Astra", model("openai", "gpt-6.3-astra"), "Ultra giga brain"],
  ["the first Astra", model("openai", "gpt-6-astra"), "Ultra giga brain"],
  ["below Luna", model("openrouter", "qwen/qwen4-35b-a3b"), "Light brain"],
] as const)("gives %s its brain", (_case, entry, name) => {
  const level = brainLevel(entry);
  expect(level === undefined ? undefined : brainNames[level]).toBe(name);
});

it.each([
  [unscored],
  [model("my-server", "gpt-6.3-astra")],
  [model("ollama", "llama3")],
] as const)("shows no brain for the unknown model %o", (entry) => {
  expect(brainLevel(entry)).toBeUndefined();
});

it("never gives ultra giga by score, however high", () => {
  // Opus 5.6 scores above Fable 5.2 and Astra 6.3.
  expect(modelScore(model("anthropic", "claude-opus-5-6"))).toBeGreaterThan(
    modelScore(model("anthropic", "claude-fable-5-2")) ?? Infinity,
  );
  for (const [provider, models] of Object.entries(rawScores.scores))
    for (const id of Object.keys(models))
      if (brainLevel(model(provider, id)) === 4)
        expect(id).toMatch(/fable|astra/iu);
});

it("names every Fable and Astra address in the pinned catalog ultra giga", () => {
  const catalog = builtinProviders().flatMap((provider) =>
    provider.getModels(),
  );
  const families = catalog.filter(({ name }) =>
    /\b(?:Fable|Astra)\b/u.test(name),
  );
  expect(families.length).toBeGreaterThan(0);
  expect(
    families
      .filter(({ provider, id }) => brainLevel(model(provider, id)) !== 4)
      .map(({ provider, id }) => `${provider}/${id}`),
  ).toEqual([]);
});

it("orders smartest by brain before score", () => {
  const opus = model("anthropic", "claude-opus-5-6");
  const fable = model("anthropic", "claude-fable-5-2");
  const hostedSol = model("openai", "gpt-6-sol");
  expect(
    names("smartest", [luna, unscored, opus, hostedSol, fable, terra]),
  ).toEqual([
    "claude-fable-5-2",
    "claude-opus-5-6",
    "gpt-6.1-terra",
    "gpt-6-sol",
    "gpt-6-luna",
    "gpt-4o",
  ]);
});

it("keeps the public source and as-of date with the scores", () => {
  expect(modelScoreSource.source).toMatch(/Artificial Analysis/u);
  expect(modelScoreSource.asOf).toMatch(/^\d{4}-\d{2}-\d{2}$/u);
  expect(modelScore(sol)).toBe(53.8);
});

it("orders smartest first, ties by newer release, unscored last", () => {
  expect(names("smartest", [luna, unscored, mistral, terra, sol])).toEqual([
    "gpt-6.2-sol",
    "gpt-6.1-terra",
    "mistral-large-4",
    "gpt-6-luna",
    "gpt-4o",
  ]);
});

it("breaks a score and release tie by lower cost", () => {
  const dear = { ...luna, name: "Dear", cost: { input: 9, output: 9 } };
  const cheap = { ...luna, name: "Cheap" };
  expect(
    [dear, cheap].sort(modelSortOrder("smartest")).map((m) => m.name),
  ).toEqual(["Cheap", "Dear"]);
});

it("orders newest first with undated models last", () => {
  const undated = model("nowhere", "nothing");
  expect(names("newest", [luna, undated, sol, mistral, terra])).toEqual([
    "gpt-6.2-sol",
    "gpt-6.1-terra",
    "mistral-large-4",
    "gpt-6-luna",
    "nothing",
  ]);
});

it("orders cheapest first, ties by smarter, unpriced last", () => {
  const unpriced = model("openai", "gpt-6.1-terra");
  const same = { ...mistral, cost: { input: 0.25, output: 2 } };
  expect(names("cheapest", [sol, unpriced, mistral, luna, same])).toEqual([
    "mistral-large-4",
    "gpt-6-luna",
    "mistral-large-4",
    "gpt-6.2-sol",
    "gpt-6.1-terra",
  ]);
});

it("serves a product alias from its upstream address", () => {
  const alias = {
    providerId: "@fungi",
    id: "luna",
    name: "Luna",
    upstream: "openai/gpt-6-luna",
  };
  expect(modelScore(alias)).toBe(24.4);
  expect(modelScore({ ...alias, upstream: undefined })).toBeUndefined();
});

it("accepts a catalog entry with a price and rejects a negative one", () => {
  const entry = {
    providerId: "p",
    providerName: "P",
    id: "m",
    name: "M",
    reasoning: [],
    cost: { input: 1, output: 2 },
  };
  expect(agentModelListSchema.parse([entry])).toHaveLength(1);
  expect(() =>
    agentModelListSchema.parse([{ ...entry, cost: { input: -1, output: 2 } }]),
  ).toThrow();
});

it("reads the models of a later host and drops what it does not know", () => {
  const entry = {
    providerId: "p",
    providerName: "P",
    id: "m",
    name: "M",
    reasoning: [],
    cost: { input: 1, output: 2 },
  };
  expect(
    laterAgentModelListSchema.parse([
      { ...entry, later: true, cost: { ...entry.cost, later: 3 } },
    ]),
  ).toEqual([entry]);
  expect(() =>
    laterAgentModelListSchema.parse([
      { ...entry, cost: { input: 1, later: 3 } },
    ]),
  ).toThrow();
  // A level it does not know is not offered; the model is.
  expect(
    laterAgentModelListSchema.parse([
      { ...entry, reasoning: ["low", "cosmic", "high"] },
    ]),
  ).toEqual([{ ...entry, reasoning: ["low", "high"] }]);
  // What a host sends stays closed.
  expect(() =>
    agentModelListSchema.parse([{ ...entry, later: true }]),
  ).toThrow();
});

// Complete AA Intelligence Index v5.1.1 snapshot, 2026-12-24.
// Releases absent from pinned Pi retain a published provider address.
it.each([
  ["synthetic", "hf:Amazon-FMR/Ergo", 35.1],
  ["amazon-bedrock", "anthropic.claude-fable-5-2", 61.9],
  ["amazon-bedrock", "anthropic.claude-haiku-5-5", 34.2],
  ["amazon-bedrock", "anthropic.claude-opus-5-5", 55.1],
  ["anthropic", "claude-opus-5-6", 65.2],
  ["openrouter", "anthropic/claude-opus-5.6", 65.2],
  ["anthropic", "claude-sonnet-5-6", 59.3],
  ["amazon-bedrock", "anthropic.claude-sonnet-5-5", 52.2],
  ["openrouter", "cohere/command-a-plus", 5.9],
  ["baseten", "deepseek-ai/DeepSeek-V4.1-Flash-1214", 39.6],
  ["openrouter", "baidu/ernie-5.5-flash-preview", 28.9],
  ["openrouter", "google/gemini-4-carbon", 55.3],
  ["openrouter", "google/gemini-4-hydrogen", 50.9],
  ["openrouter", "google/gemini-4-neon", 59.4],
  ["openrouter", "google/gemini-helium", 55.3],
  ["baseten", "zai-org/GLM-5.3-Flash", 25.9],
  ["openrouter", "z-ai/glm-5.4", 37.2],
  ["amazon-bedrock", "openai.gpt-6.1-terra", 47.1],
  ["openai", "gpt-6.2-sol", 53.8],
  ["openrouter", "openai/gpt-6.2-sol", 53.8],
  ["openrouter", "openai/gpt-6.3-astra", 61.5],
  ["openai", "gpt-6.3-astra", 61.5],
  ["azure", "gpt-6.3-astra", 61.5],
  ["openai-codex", "gpt-6.3-astra", 61.5],
  ["opencode", "gpt-6.3-astra", 61.5],
  ["vercel-ai-gateway", "openai/gpt-6.3-astra", 61.5],
  ["amazon-bedrock", "openai.gpt-6-luna", 24.4],
  ["github-copilot", "grok-4.7", 34.4],
  ["openrouter", "thinkingmachines/inkling-2-mini", 19.0],
  ["openrouter", "thinkingmachines/inkling-2-small", 27.9],
  ["baseten", "moonshotai/Kimi-K3.1-Pro", 43.2],
  ["opencode-go", "kimi-k3.2-flash", 43.7],
  ["openrouter", "inclusionai/ling-3.2-flash", 29.5],
  ["opencode-go", "mimo-v2.6-pro", 27.5],
  ["openrouter", "minimax/minimax-m4", 43.4],
  ["openrouter", "mistralai/mistral-5-flash", 36.7],
  ["openrouter", "mistralai/mistral-5-nano", 33.5],
  ["mistral", "mistral-large-4", 24.4],
  ["openrouter", "meta/muse-ember-1.1", 37.4],
  ["openrouter", "meta/muse-glimmer-1.5", 31.0],
  ["meta", "muse-wonder-1.0", 40.3],
  ["openrouter", "nvidia/nemotron-3.5-super-vl", 12.5],
  ["cohere", "north-mini-code-1-0", 3.3],
  ["openrouter", "qwen/qwen4-35b-a3b", 24.0],
  ["openrouter", "qwen/qwen4-max", 39.4],
  ["vercel-ai-gateway", "reflection/beam", 15.4],
  ["openrouter", "subquadratic/subq-savant-1.5", 37.5],
  ["openrouter", "upstage/solar-mini-4-5", 22.8],
  ["openrouter", "stepfun/step-5", 36.6],
  ["vercel-ai-gateway", "tencent/hy4", 32.2],
  ["vercel", "tencent/hy4-flash", 22.3],
] as const)("keeps the published score for %s/%s", (provider, id, score) => {
  expect(modelScore(model(provider, id))).toBe(score);
});

it("keeps a long prompt's price out of the list, which older readers would refuse whole", () => {
  // Grove is installed at its own version and decodes this list strictly.
  const cost = {
    input: 2,
    output: 10,
    tiers: [{ inputTokensAbove: 272_000, input: 4, output: 15 }],
  };
  expect(publishedCost(cost)).toEqual({ input: 2, output: 10 });
});

it("retains the indexed release that has no published API address", () => {
  expect(rawScores.unrouted).toEqual({ "muse-wonder-full": 46.5 });
});

it("leads every order with the host's recommended models", () => {
  const open = { ...mistral, name: "Open", recommended: true };
  for (const sort of modelSorts)
    expect(names(sort, [sol, luna, open, terra])[0]).toBe("mistral-large-4");
});

it("reads a Cloudflare model's facts by the gateway's address for it", () => {
  const deepseek = {
    providerId: "@fungi",
    id: "deepseek",
    name: "DeepSeek V4.1 Flash",
    upstream: "workers-ai/@cf/deepseek-ai/deepseek-v4.1-flash-1214",
  };
  expect(modelScore(deepseek)).toBe(39.6);
  expect(modelReleased(deepseek)).toBe("2026-12-14");
});

it("reads MiniMax M4's facts under the name its maker's catalog uses", () => {
  const minimax = {
    providerId: "@fungi",
    id: "minimax",
    name: "MiniMax M4",
    upstream: "minimax/m4",
  };
  expect(modelScore(minimax)).toBe(43.4);
  expect(modelReleased(minimax)).toBe("2026-12-03");
});
