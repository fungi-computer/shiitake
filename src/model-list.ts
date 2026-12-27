import releases from "./model-releases.json" with { type: "json" };
import rawScores from "./model-scores.json" with { type: "json" };
import rawTiers from "./model-tiers.json" with { type: "json" };
import { z } from "zod";
import { reasoningLevels as modelReasoningLevels } from "@fungi.computer/session-wire/model-preference";

/** Secret-free Agent catalog projection. A host owns availability and selection. */
const costSchema = z.strictObject({
  input: z.number().min(0).max(100_000),
  output: z.number().min(0).max(100_000),
});
const entrySchema = z.strictObject({
  providerId: z.string().min(1).max(256),
  providerName: z.string().min(1).max(256),
  id: z.string().min(1).max(256),
  name: z.string().min(1).max(256),
  reasoning: z.array(z.enum(modelReasoningLevels)).max(6).readonly(),
  /** USD per million tokens; absent when the host publishes no price. */
  cost: costSchema.optional(),
  /** `provider/model` the entry is served from, when `id` is a product alias. */
  upstream: z.string().min(3).max(512).optional(),
  /** The maker publishes the weights. */
  open: z.boolean().optional(),
  /** The host puts it first in every order. */
  recommended: z.boolean().optional(),
});
export const agentModelListSchema = z.array(entrySchema).max(1024).readonly();

export type AgentModelList = z.output<typeof agentModelListSchema>;

const isReasoningLevel = (
  level: string,
): level is (typeof modelReasoningLevels)[number] =>
  modelReasoningLevels.some((known) => known === level);
/**
 * The same list as an App reads it from a host of a later release. A field or a
 * reasoning level it does not know is left out, and every model stays.
 */
export const laterAgentModelListSchema = z
  .array(
    z.object({
      ...entrySchema.shape,
      reasoning: z
        .array(z.string().max(256))
        .max(64)
        .transform((levels) => levels.filter(isReasoningLevel))
        .readonly(),
      cost: z.object(costSchema.shape).optional(),
    }),
  )
  .max(1024)
  .readonly();

/** Product order for providers without usage history. */
export const popularProviderIds: readonly string[] = Object.freeze([
  "fungi",
  "openai",
  "anthropic",
  "google",
  "github-copilot",
  "xai",
  "deepseek",
  "kimi-coding",
  "openrouter",
]);

/** A catalog entry with its stable identity and display label. */
export type NamedChoice = Readonly<{ id: string; name: string }>;

/** Signed-in providers first. Within each group, known providers precede the alphabetical tail. */
export function providerOrder(
  signedIn: ReadonlySet<string>,
  popular = popularProviderIds,
) {
  const ranks = new Map(popular.map((id, index) => [id, index]));
  const rank = (id: string) =>
    ranks.get(id === "@fungi" ? "fungi" : id) ?? popular.length;
  return (a: NamedChoice, b: NamedChoice) =>
    Number(signedIn.has(b.id)) - Number(signedIn.has(a.id)) ||
    rank(a.id) - rank(b.id) ||
    a.name.localeCompare(b.name) ||
    a.id.localeCompare(b.id);
}

// Pi 1.11.0 omits release dates. On catalog updates, intersect its chat IDs
// with https://models.dev/api.json by provider and exact ID, retaining only
// full ISO release_date values. Snapshot 2026-12-24. Never infer from names.
// Leave out `-healthcare` variants: a date would put them above their provider's
// general models in the picker.
const dates = new Map(
  Object.entries(releases).map(([provider, models]) => [
    provider,
    new Map(Object.entries<string>(models)),
  ]),
);
function release(provider: string, id: string) {
  return lookup(dates, provider, id) ?? "";
}

/**
 * Public benchmark scores, stored with their source and as-of date. Refresh by
 * reading each model's highest-effort Intelligence Index from
 * https://artificialanalysis.ai/leaderboards/models and joining it to the
 * pinned Pi catalog by exact models.dev model name, as for release dates.
 * Retain every scored release, recording any with no catalog address as
 * unrouted. A superseded release the leaderboard hides keeps the score its
 * own page there shows for the current version. N/A means no brain; never mix scores
 * from an older index version into this scale.
 */
const scoreTable = z
  .strictObject({
    source: z.string().min(1),
    asOf: z.iso.date(),
    /** Published releases with no API/catalog address yet. */
    unrouted: z.record(z.string(), z.number().min(0).max(100)),
    scores: z.record(
      z.string(),
      z.record(z.string(), z.number().min(0).max(100)),
    ),
  })
  .parse(rawScores);
const scores = new Map(
  Object.entries(scoreTable.scores).map(([provider, models]) => [
    provider,
    new Map(Object.entries(models)),
  ]),
);
/** Where the scores come from and when they were read. */
export const modelScoreSource = Object.freeze({
  source: scoreTable.source,
  asOf: scoreTable.asOf,
});

function lookup<T>(
  table: ReadonlyMap<string, ReadonlyMap<string, T>>,
  provider: string,
  id: string,
): T | undefined {
  if (provider === "@fungi" || provider === "fungi") {
    const slash = id.indexOf("/");
    if (slash > 0)
      return table.get(id.slice(0, slash))?.get(id.slice(slash + 1));
  }
  return table.get(provider)?.get(id);
}

/**
 * Levels we name ourselves, by provider and exact model ID. The index cannot
 * give them: it ranks some giga models above the ultra giga ones, and lists no
 * score for others. Add each new Fable, Astra, Sol, Kimi K3 and Opus 5 address.
 */
const tiers = new Map(
  Object.entries(
    z
      .record(
        z.string(),
        z.record(z.string(), z.enum(["light", "giga", "ultra"])),
      )
      .parse(rawTiers),
  ).map(([provider, models]) => [provider, new Map(Object.entries(models))]),
);
const namedLevels = { light: 1, giga: 3, ultra: 4 } as const;

/** A catalog entry with its identity and the optional facts a sort reads. */
export type RankedModel = Readonly<{
  providerId: string;
  id: string;
  name: string;
  cost?: Readonly<{ input: number; output: number }> | undefined;
  upstream?: string | undefined;
  recommended?: boolean | undefined;
}>;

function address(
  model: Pick<RankedModel, "providerId" | "id" | "upstream">,
): [string, string] {
  const slash = model.upstream?.indexOf("/") ?? -1;
  if (model.upstream === undefined || slash <= 0)
    return [model.providerId, model.id];
  // AI Gateway's names for some models are not Pi's.
  if (model.upstream === "minimax/m4") return ["minimax", "MiniMax-M4"];
  const provider = model.upstream.slice(0, slash);
  return [
    provider === "workers-ai" ? "cloudflare-workers-ai" : provider,
    model.upstream.slice(slash + 1),
  ];
}

/** Published benchmark score, or undefined when the index does not list the model. */
export function modelScore(model: RankedModel): number | undefined {
  return lookup(scores, ...address(model));
}

/** Full ISO release date, or "" when none is published. */
export function modelReleased(model: RankedModel): string {
  return release(...address(model));
}

/** A published price, or undefined: a zero price means the catalog has none. */
export function publishedCost(cost: {
  input: number;
  output: number;
}): { input: number; output: number } | undefined {
  return cost.input === 0 && cost.output === 0
    ? undefined
    : { input: cost.input, output: cost.output };
}

/** The typical job the cost level prices: 800k tokens in, 200k out. */
export const typicalJob = Object.freeze({
  inputTokens: 800_000,
  outputTokens: 200_000,
});

/** USD for the typical job, or undefined when no price is published. */
export function jobCost(model: RankedModel): number | undefined {
  if (model.cost === undefined) return undefined;
  return (
    (model.cost.input * typicalJob.inputTokens +
      model.cost.output * typicalJob.outputTokens) /
    1_000_000
  );
}

/** Cost levels: 1 is the least, 3 the most. */
export type CostLevel = 1 | 2 | 3;

/** Typical-job cost bands in USD: under $1, $1 up to $5, $5 or more. */
export function costLevel(usd: number | undefined): CostLevel | undefined {
  if (usd === undefined) return undefined;
  return usd < 1 ? 1 : usd < 5 ? 2 : 3;
}

/** The brain a model wears: Light, Full, Giga or Ultra giga. */
export type BrainLevel = 1 | 2 | 3 | 4;

/** The name of each brain, for hover and screen readers. */
export const brainNames = Object.freeze({
  1: "Light brain",
  2: "Full brain",
  3: "Giga brain",
  4: "Ultra giga brain",
}) satisfies Readonly<Record<BrainLevel, string>>;

/**
 * A named level first; otherwise the Intelligence Index band: under 24.4
 * (GPT-6 Luna) light, under 43 full, then giga. A score never gives ultra giga,
 * and a model with neither a name nor a score has no brain.
 */
export function brainLevel(
  model: Pick<RankedModel, "providerId" | "id" | "upstream">,
): BrainLevel | undefined {
  const [provider, id] = address(model);
  const named = lookup(tiers, provider, id);
  if (named !== undefined) return namedLevels[named];
  const value = lookup(scores, provider, id);
  if (value === undefined) return undefined;
  return value < 24.4 ? 1 : value < 43 ? 2 : 3;
}

/** The orders the model picker offers. */
export const modelSorts = ["smartest", "newest", "cheapest"] as const;
export type ModelSort = (typeof modelSorts)[number];

/** Orders two catalog entries; negative puts the first first. */
export type ModelComparator = (a: RankedModel, b: RankedModel) => number;
// Unknown values sort after known ones.
const unknownLast = (a: number | undefined, b: number | undefined) =>
  Number(a === undefined) - Number(b === undefined);
const higherFirst = (a: number | undefined, b: number | undefined) =>
  unknownLast(a, b) || (b ?? 0) - (a ?? 0);
const smarter: ModelComparator = (a, b) =>
  higherFirst(brainLevel(a), brainLevel(b)) ||
  higherFirst(modelScore(a), modelScore(b));
const cheaper: ModelComparator = (a, b) => {
  const [x, y] = [jobCost(a), jobCost(b)];
  return unknownLast(x, y) || (x ?? 0) - (y ?? 0);
};
const newer: ModelComparator = (a, b) => {
  const [x, y] = [modelReleased(a), modelReleased(b)];
  return Number(x === "") - Number(y === "") || y.localeCompare(x);
};
const chains = {
  smartest: [smarter, newer, cheaper],
  newest: [newer, smarter, cheaper],
  cheapest: [cheaper, smarter, newer],
} satisfies Record<ModelSort, readonly ModelComparator[]>;

/**
 * Compare two models for a sort. Smartest: brain level, then score, then newer,
 * then cheaper. Newest: release date, then smartest, then cheaper. Cheapest:
 * typical-job cost, then smartest, then newer. Recommended models lead each
 * of them. Names and IDs make the order total.
 */
export function modelSortOrder(sort: ModelSort): ModelComparator {
  const chain = chains[sort];
  return (a, b) => {
    const lead =
      Number(b.recommended === true) - Number(a.recommended === true);
    if (lead !== 0) return lead;
    for (const compare of chain) {
      const result = compare(a, b);
      if (result !== 0) return result;
    }
    return a.name.localeCompare(b.name) || a.id.localeCompare(b.id);
  };
}

/** In one provider, newest first, with undated choices last. */
export function modelOrder(provider: string) {
  return (a: NamedChoice, b: NamedChoice) =>
    release(provider, b.id).localeCompare(release(provider, a.id)) ||
    a.name.localeCompare(b.name) ||
    a.id.localeCompare(b.id);
}
