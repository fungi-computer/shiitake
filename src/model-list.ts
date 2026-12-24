import releases from "./model-releases.json" with { type: "json" };
import rawScores from "./model-scores.json" with { type: "json" };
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
  if (provider === "@fungi" || provider === "fungi") {
    const slash = id.indexOf("/");
    if (slash > 0)
      return dates.get(id.slice(0, slash))?.get(id.slice(slash + 1)) ?? "";
  }
  return dates.get(provider)?.get(id) ?? "";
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

function score(provider: string, id: string): number | undefined {
  if (provider === "@fungi" || provider === "fungi") {
    const slash = id.indexOf("/");
    if (slash > 0)
      return scores.get(id.slice(0, slash))?.get(id.slice(slash + 1));
  }
  return scores.get(provider)?.get(id);
}

/** A catalog entry with its identity and the optional facts a sort reads. */
export type RankedModel = Readonly<{
  providerId: string;
  id: string;
  name: string;
  cost?: Readonly<{ input: number; output: number }> | undefined;
  upstream?: string | undefined;
}>;

function address(model: RankedModel): [string, string] {
  const slash = model.upstream?.indexOf("/") ?? -1;
  return model.upstream !== undefined && slash > 0
    ? [model.upstream.slice(0, slash), model.upstream.slice(slash + 1)]
    : [model.providerId, model.id];
}

/** Published benchmark score, or undefined when the index does not list the model. */
export function modelScore(model: RankedModel): number | undefined {
  return score(...address(model));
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

/** Mark levels: 1 is the least cost or smarts, 3 the most. */
export type MarkLevel = 1 | 2 | 3;

/** Typical-job cost bands in USD: under $1, $1 up to $5, $5 or more. */
export function costLevel(usd: number | undefined): MarkLevel | undefined {
  if (usd === undefined) return undefined;
  return usd < 1 ? 1 : usd < 5 ? 2 : 3;
}

/** Intelligence Index bands: under 30, 30 up to 45, 45 or more. */
export function smartsLevel(value: number | undefined): MarkLevel | undefined {
  if (value === undefined) return undefined;
  return value < 30 ? 1 : value < 45 ? 2 : 3;
}

/** The orders the model picker offers. */
export const modelSorts = ["smartest", "newest", "cheapest"] as const;
export type ModelSort = (typeof modelSorts)[number];

/** Orders two catalog entries; negative puts the first first. */
export type ModelComparator = (a: RankedModel, b: RankedModel) => number;
// Unknown values sort after known ones.
const unknownLast = (a: number | undefined, b: number | undefined) =>
  Number(a === undefined) - Number(b === undefined);
const smarter: ModelComparator = (a, b) => {
  const [x, y] = [modelScore(a), modelScore(b)];
  return unknownLast(x, y) || (y ?? 0) - (x ?? 0);
};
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
 * Compare two models for a sort. Smartest: score, then newer, then cheaper.
 * Newest: release date, then score, then cheaper. Cheapest: typical-job cost,
 * then score, then newer. Names and IDs make the order total.
 */
export function modelSortOrder(sort: ModelSort): ModelComparator {
  const chain = chains[sort];
  return (a, b) => {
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
