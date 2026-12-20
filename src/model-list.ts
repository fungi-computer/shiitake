import releases from "./model-releases.json" with { type: "json" };
import { z } from "zod";
import { reasoningLevels as modelReasoningLevels } from "@fungi.computer/session-wire/model-preference";

/** Secret-free Agent catalog projection. A host owns availability and selection. */
export const agentModelListSchema = z
  .array(
    z.strictObject({
      providerId: z.string().min(1).max(256),
      providerName: z.string().min(1).max(256),
      id: z.string().min(1).max(256),
      name: z.string().min(1).max(256),
      reasoning: z.array(z.enum(modelReasoningLevels)).max(6).readonly(),
    }),
  )
  .max(1024)
  .readonly();

export type AgentModelList = z.output<typeof agentModelListSchema>;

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

// Pi 1.10.0 omits release dates. On catalog updates, intersect its chat IDs
// with https://models.dev/api.json by provider and exact ID, retaining only
// full ISO release_date values. Snapshot 2026-12-19. Never infer from names.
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

/** In one provider, keep the selected model first and put undated choices last. */
export function modelOrder(provider: string, selected?: string) {
  return (a: NamedChoice, b: NamedChoice) =>
    Number(b.id === selected) - Number(a.id === selected) ||
    release(provider, b.id).localeCompare(release(provider, a.id)) ||
    a.name.localeCompare(b.name) ||
    a.id.localeCompare(b.id);
}
