import { createAssistantMessageEventStream } from "@earendil-works/pi-ai/utils/event-stream";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { fauxModel } from "@fungi.computer/mule/testing";
import {
  ShiitakeDO,
  type CloudflareShiitakeOptions,
} from "../../src/cloudflare.js";

export type Environment = { AGENTS: DurableObjectNamespace<HalfEmojiAgent> };

/** The first half of the mushroom emoji, as text cut in its middle leaves it. */
const half = "\ud83c";

/** Real Shiitake over native storage; only inference is deterministic. */
export class HalfEmojiAgent extends ShiitakeDO<Environment> {
  protected override shiitakeOptions(): CloudflareShiitakeOptions {
    const faux = fauxModel([]);
    // The object's name picks the answer: a reply that ends in half an emoji,
    // or a refusal whose reason is cut at one of two neighbouring places, so
    // one of the two is cut inside an emoji whatever stands before it.
    const name = this.ctx.id.name;
    return {
      extensions: { roster: [], grants: [] },
      instructions: {
        load: () => Promise.resolve({ revision: "half-emoji", text: "Reply." }),
      },
      model: {
        acquire: () =>
          Promise.resolve({
            model: faux.model,
            retryable: () => false,
            failureReason: () =>
              `${name === "even" ? "" : "x"}${"🍄".repeat(300)}`,
            release: () => Promise.resolve(),
            stream: () => {
              const stream = createAssistantMessageEventStream();
              const message =
                name === "reply"
                  ? fauxAssistantMessage(`cut ${half}`)
                  : fauxAssistantMessage("", {
                      stopReason: "error",
                      errorMessage: "refused",
                    });
              stream.push({ type: "start", partial: message });
              if (message.stopReason === "error")
                stream.push({ type: "error", reason: "error", error: message });
              else stream.push({ type: "done", reason: "stop", message });
              stream.end();
              return stream;
            },
          }),
      },
    };
  }

  protected override hostFetch(
    request: Request,
  ): Promise<Response> | undefined {
    if (new URL(request.url).pathname !== "/__proof") return undefined;
    // This observation never opens the Agent.
    return Promise.resolve(
      Response.json({
        titles: this.ctx.storage.sql
          .exec("SELECT title FROM session_inbox")
          .toArray(),
        jobs: this.ctx.storage.sql
          .exec("SELECT state, outcome, failure_reason FROM watchdog_jobs")
          .toArray(),
      }),
    );
  }
}

export default {
  fetch(request: Request, env: Environment) {
    const url = new URL(request.url);
    if (url.pathname === "/health") return Response.json({ ready: true });
    const [, name = "", ...rest] = url.pathname.split("/");
    if (!["reply", "even", "odd"].includes(name))
      return new Response("Unknown proof owner", { status: 404 });
    url.pathname = `/${rest.join("/")}`;
    return env.AGENTS.getByName(name).fetch(new Request(url, request));
  },
};
