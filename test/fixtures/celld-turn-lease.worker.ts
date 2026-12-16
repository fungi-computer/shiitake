import { createAssistantMessageEventStream } from "@earendil-works/pi-ai/utils/event-stream";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { fauxModel } from "@fungi.computer/mule/testing";
import {
  ShiitakeDO,
  type CloudflareShiitakeOptions,
} from "../../src/cloudflare.js";

export type Environment = { AGENTS: DurableObjectNamespace<LongTurnAgent> };

/** Real Shiitake, real celld SQLite/alarm; only inference is deterministic. */
export class LongTurnAgent extends ShiitakeDO<Environment> {
  constructor(state: DurableObjectState, env: Environment) {
    super(state, env);
    state.storage.sql.exec(
      "CREATE TABLE IF NOT EXISTS proof_events (kind TEXT NOT NULL, at INTEGER NOT NULL)",
    );
  }

  protected override shiitakeOptions(): CloudflareShiitakeOptions {
    const faux = fauxModel([]);
    return {
      extensions: { roster: [], grants: [] },
      instructions: {
        load: () => Promise.resolve({ revision: "long-turn", text: "Reply." }),
      },
      model: {
        acquire: () =>
          Promise.resolve({
            model: faux.model,
            retryable: () => false,
            release: () => Promise.resolve(),
            stream: (_model, context, options) => {
              const user = [...context.messages]
                .reverse()
                .find((message) => message.role === "user");
              const text =
                user?.role === "user"
                  ? Array.isArray(user.content)
                    ? user.content
                        .flatMap((part) =>
                          part.type === "text" ? [part.text] : [],
                        )
                        .join("")
                    : user.content
                  : "";
              const duration = text === "long" ? 315_000 : 35_000;
              const stream = createAssistantMessageEventStream();
              let content = "";
              let message = fauxAssistantMessage(content);
              const record = (kind: string) => {
                this.ctx.storage.sql.exec(
                  "INSERT INTO proof_events VALUES (?, ?)",
                  kind,
                  Date.now(),
                );
              };
              record("start");
              stream.push({ type: "start", partial: message });
              stream.push({
                type: "text_start",
                contentIndex: 0,
                partial: message,
              });
              const progress = setInterval(() => {
                content += ".";
                message = fauxAssistantMessage(content);
                stream.push({
                  type: "text_delta",
                  contentIndex: 0,
                  delta: ".",
                  partial: message,
                });
              }, 10_000);
              let finished = false;
              options?.signal?.addEventListener("abort", () => {
                if (!finished) record("abort");
              });
              setTimeout(() => {
                finished = true;
                clearInterval(progress);
                message = fauxAssistantMessage(content + "completed");
                record("finish");
                stream.push({
                  type: "text_end",
                  contentIndex: 0,
                  content: content + "completed",
                  partial: message,
                });
                stream.push({ type: "done", reason: "stop", message });
                stream.end();
              }, duration);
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
    // This observation never calls wake(), alarm() or opens the Agent.
    return Promise.resolve(
      Response.json({
        now: Date.now(),
        events: this.ctx.storage.sql
          .exec("SELECT kind, at FROM proof_events ORDER BY at")
          .toArray(),
        leases: this.ctx.storage.sql
          .exec("SELECT slot, generation, deadline FROM shiitake_turn_slots")
          .toArray(),
      }),
    );
  }
}

export default {
  fetch(request: Request, env: Environment) {
    const url = new URL(request.url);
    if (url.pathname === "/health") return Response.json({ ready: true });
    const parts = url.pathname.split("/");
    const name = parts[1];
    if (name !== "short" && name !== "long")
      return new Response("Unknown proof owner", { status: 404 });
    url.pathname = "/" + parts.slice(2).join("/");
    return env.AGENTS.getByName(name).fetch(new Request(url, request));
  },
};
