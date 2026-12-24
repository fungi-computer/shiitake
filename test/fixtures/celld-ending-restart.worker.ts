import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { fauxModel } from "@fungi.computer/mule/testing";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import { isSummaryRequest } from "./summary-request.js";
import {
  ShiitakeDO,
  type CloudflareShiitakeOptions,
} from "../../src/cloudflare.js";

export type Environment = { AGENTS: DurableObjectNamespace<EndingAgent> };

/**
 * Real Shiitake on real celld storage and alarms. The long answer's own work
 * then asks for a summary that never arrives, so the turn stays ended and
 * unsettled until the node is killed. The model is gone after that.
 */
export class EndingAgent extends ShiitakeDO<Environment> {
  constructor(state: DurableObjectState, env: Environment) {
    super(state, env);
    state.storage.sql.exec(
      "CREATE TABLE IF NOT EXISTS proof_calls (kind TEXT NOT NULL)",
    );
  }

  #calls() {
    return this.ctx.storage.sql
      .exec<{ kind: string }>("SELECT kind FROM proof_calls ORDER BY rowid")
      .toArray()
      .map(({ kind }) => kind);
  }

  protected override shiitakeOptions(): CloudflareShiitakeOptions {
    const faux = fauxModel([], {
      models: [{ id: "faux-1", contextWindow: 30_000, maxTokens: 100_000 }],
      tokenSize: { min: 1_000, max: 1_000 },
    });
    faux.setResponses([fauxAssistantMessage("x".repeat(100_000))]);
    const note = (kind: string) => {
      this.ctx.storage.sql.exec("INSERT INTO proof_calls VALUES (?)", kind);
    };
    return {
      extensions: { roster: [], grants: [] },
      instructions: {
        load: () => Promise.resolve({ revision: "ending", text: "Reply." }),
      },
      model: {
        acquire: () => {
          const gone = this.#calls().includes("summary");
          note("acquire");
          if (gone)
            return Promise.reject(
              new ShiitakeError("model", "rejected", "No signed-in model"),
            );
          return Promise.resolve({
            model: faux.model,
            retryable: () => false,
            release: () => Promise.resolve(),
            stream: (model, context, options) => {
              const summary = isSummaryRequest(context);
              note(summary ? "summary" : "answer");
              return summary
                ? new Promise<never>(() => undefined)
                : faux.stream(model, context, options);
            },
          });
        },
      },
    };
  }

  protected override hostFetch(
    request: Request,
  ): Promise<Response> | undefined {
    if (new URL(request.url).pathname !== "/__proof") return undefined;
    // This observation never calls wake(), alarm() or opens the Agent.
    const { sql } = this.ctx.storage;
    return Promise.resolve(
      Response.json({
        calls: this.#calls(),
        endings: sql
          .exec(
            "SELECT json_extract(data_json,'$.outcome') AS outcome FROM session_entries WHERE type IN ('run_terminal','work_terminal') ORDER BY sequence",
          )
          .toArray()
          .map(({ outcome }) => outcome),
        jobs: sql
          .exec(
            "SELECT state, outcome, failure_reason AS reason FROM watchdog_jobs",
          )
          .toArray(),
      }),
    );
  }
}

export default {
  fetch(request: Request, env: Environment) {
    if (new URL(request.url).pathname === "/health")
      return Response.json({ ready: true });
    return env.AGENTS.getByName("ending").fetch(request);
  },
};
