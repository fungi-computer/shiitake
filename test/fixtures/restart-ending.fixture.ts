import { signalSelf } from "../../../../tooling/proof-runner/process-group.mjs";
import { appendFileSync } from "node:fs";
import { fauxModel } from "@fungi.computer/mule/testing";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { ShiitakeError } from "@fungi.computer/session-wire/errors";
import { Shiitake } from "../../src/index.js";
import { isSummaryRequest } from "./summary-request.js";
import {
  compatibilityRunDependencies,
  createCompatibilityRuntimeHost,
  createNativeSqliteOwnerFixture,
} from "./native-sqlite-owner.fixture.js";

// One turn, stopped after its ending is stored and before its work settles.
// `crash-*` names how the turn ends and where it stops; `finish-*` whether the
// restarted host has a model, or gets another message. Every model and
// instruction request is noted in a side file.
const [databasePath, requested] = process.argv.slice(2);
// `*-tight`: one answer fills the window, so a summary of the question before
// it is too small to help.
const tight = requested?.endsWith("-tight") === true;
const mode = requested?.replace(/-tight$/u, "");
if (databasePath === undefined) throw new Error("Database path required");
const fixture = createNativeSqliteOwnerFixture(databasePath);
const crashing = mode?.startsWith("crash-") === true;
// A long question and answer: after its ending, the same work also shortens
// the chat, and the summary of the question makes it short enough.
const later = [
  "finish-next",
  "finish-switched",
  "finish-compact",
  "finish-compact-asked",
  "stop-compact-asked",
].includes(mode ?? "");
const long = mode?.startsWith("crash-summary-") === true;
const shortChat = !long && !later && !tight;
const count = (what: string) => {
  appendFileSync(databasePath + ".calls", what + "\n");
};
const stopHere = (checkpoint: string) => {
  process.send?.(checkpoint);
  signalSelf("SIGSTOP");
};
const store = {
  ...fixture.owner,
  transactionSync: <A>(operation: () => A): A => {
    const value = fixture.owner.transactionSync(operation);
    const reached = (type: string) =>
      fixture.owner.sql
        .exec("SELECT 1 AS one FROM session_entries WHERE type=?", type)
        .toArray().length > 0;
    if (crashing && !long && reached("run_terminal")) stopHere("ending-stored");
    if (mode === "crash-summary-saved" && reached("compaction_checkpoint"))
      stopHere("summary-saved");
    return value;
  },
};
const runtime = createCompatibilityRuntimeHost();
const dependencies = compatibilityRunDependencies();
const faux = fauxModel(
  [],
  shortChat
    ? undefined
    : {
        models: [
          {
            id: "faux-1",
            contextWindow: tight ? 30_000 : 56_000,
            maxTokens: 100_000,
          },
        ],
        tokenSize: { min: 100, max: 100 },
      },
);
const answer = fauxAssistantMessage(
  long ? "x".repeat(tight ? 100_000 : 84_000) : "answered",
);
const reply: Parameters<typeof faux.setResponses>[0][number] = (context) => {
  const summary = isSummaryRequest(context);
  count(summary ? "summary" : "answer");
  if (
    summary &&
    (mode === "crash-summary-open" || mode === "stop-compact-asked")
  )
    stopHere("summary-open");
  if (summary) return fauxAssistantMessage("the kept summary");
  if (later)
    count(
      JSON.stringify(context.messages).includes("the kept summary")
        ? "with-summary"
        : "without-summary",
    );
  return mode === "crash-failed"
    ? fauxAssistantMessage("broken off", {
        stopReason: "error",
        errorMessage: "400 Bad Request",
      })
    : answer;
};
faux.setResponses([reply, reply, reply]);
const agent = await Shiitake.make({
  ...dependencies,
  store,
  runtime: runtime.runtime,
  observeTurn: (event) => {
    if (event.phase === "settle")
      appendFileSync(databasePath + ".settle", JSON.stringify(event));
  },
  instructions: {
    load: () => {
      count("instructions");
      return dependencies.instructions.load();
    },
  },
  model: {
    acquire: async ({ preference }) => {
      const modelId = preference?.modelId ?? "faux-1";
      count(mode === "finish-switched" ? `acquire ${modelId}` : "acquire");
      if (mode === "finish-without-model")
        throw new ShiitakeError("model", "rejected", "No signed-in model");
      return {
        ...(await dependencies.model.acquire()),
        model: { ...faux.model, id: modelId },
        stream: faux.stream,
      };
    },
  },
});
const session = agent.session("restart");
const prompt = (requestId: string, text: string) =>
  session.command({ type: "prompt", delivery: "followUp", requestId, text });
if (crashing) {
  await prompt(
    "first",
    long && !tight ? "q".repeat(80_000) : "Finish before the restart",
  );
  if (mode === "crash-queued") await prompt("second", "Then this");
  if (mode === "crash-beside")
    await agent.session("damaged").command({
      type: "prompt",
      delivery: "followUp",
      requestId: "beside",
      text: "In another chat",
    });
}
const drain = async () => {
  while (runtime.snapshot().state === "pending") await runtime.runNext();
};
await drain();
if (mode === "finish-switched")
  await session.modelPreference.set({
    providerId: faux.model.provider,
    modelId: "faux-2",
  });
if (mode?.includes("-compact"))
  await session.command({
    type: "compact",
    requestId: "compact",
    ...(mode.endsWith("-asked") && { instructions: "Only the names" }),
  });
else if (later) await prompt("next", "One more thing");
if (later) await drain();
const snapshot = await session.read();
// Leave only once the whole Session has been sent.
await new Promise((sent) => process.send?.(snapshot, sent));
await agent.close();
fixture.close();
process.disconnect();
