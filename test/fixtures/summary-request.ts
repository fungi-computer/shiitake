import { getSystemMessageText, type Context } from "@earendil-works/pi-ai";
import { SUMMARIZATION_SYSTEM_PROMPT } from "../../src/internal/compaction/utils.js";

/** Whether this provider request asks for a summary and not for an answer. */
export function isSummaryRequest(context: Context): boolean {
  const first = context.messages[0];
  return (
    first?.role === "system" &&
    getSystemMessageText(first) === SUMMARIZATION_SYSTEM_PROMPT
  );
}
