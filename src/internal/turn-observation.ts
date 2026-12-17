import type { MuleEvent } from "@fungi.computer/mule";

/** Content-free lifecycle facts; hosts add their own Team and Agent scope. */
export type TurnPhase = Readonly<{
  sessionId: string;
  workId: string;
  phase:
    | "start"
    | "model_request"
    | "first_event"
    | "retry"
    | "compaction_start"
    | "compaction_end"
    | "tool_call"
    | "settle";
  attempt?: number;
  outcome?: string;
  toolCallId?: string;
  tool?: string;
}>;

/** Synchronous observation only: the host must not start or retain request I/O. */
export type TurnObserver = (event: TurnPhase) => void;

/** Map the execution owner's events without prompts, arguments or model output. */
export function muleTurnPhase(
  event: MuleEvent,
): Pick<TurnPhase, "phase" | "attempt" | "toolCallId" | "tool"> | undefined {
  switch (event.type) {
    case "model_request":
      return { phase: "model_request", attempt: event.attempt };
    case "model_first_event":
      return { phase: "first_event", attempt: event.attempt };
    case "tool_execution_start":
      return {
        phase: "tool_call",
        toolCallId: event.call.id,
        tool: event.call.name,
      };
    default:
      return undefined;
  }
}
