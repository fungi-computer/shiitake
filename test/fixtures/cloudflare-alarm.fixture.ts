import { deliverCloudflareAlarms } from "../../src/testing.js";
import type {
  CloudflareShiitake,
  CloudflareShiitakeState,
  CloudflareShiitakeOptions,
} from "../../src/cloudflare.js";

/** Deliver due alarms over real SQLite; native alarm/restart laws use workerd. */
export function alarmDrivenShiitake(
  open: (
    state: CloudflareShiitakeState,
    options: CloudflareShiitakeOptions,
  ) => Promise<CloudflareShiitake>,
) {
  return async (
    state: CloudflareShiitakeState,
    options: CloudflareShiitakeOptions,
  ) => {
    const agent = await open(state, options);
    const stop = deliverCloudflareAlarms(state, () => agent.alarm());
    return {
      ...agent,
      close: async () => {
        stop();
        await agent.close();
      },
    };
  };
}
