import * as Schema from "effect/Schema";

/** Host-attested source of a non-extension input; never inferred from author metadata. */
export const InputSourceSchema = Schema.Literals([
  "person",
  "app",
  "agent",
  "host",
]);
/** One host-attested input source; unclassified inputs are not person-typed. */
export type InputSource = Schema.Schema.Type<typeof InputSourceSchema>;
