import { expect, it } from "vitest";

import { asksReader } from "../src/internal/woodstock/index.js";

it.each([
  ["Here it is. Is this just for fun?", true],
  ["Here it is: “The socks? No idea.” Is this just for fun?", true],
  ["Which one?\n\nTake your time.", true],
  ["これは家族用ですか？", true],
  ["هل هذا للعائلة؟", true],
  ["Here it is: “The socks? No idea.”", false],
  ['I called it "Who, me?".', false],
  ["It is at https://example.com/?a=1.", false],
  ["Run `ls ?.md` for the list.", false],
  ["That's all, thanks.", false],
  ["", false],
])("reads whether %j asks the reader something", (reply, asks) => {
  expect(asksReader(reply)).toBe(asks);
});
