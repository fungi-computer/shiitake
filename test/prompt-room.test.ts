import { expect, it } from "vitest";
import { fitPromptSections } from "../src/internal/prompt-room.js";

const section = (name: string, size: number, short?: number) => {
  const plain = { name, text: "x".repeat(size) };
  return short === undefined ? plain : { ...plain, short: "s".repeat(short) };
};
const sizes = (result: ReturnType<typeof fitPromptSections>) =>
  result.sections.map(({ text }) => text.length);

it("leaves sections that fit as they are, and drops the unused short text", () => {
  const result = fitPromptSections(
    [section("a", 60, 10), section("b", 40)],
    100,
  );
  expect(result).toEqual({
    sections: [section("a", 60), section("b", 40)],
    shortened: [],
  });
});

it("shortens from the end, and only as much as needed", () => {
  const list = ["a", "b", "c"].map((name) => section(name, 400, 100));
  const result = fitPromptSections([...list, section("home", 300)], 1_200);
  expect(sizes(result)).toEqual([400, 400, 100, 300]);
  expect(result.shortened).toEqual(["c"]);
});

it("leaves out whole sections last, those with a short text first", () => {
  const all = [section("home", 500), section("list", 500, 400)];
  const some = fitPromptSections(all, 600);
  expect(some.sections[0]?.text).toHaveLength(500);
  expect(some.sections[1]?.text).toMatch(/^\[Left out/u);
  const none = fitPromptSections(all, 200);
  for (const { text } of none.sections) expect(text).toMatch(/^\[Left out/u);
  expect(none.shortened).toEqual(["list", "home"]);
});

it("counts bytes, not letters", () => {
  const result = fitPromptSections(
    [{ name: "a", text: "\u20ac".repeat(100), short: "short" }],
    200,
  );
  expect(result.sections[0]?.text).toBe("short");
});
