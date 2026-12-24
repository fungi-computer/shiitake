import type { PromptSectionV0 } from "../extensions.js";

/** Most bytes the sections of all extensions may add to one model request. */
const extensionPromptBytes = 65_536;
const leftOut = "[Left out: the text of all extensions together is too long.]";
const encoder = new TextEncoder();
const bytes = (text: string) => encoder.encode(text).byteLength;

/** The sections as the model gets them, and the names of those cut down. */
export type FittedPrompt = Readonly<{
  sections: readonly Readonly<{ name: string; text: string }>[];
  shortened: readonly string[];
}>;

/**
 * Make the sections fit one model request. First sections with a `short` text
 * use it, the last one first; only then are whole sections left out, again
 * those with a `short` text and the last one first. Text that is too long
 * together is nobody's defect, so it never fails a run.
 */
export function fitPromptSections(
  sections: readonly PromptSectionV0[],
  room = extensionPromptBytes,
): FittedPrompt {
  const fitted = sections.map(({ name, text }) => ({ name, text }));
  let total = fitted.reduce((size, { text }) => size + bytes(text), 0);
  const shortened = new Set<string>();
  const replace = (index: number, text: string) => {
    const section = fitted[index];
    if (section === undefined || total <= room) return;
    const saved = bytes(section.text) - bytes(text);
    if (saved <= 0) return;
    section.text = text;
    total -= saved;
    shortened.add(section.name);
  };
  const last = sections.map((section, index) => ({ section, index })).reverse();
  const flexible = last.filter(({ section }) => section.short !== undefined);
  for (const { section, index } of flexible)
    replace(index, section.short ?? section.text);
  for (const { index } of flexible) replace(index, leftOut);
  for (const { index } of last) replace(index, leftOut);
  return { sections: fitted, shortened: [...shortened] };
}
