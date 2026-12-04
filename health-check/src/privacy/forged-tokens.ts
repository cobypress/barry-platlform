import { tokenSource } from "./pseudonymiser.ts";

// A token typed into the org (DECISIONS.md 915). The documents turn every
// [[user:U0003]] back into the person's name, so a stage, a field label or a
// record's name holding that text printed another user's real name wherever the
// org's words are quoted: the full report, the action lists, tickets.csv.
// Once the org's words and the engine's tokens share a sentence nothing can
// tell them apart, so the org's text is changed where it enters the run, as each
// read's output is kept: a token's shape gets a space inside each bracket pair,
// "[ [user:U0003] ]". It still reads as what the admin typed, and no step that
// turns a token into a name or plain words matches it. The engine's own tokens
// are written later, by the pseudonymiser, and are untouched.

const FORGED = new RegExp(tokenSource(), "g");

/** A token's shape in org text, made plain text. Anything else is returned as it was. */
export const defuseText = (text: string): string => (text.includes("[[") ? text.replace(FORGED, (t) => `[ [${t.slice(2, -2)}] ]`) : text);

/**
 * defuseText over every string in a read's output, in place, as
 * shareRepeatedValues walks it, keys too, since a read can key its rows by a
 * label. Frozen parts are left, as they are there.
 */
export function defuseTokens<T>(value: T): T {
  const walk = (v: unknown): unknown => {
    if (typeof v === "string") return defuseText(v);
    if (Array.isArray(v)) {
      for (let i = 0; i < v.length; i++) v[i] = walk(v[i]);
    } else if (v !== null && typeof v === "object" && !Object.isFrozen(v)) {
      const object = v as Record<string, unknown>;
      for (const k of Object.keys(object)) {
        const key = defuseText(k);
        const item = walk(object[k]);
        if (key !== k) delete object[k];
        object[key] = item;
      }
    }
    return v;
  };
  return walk(value) as T;
}
