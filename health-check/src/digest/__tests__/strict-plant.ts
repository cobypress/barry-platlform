import assert from "node:assert/strict";
import { checkedDigest, digestTextsAt, marksOf } from "../checked.ts";
import { strictKindOf, strictShadow, type StrictKind } from "../strict.ts";

// A figure no value backs, planted where the strict trace reads (DECISIONS.md 909): shared by the tests that judge a check by it.

export const PLANT = " We counted 4,321 widgets.";
type Strict = NonNullable<Parameters<typeof checkedDigest>[0]["strict"]>;

/** The first marked text at a path of this kind, in the digest the trace is given (a copy: never the one served). */
export function plantInTrace(kind: StrictKind): Strict {
  return (digest, report, set, named, budget, now, notFigures) => {
    const t = digestTextsAt(digest).find((x) => x.text && strictKindOf(x.path) === kind && marksOf(digest, x));
    assert.ok(t, `a marked ${kind} text`);
    // Walk to it by its path and indices, and add the figure at its end, inside no mark.
    let node: Record<string, unknown> = digest as unknown as Record<string, unknown>;
    let i = 0;
    const keys = t.path.split(".");
    keys.forEach((k, n) => {
      const name = k.replace(/\[\]/g, "");
      const arrays = (k.match(/\[\]/g) ?? []).length;
      const last = n === keys.length - 1;
      if (last && arrays === 0) return void (node[name] = `${node[name] as string}${PLANT}`);
      let cur = node[name] as unknown;
      for (let a = 0; a < arrays; a++) {
        const idx = t.at[i++]!;
        if (last && a === arrays - 1) return void ((cur as string[])[idx] = `${(cur as string[])[idx]}${PLANT}`);
        cur = (cur as unknown[])[idx];
      }
      node = cur as Record<string, unknown>;
    });
    return strictShadow(digest, report, set, named, budget, now, notFigures);
  };
}

