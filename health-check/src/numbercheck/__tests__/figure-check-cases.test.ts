import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { extractFigures, inOrgWords, type Figure } from "../extract.ts";

// What the number check reads in texts that test each step of the way it
// stays fast on a long text (DECISIONS.md 918): which places a pass has
// claimed, where a run of spaces starts, and how far into the normalised text
// a place in the given text lies. Each expected result is what the check read
// before that change, kept here word for word.

type Case = { why: string; text: string; spans?: Array<{ start: number; end: number }>; normalised: string; figures: Figure[]; org?: boolean[] };

const CASES: Case[] = [
  {
    why: "a unit read after a figure claims what follows it, and a later match inside that claim is left alone",
    text: "5 GBP 7",
    normalised: "5 GBP 7",
    figures: [{"kind": "currency", "value": 5, "step": 1, "currency": "GBP", "raw": "5 GBP", "start": 0, "end": 5}, {"kind": "malformed", "raw": "7", "start": 6, "end": 7}],
  },
  {
    why: "a run id claimed before the year still leads to it: \"in\" before the claimed spaces makes 2020 a year",
    text: "in hc-2026-01-01-abcdef12 2020",
    normalised: "in hc-2026-01-01-abcdef12 2020",
    figures: [{"kind": "identifier", "raw": "hc-2026-01-01-abcdef12", "start": 3, "end": 25}, {"kind": "date", "date": {"y": 2020}, "raw": "2020", "start": 26, "end": 30}],
  },
  {
    why: "a token claimed whole: \"in\" before it doesn't make \"a quarter\" a period, and nothing in it is read",
    text: "in [[abcdefghijklmnopqrstuvwxyz]] a quarter",
    normalised: "in [[abcdefghijklmnopqrstuvwxyz]] a quarter",
    figures: [{"kind": "token", "raw": "[[abcdefghijklmnopqrstuvwxyz]]", "start": 3, "end": 33}],
  },
  {
    why: "a span ends where it says: the digit after it isn't inside",
    text: "ab12 and 3",
    spans: [{"start": 0, "end": 3}],
    normalised: "ab12 and 3",
    figures: [{"kind": "identifier", "word": true, "raw": "ab12", "start": 0, "end": 4}, {"kind": "number", "value": 3, "step": 1, "raw": "3", "start": 9, "end": 10}],
    org: [false, false],
  },
  {
    why: "lengths before a span, past a ligature that normalises to two characters",
    text: "\ufb01\ufb01\ufb01 7 and 8",
    spans: [{"start": 3, "end": 5}],
    normalised: "fififi 7 and 8",
    figures: [{"kind": "number", "value": 7, "step": 1, "raw": "7", "start": 7, "end": 8}, {"kind": "number", "value": 8, "step": 1, "raw": "8", "start": 13, "end": 14}],
    org: [true, false],
  },
  {
    why: "a span starting inside a run of ligatures",
    text: "\ufb01\ufb01\ufb01 7 and 8",
    spans: [{"start": 2, "end": 5}],
    normalised: "fififi 7 and 8",
    figures: [{"kind": "number", "value": 7, "step": 1, "raw": "7", "start": 7, "end": 8}, {"kind": "number", "value": 8, "step": 1, "raw": "8", "start": 13, "end": 14}],
    org: [true, false],
  },
  {
    why: "a span after a single ligature",
    text: "\ufb01 7 and 8",
    spans: [{"start": 2, "end": 3}],
    normalised: "fi 7 and 8",
    figures: [{"kind": "number", "value": 7, "step": 1, "raw": "7", "start": 3, "end": 4}, {"kind": "number", "value": 8, "step": 1, "raw": "8", "start": 9, "end": 10}],
    org: [true, false],
  },
  {
    why: "emphasis marks dropped by normalising move every place after them",
    text: "**5** of `6` and 7",
    spans: [{"start": 17, "end": 18}],
    normalised: "5 of 6 and 7",
    figures: [{"kind": "number", "value": 5, "step": 1, "raw": "5", "start": 0, "end": 1, "linkedTo": 1}, {"kind": "number", "value": 6, "step": 1, "raw": "6", "start": 5, "end": 6}, {"kind": "number", "value": 7, "step": 1, "raw": "7", "start": 11, "end": 12}],
    org: [false, false, true],
  },
  {
    why: "a word before a long run of spaces still leads to a year",
    text: "in                    2020",
    normalised: "in                    2020",
    figures: [{"kind": "date", "date": {"y": 2020}, "raw": "2020", "start": 22, "end": 26}],
  },
  {
    why: "a span ending inside a run of non-ASCII characters from the text's start",
    text: "\ufb01\u3000\uff11\ufb01",
    spans: [{"start": 3, "end": 4}],
    normalised: "fi 1fi",
    figures: [{"kind": "identifier", "word": true, "raw": "1fi", "start": 3, "end": 6}],
    org: [false],
  },
];

describe("the number check reads these texts as it always has", () => {
  for (const c of CASES) {
    test(c.why, () => {
      const read = extractFigures(c.text);
      assert.deepEqual(read, { normalised: c.normalised, figures: c.figures });
      if (c.spans) assert.deepEqual(inOrgWords(c.text, read.figures, c.spans), c.org);
    });
  }
});
