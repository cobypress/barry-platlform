import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { buildDataset, checkNumbers, extractFigures } from "../index.ts";
import { inOrgWords } from "../extract.ts";

// A long text keeps the number check fast (DECISIONS.md 918). An org made with
// 1,000 stage names of 255 characters each, "0 0 0 …", printed them all in a
// 257,000-character sentence holding about 127,000 figures, and its check took
// about 30 seconds, blocking the worker: the working string was rebuilt for each
// figure, each figure was looked up again in the list, and the text was
// normalised again for each of the org's names in it. Each now grows with the
// text. The limits are generous, for a loaded machine; each took several times
// as long before.

const LIMIT_MS = 2000;
const NAMES = Array.from({ length: 1000 }, (_, i) => `${i} ${"0 ".repeat(130)}`.slice(0, 255));
const HEAD = "1000 stages in the org aren't in the calibration: ";
const TEXT = `${HEAD}${NAMES.join(", ")}.`;
const SPANS = (() => {
  const out: Array<{ start: number; end: number }> = [];
  let at = HEAD.length;
  for (const name of NAMES) {
    out.push({ start: at, end: at + name.length });
    at += name.length + 2;
  }
  return out;
})();

const timed = <T>(run: () => T): { value: T; ms: number } => {
  const start = performance.now();
  const value = run();
  return { value, ms: performance.now() - start };
};

describe("the number check on a 257,000-character list of stage names", () => {
  test("every figure is read, quickly", () => {
    assert.ok(TEXT.length > 257_000);
    const { value, ms } = timed(() => extractFigures(TEXT));
    assert.equal(value.figures.length, 127_011);
    assert.ok(ms < LIMIT_MS, `reading the figures took ${Math.round(ms)} ms`);
  });

  test("which figures lie in the org's words is worked out quickly, however many places they are", () => {
    const { figures } = extractFigures(TEXT);
    // Each name in five pieces: 5,000 places.
    const pieces = SPANS.flatMap((s) => Array.from({ length: 5 }, (_, k) => ({ start: s.start + k * 51, end: Math.min(s.end, s.start + (k + 1) * 51) })));
    const { value, ms } = timed(() => inOrgWords(TEXT, figures, pieces));
    assert.equal(value.filter(Boolean).length, 127_010);
    assert.equal(value[0], false, "the count before the list is ours");
    assert.ok(ms < LIMIT_MS, `placing the figures took ${Math.round(ms)} ms`);
  });

  test("the data set is read from it quickly", () => {
    // Someone else's text throughout, so only the reading and the filing are timed; the list twice over, 254,022 figures.
    const { value, ms } = timed(() => buildDataset({ findings: [], metrics: [], extraText: [{ source: "stages", text: `${TEXT} ${TEXT}`, org: true }] }));
    assert.equal(value.figures.filter((f) => f.org).length, 254_022);
    assert.ok(ms < LIMIT_MS, `building the data set took ${Math.round(ms)} ms`);
  });

  test("the whole check passes, and quickly", () => {
    const set = buildDataset({ findings: [], metrics: [], extraText: [{ source: "stages", text: TEXT, orgWords: SPANS }] });
    const { value, ms } = timed(() => checkNumbers(TEXT, set, { orgWords: SPANS }));
    assert.equal(value.passed, true);
    assert.equal(value.checked, 1);
    assert.ok(ms < LIMIT_MS, `the check took ${Math.round(ms)} ms`);
  });
});
