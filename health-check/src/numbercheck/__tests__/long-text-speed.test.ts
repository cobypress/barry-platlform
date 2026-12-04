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
// text. Timed as growth, not against a clock, so a loaded machine doesn't fail
// them: four times the names must take well under the sixteen times the time
// that growing with the square of the text would.

const NAMES = 250;
const MOST_GROWTH = 8;

/** The list of `n` stage names as the rule printed it, and where each name lies. */
function list(n: number): { text: string; spans: Array<{ start: number; end: number }> } {
  const names = Array.from({ length: n }, (_, i) => `${i} ${"0 ".repeat(130)}`.slice(0, 255));
  const head = `${n} stages in the org aren't in the calibration: `;
  const spans: Array<{ start: number; end: number }> = [];
  let at = head.length;
  for (const name of names) {
    spans.push({ start: at, end: at + name.length });
    at += name.length + 2;
  }
  return { text: `${head}${names.join(", ")}.`, spans };
}

/** The time one run takes, in milliseconds: run as often as fills 50 ms, so a fast run isn't lost in the timer's noise. */
function sample(run: () => unknown): number {
  let runs = 0;
  const start = performance.now();
  do {
    run();
    runs++;
  } while (performance.now() - start < 50);
  return (performance.now() - start) / runs;
}

/**
 * How many times longer four times the names takes. `make` builds a run outside
 * the timing. The two sizes are timed in turn and the best of each kept, so a
 * burst of load on the machine slows both alike or neither; a run of over a
 * second is timed once more at most.
 */
function growth(make: (n: number) => () => unknown): { ratio: number; small: number; large: number } {
  const [few, many] = [make(NAMES), make(4 * NAMES)];
  few();
  many();
  let [small, large] = [Infinity, Infinity];
  for (let i = 0; i < 7; i++) {
    small = Math.min(small, sample(few));
    large = Math.min(large, sample(many));
    if (large > 1000 && i >= 1) break;
  }
  return { ratio: large / small, small, large };
}

const said = (g: { ratio: number; small: number; large: number }): string => `${g.small.toFixed(1)} ms, then ${g.large.toFixed(1)} ms: ${g.ratio.toFixed(1)} times`;

describe("the number check on a long list of stage names grows with the text, not its square", () => {
  test("every figure is read", () => {
    const { text } = list(1000);
    assert.ok(text.length > 257_000);
    assert.equal(extractFigures(text).figures.length, 127_011);
    const g = growth((n) => {
      const { text: t } = list(n);
      return () => extractFigures(t);
    });
    assert.ok(g.ratio < MOST_GROWTH, said(g));
  });

  test("which figures lie in the org's words, however many places they are", () => {
    const { text, spans } = list(1000);
    const pieces = (s: Array<{ start: number; end: number }>) => s.flatMap((x) => Array.from({ length: 5 }, (_, k) => ({ start: x.start + k * 51, end: Math.min(x.end, x.start + (k + 1) * 51) })));
    const placed = inOrgWords(text, extractFigures(text).figures, pieces(spans));
    assert.equal(placed.filter(Boolean).length, 127_010);
    assert.equal(placed[0], false, "the count before the list is ours");
    const g = growth((n) => {
      const { text: t, spans: s } = list(n);
      const figures = extractFigures(t).figures;
      const p = pieces(s);
      return () => inOrgWords(t, figures, p);
    });
    assert.ok(g.ratio < MOST_GROWTH, said(g));
  });

  test("the data set is read from it", () => {
    // Someone else's text throughout, so only the reading and the filing are timed.
    const set = buildDataset({ findings: [], metrics: [], extraText: [{ source: "stages", text: list(1000).text, org: true }] });
    assert.equal(set.figures.filter((f) => f.org).length, 127_011);
    const g = growth((n) => {
      const { text } = list(n);
      return () => buildDataset({ findings: [], metrics: [], extraText: [{ source: "stages", text, org: true }] });
    });
    assert.ok(g.ratio < MOST_GROWTH, said(g));
  });

  test("the whole check passes", () => {
    const { text, spans } = list(1000);
    const outcome = checkNumbers(text, buildDataset({ findings: [], metrics: [], extraText: [{ source: "stages", text, orgWords: spans }] }), { orgWords: spans });
    assert.equal(outcome.passed, true);
    assert.equal(outcome.checked, 1);
    const g = growth((n) => {
      const { text: t, spans: s } = list(n);
      const set = buildDataset({ findings: [], metrics: [], extraText: [{ source: "stages", text: t, orgWords: s }] });
      return () => checkNumbers(t, set, { orgWords: s });
    });
    assert.ok(g.ratio < MOST_GROWTH, said(g));
  });
});
