import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ALL_MODULES } from "../../domains/index.ts";
import { buildDataset } from "../../numbercheck/index.ts";
import { Pseudonymiser } from "../../privacy/pseudonymiser.ts";
import type { Metric, MetricSegment } from "../../schemas/index.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import type { NarrativeClient, NarrativeRequest } from "../client.ts";
import { draftSection } from "../draft.ts";
import { AUTOMATIC_SYSTEM_PROMPT, metricSource, PROMPT_SEGMENTS, promptSegments, SYSTEM_PROMPT } from "../prompt.ts";
import { RANK_PATTERNS, SEGMENT_RANK } from "../steering.ts";

// Decision 917 (KAN-186): a section prompt's width no longer grows with the
// number of reps. A metric carries at most PROMPT_SEGMENTS segments of each
// dimension, with the count left out beside them.

const sample = await runFromRecording({ answers: loadAnswers(), modules: ALL_MODULES });
type Measured = Extract<Metric, { status: "measured" }>;
const measured = sample.output!.metrics.filter((m): m is Measured => m.status === "measured");
const winRate = measured.find((m) => m.id === "historic.win_rate")!;

/** 40 regions: n rises with the index, value falls then rises, so the largest and the ends are different rows. */
const region = (i: number): string => `Region ${String.fromCharCode(65 + (i % 26))}${String.fromCharCode(97 + Math.floor(i / 26))}`;
const regions: MetricSegment[] = Array.from({ length: 40 }, (_, i) => ({ dimension: "region", key: region(i), n: i + 1, value: 30 + Math.abs(i - 10) / 2, notMeasurableReason: null }));
const wide: Measured = { ...winRate, segments: [...winRate.segments, ...regions] };

describe("a metric's segments in a prompt are capped per dimension", () => {
  test("past the line, a dimension keeps its highest, its lowest and then its largest, in the metric's order", () => {
    const { kept, leftOut } = promptSegments(regions);
    assert.equal(kept.length, PROMPT_SEGMENTS);
    assert.equal(leftOut, 40 - PROMPT_SEGMENTS);
    const keys = kept.map((s) => s.key);
    assert.ok(keys.includes(region(10)), "the lowest value, though it is small");
    assert.ok(keys.includes(region(39)), "the highest value, and the largest");
    // Then by n, the largest first: regions 39 down to 22, with 10 already in.
    assert.deepEqual(keys, [region(10), ...Array.from({ length: 19 }, (_, i) => region(21 + i))]);
    assert.deepEqual(kept, [...kept].sort((a, b) => regions.indexOf(a) - regions.indexOf(b)), "the metric's own order");
  });

  test("a segment with no value is never an end, and a dimension under the line goes whole", () => {
    const thin = regions.map((s, i) => (i === 0 ? { ...s, value: null, notMeasurableReason: "Too few deals" } : s));
    assert.ok(!promptSegments(thin).kept.some((s) => s.value === null));
    assert.deepEqual(promptSegments(regions.slice(0, PROMPT_SEGMENTS)), { kept: regions.slice(0, PROMPT_SEGMENTS), leftOut: 0 });
  });

  test("the metric's source says how many were left out, and only when some were", () => {
    const source = metricSource(wide);
    const segments = source.segments as MetricSegment[];
    assert.equal(source.segmentsLeftOut, 40 - PROMPT_SEGMENTS);
    assert.equal(segments.filter((s) => s.dimension === "region").length, PROMPT_SEGMENTS);
    assert.equal(segments.filter((s) => s.dimension !== "region").length, winRate.segments.length, "other dimensions go whole");
    assert.ok(!("segmentsLeftOut" in metricSource(winRate)));
  });

  test("the system prompts say the segments are cut short: no count, no complete list, no rank beyond the ends", () => {
    const sentence = `Where a metric says segmentsLeftOut, more of its segments exist than you were given. You have a highest and a lowest of each kind, and some left out may equal them: don't state how many are left out, don't say the list is complete, don't call a segment the only one at its value, and don't rank or compare a segment against the rest, as in "second highest" or "every other".`;
    assert.ok(SYSTEM_PROMPT.includes(sentence));
    assert.ok(AUTOMATIC_SYSTEM_PROMPT.includes(sentence));
  });
});

/** Rows of one dimension from [value, n] pairs, keyed by index. */
const rows = (pairs: Array<[number | null, number]>, dimension = "rep"): MetricSegment[] =>
  pairs.map(([value, n], i) => ({ dimension, key: `${dimension}-${i}`, n, value, notMeasurableReason: value === null ? "Too few deals" : null }));
const keys = (segments: MetricSegment[]): string[] => promptSegments(segments).kept.map((s) => s.key);

describe("which segments stay, at the edges", () => {
  test("the highest stays even when it has the fewest deals, and the lowest likewise", () => {
    // 30 rows, n falling with the index; the highest value is the last row, the lowest the one before it.
    const segments = rows(Array.from({ length: 30 }, (_, i): [number, number] => [i === 29 ? 99 : i === 28 ? 1 : 50, 100 - i]));
    const kept = keys(segments);
    assert.ok(kept.includes("rep-29"), "the highest");
    assert.ok(kept.includes("rep-28"), "the lowest");
    assert.deepEqual(kept, [...Array.from({ length: 18 }, (_, i) => `rep-${i}`), "rep-28", "rep-29"]);
  });

  test("among rows with as many deals, the earlier goes first", () => {
    // Every row has one deal: the ends, then rows 0 to 17 in the metric's order.
    const segments = rows(Array.from({ length: 25 }, (_, i): [number, number] => [i === 24 ? 0 : i === 23 ? 100 : 50, 1]));
    assert.deepEqual(keys(segments), [...Array.from({ length: 18 }, (_, i) => `rep-${i}`), "rep-23", "rep-24"]);
  });

  test("ties at both ends keep the first of each, and the rest of the tie may be left out", () => {
    // n falls with the index. Rows 24-26 tie highest and 27-29 tie lowest, all among the smallest, so only an end keeps them.
    const segments = rows(Array.from({ length: 30 }, (_, i): [number, number] => [i >= 24 && i <= 26 ? 100 : i >= 27 ? 0 : 50, 30 - i]));
    const { kept, leftOut } = promptSegments(segments);
    assert.equal(leftOut, 10);
    assert.deepEqual(kept.map((s) => s.key), [...Array.from({ length: 18 }, (_, i) => `rep-${i}`), "rep-24", "rep-27"]);
    assert.ok(!kept.some((s) => ["rep-25", "rep-26", "rep-28", "rep-29"].includes(s.key)), "an end left out equals the one kept: why the prompt says some may equal them");
  });

  test("29 of 30 with no value: the one with a value stays, as both ends", () => {
    const segments = rows(Array.from({ length: 30 }, (_, i): [number | null, number] => [i === 29 ? 5 : null, 100 - i]));
    assert.deepEqual(keys(segments), [...Array.from({ length: 19 }, (_, i) => `rep-${i}`), "rep-29"]);
  });

  test("none with a value: the largest only", () => {
    const segments = rows(Array.from({ length: 21 }, (_, i): [null, number] => [null, i]));
    assert.deepEqual(keys(segments), Array.from({ length: 20 }, (_, i) => `rep-${i + 1}`));
  });

  test("exactly 20 go whole; 21 leave one out", () => {
    const twenty = rows(Array.from({ length: 20 }, (_, i): [number, number] => [i, 1]));
    assert.deepEqual(promptSegments(twenty), { kept: twenty, leftOut: 0 });
    const more = rows(Array.from({ length: 21 }, (_, i): [number, number] => [i, 1]));
    const { kept, leftOut } = promptSegments(more);
    assert.equal(leftOut, 1);
    assert.deepEqual(kept.map((s) => s.key), [...Array.from({ length: 19 }, (_, i) => `rep-${i}`), "rep-20"]);
  });

  test("each dimension is counted on its own", () => {
    const { kept, leftOut } = promptSegments([...rows(Array.from({ length: 25 }, (_, i): [number, number] => [i, i])), ...rows(Array.from({ length: 22 }, (_, i): [number, number] => [i, i]), "region")]);
    assert.equal(kept.filter((s) => s.dimension === "rep").length, 20);
    assert.equal(kept.filter((s) => s.dimension === "region").length, 20);
    assert.equal(leftOut, 7);
  });
});

describe("an ordinary org's prompts are as they were", () => {
  test("no dimension of any synthetic org metric reaches the line, so every metric goes whole", () => {
    let widest = 0;
    for (const m of measured) {
      const counts = new Map<string, number>();
      for (const s of m.segments) counts.set(s.dimension, (counts.get(s.dimension) ?? 0) + 1);
      widest = Math.max(widest, ...counts.values());
      const source = metricSource(m);
      assert.equal((source.segments as unknown[]).length, m.segments.length, m.id);
      assert.ok(!("segmentsLeftOut" in source), m.id);
    }
    // 19 today (the data model's labels): the line sits just above it.
    assert.equal(widest, PROMPT_SEGMENTS - 1);
  });
});

describe("the number check on a segment left out of the prompt", () => {
  test("a draft quoting it is accepted: the figure is true and in the run's data, just not in the prompt", async () => {
    const left = regions[5]!;
    assert.ok(!(metricSource(wide).segments as MetricSegment[]).some((s) => s.key === left.key), "not in the prompt");
    const requests: NarrativeRequest[] = [];
    const client: NarrativeClient = {
      async complete(request) {
        requests.push(request);
        return { text: JSON.stringify({ paragraphs: [{ text: `${left.key} won ${left.value}% of its deals.`, sources: [wide.id] }] }), model: "claude-test", stopReason: "end_turn" };
      },
    };
    const result = await draftSection({
      brief: { title: "Pipeline", purpose: "Explain it.", sources: [metricSource(wide)], maxWords: 200 },
      dataset: buildDataset({ findings: [], metrics: [wide], currency: "GBP" }),
      client,
      pseudonyms: new Pseudonymiser(),
    });
    assert.equal(result.status, "accepted", JSON.stringify(result));
    assert.ok(!requests[0]!.prompt.includes(left.key));
  });
});

describe("a draft may not rank a segment against a set it saw only part of", () => {
  // Values that make the false claims below figures the number check accepts.
  const valued: MetricSegment[] = Array.from({ length: 40 }, (_, i) => ({ dimension: "region", key: region(i), n: 1000 + i * 7, value: Math.round((30 + Math.abs(i - 10) * 1.37) * 10) / 10, notMeasurableReason: null }));
  const cut: Measured = { ...winRate, segments: [...winRate.segments, ...valued] };
  const shown = (metricSource(cut).segments as MetricSegment[]).filter((s) => s.dimension === "region");
  const lowest = shown.reduce((a, b) => (b.value! < a.value! ? b : a));
  const highest = shown.reduce((a, b) => (b.value! > a.value! ? b : a));
  const second = [...shown].sort((a, b) => a.value! - b.value!)[1]!;

  async function drafted(text: string, metric: Measured) {
    const client: NarrativeClient = { async complete() { return { text: JSON.stringify({ paragraphs: [{ text, sources: [metric.id] }] }), model: "claude-test", stopReason: "end_turn" }; } };
    return draftSection({ brief: { title: "Pipeline", purpose: "Explain it.", sources: [metricSource(metric)], maxWords: 200 }, dataset: buildDataset({ findings: [], metrics: [metric], currency: "GBP" }), client, pseudonyms: new Pseudonymiser() });
  }

  test("a false second-lowest and a false 'only' are refused, and the engine's text stands", async () => {
    for (const text of [
      `${second.key} is the second lowest region at ${second.value}%.`,
      `Only ${lowest.key} won as little as ${lowest.value}%; every other region won more than ${Math.floor(second.value!)}%.`,
    ]) {
      assert.deepEqual(await drafted(text, cut), { status: "rejected", reasons: [SEGMENT_RANK], attempts: 2 }, text);
    }
  });

  test("the highest and the lowest it was given may still be named", async () => {
    for (const text of [`${highest.key} has the highest win rate, at ${highest.value}%.`, `${lowest.key} has the lowest, at ${lowest.value}%.`]) {
      assert.equal((await drafted(text, cut)).status, "accepted", text);
    }
  });

  test("off where nothing was left out: the same words pass on a metric sent whole", async () => {
    const whole: Measured = { ...winRate, segments: [...winRate.segments, ...valued.slice(0, 15)] };
    assert.ok(!("segmentsLeftOut" in metricSource(whole)));
    const key = valued[1]!;
    assert.equal((await drafted(`${key.key} won ${key.value}%, and every other region won more.`, whole)).status, "accepted");
  });

  test("the patterns, each on its own, and words they leave alone", () => {
    const caught = ["the second lowest", "its 3rd-highest", "the next largest", "every other region", "all others", "all the other regions", "no other team", "the only region", "none of the others"];
    for (const text of caught) assert.ok(RANK_PATTERNS.some((p) => p.test(text)), text);
    const free = ["the highest win rate", "the lowest", "a second look at the largest", "others such as these", "only 30% of deals"];
    for (const text of free) assert.ok(!RANK_PATTERNS.some((p) => p.test(text)), text);
  });
});
