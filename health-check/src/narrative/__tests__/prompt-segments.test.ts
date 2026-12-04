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
    const sentence = `Where a metric says segmentsLeftOut, more of its segments exist than you were given, though you have the highest and the lowest of each kind: don't state how many are left out, don't say the list is complete, and don't rank any other segment against them all, such as "second highest".`;
    assert.ok(SYSTEM_PROMPT.includes(sentence));
    assert.ok(AUTOMATIC_SYSTEM_PROMPT.includes(sentence));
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
