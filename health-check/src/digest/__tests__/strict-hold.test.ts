import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { checkedDigest, type CheckedDigest } from "../checked.ts";
import { strictShadow, STRICT_KINDS, type StrictKind } from "../strict.ts";
import { markSentence } from "../../engine/org-words.ts";
import { buildReport, type ReportInput } from "../../narrative/sections.ts";
import { loadRun } from "../../render/render-run.ts";
import { MASK } from "../../render/repair.ts";
import type { RunDigest } from "../../schemas/digest.ts";
import type { Finding, Metric } from "../../schemas/index.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { Simulator } from "../../testing/simulator.ts";
import { checkSections, decidePulse, decideRelease } from "../../worker/release.ts";
import { checkedDigests } from "../../worker/run-job.ts";
import { PLANT, plantInTrace } from "./strict-plant.ts";

// Decision 909 (KAN-102): on an automatic run and a gated monthly scan, one
// figure the strict trace can't trace, in any kind of text but readiness and
// paths, holds the check (digest_held, its counts carrying `strict`), and the
// trace masks nothing; a trace that throws or runs out of time holds it too
// (`strictFailed`). A finding's title and a metric's label are never masked: a
// figure there the loose check can't trace stays as written and holds.

const calibration = await automaticSyntheticCalibration();
const NOW = () => new Date("2026-11-24T09:00:00.000Z");
// Fixed ids, so the clean digests' bytes can be held to today's.
const autoRun = await runFromRecording({ calibration, reviewMode: "automatic", transport: new AutomaticReplay(), runId: "hc-2026-11-24-00000909" });
const pulseRun = await runFromRecording({ calibration, answers: [], product: "pulse", gated: true, transport: new Simulator(), runId: "hc-2026-11-24-00000910" });

type Lane = "automatic" | "gated scan";
const LANES: Lane[] = ["automatic", "gated scan"];
const folders = { automatic: autoRun.dir, "gated scan": pulseRun.dir } as const;
const loaded = { automatic: loadRun(autoRun.dir), "gated scan": loadRun(pulseRun.dir) } as const;
const sectionsOf = (input: ReportInput) => {
  const report = buildReport(input);
  checkSections(report, loaded.automatic.pseudonyms);
  return Object.values(report.outputs).flatMap((o) => o.sections);
};
const sections = sectionsOf(loaded.automatic.input);

type Strict = NonNullable<Parameters<typeof checkedDigest>[0]["strict"]>;
/** A strict trace that finds nothing: what the run would be with the loose check alone. */
const NONE: Strict = () => ({ version: 1, checked: 0, untraced: 0, byKind: {}, figures: [] });

/** The run checked as the worker checks it (checkedDigests), and decided as the worker decides it. */
function judge(lane: Lane, input: ReportInput = loaded[lane].input, strict?: Strict) {
  const lines: string[] = [];
  const out = checkedDigests({ runId: "hc-strict", dir: folders[lane], reportInput: input, pseudonyms: loaded[lane].pseudonyms, inventory: null, automatic: lane === "automatic", gatedPulse: lane === "gated scan", wording: false, now: NOW, log: (l) => lines.push(l), ...(strict ? { strict } : {}) });
  const checked = (lane === "automatic" ? out.checkedOne : out.checkedPulse)!;
  assert.ok(checked, lane);
  const decision =
    lane === "automatic"
      ? decideRelease({ runId: "hc-strict", sections, checked, findings: input.findings, overall: null, previousScore: null, readsLost: null, now: NOW().toISOString() })
      : decidePulse({ checked, findings: input.findings, score: { now: null, before: null } });
  const held = decision.kind === "hold" ? [{ kind: decision.reason, counts: decision.counts }, ...decision.also].find((f) => f.kind === "digest_held")?.counts ?? null : null;
  return { checked, decision, held, lines, record: out.shadowRecord };
}

/** What a run serves and counts, the hold and the strict trace's own counts apart. */
const served = ({ strictShadow: _s, held: _h, strict: _t, strictFailed: _f, ...rest }: CheckedDigest) => rest;
const cleanDigests = new Map<Lane, RunDigest>();
const cleanDigest = (lane: Lane): RunDigest => {
  if (!cleanDigests.has(lane)) cleanDigests.set(lane, judge(lane).checked.digest!);
  return cleanDigests.get(lane)!;
};
const sha = (d: RunDigest | null): string => createHash("sha256").update(JSON.stringify(d)).digest("hex");

const has = (text: string | null | undefined): text is string => typeof text === "string" && text.length > 0;

// ─── Planting one figure in the run's own data, where a finding or metric writes it ──────────────

type FindingKey = "title" | "summary" | "recommendation" | "notMeasurableReason" | "valueReason" | "hoursBasis" | "fixPrompt";
/** A finding's field as served, with its marks' key: the text, and how to set it with fresh marks. */
const FINDING_FIELDS: Record<FindingKey, { kind: StrictKind; get: (f: Finding) => string | null | undefined; set: (f: Finding, text: string) => Finding }> = {
  title: { kind: "title", get: (f) => f.title, set: (f, t) => ({ ...f, title: t }) },
  summary: { kind: "summary", get: (f) => f.summary, set: (f, t) => ({ ...f, summary: t }) },
  recommendation: { kind: "recommendation", get: (f) => f.recommendation, set: (f, t) => ({ ...f, recommendation: t }) },
  notMeasurableReason: { kind: "notMeasurableReason", get: (f) => f.notMeasurableReason, set: (f, t) => ({ ...f, notMeasurableReason: t }) },
  valueReason: { kind: "valueTexts", get: (f) => (f.value.kind === "not_sized" ? f.value.reason : null), set: (f, t) => ({ ...f, value: { kind: "not_sized", reason: t } }) as Finding },
  hoursBasis: { kind: "hoursBasis", get: (f) => f.effortHours?.basis, set: (f, t) => ({ ...f, effortHours: { ...f.effortHours!, basis: t } }) },
  fixPrompt: { kind: "fixPrompt", get: (f) => f.fixPrompt, set: (f, t) => ({ ...f, fixPrompt: t }) },
};
const MARK_KEY: Record<FindingKey, string> = { title: "title", summary: "summary", recommendation: "recommendation", notMeasurableReason: "notMeasurableReason", valueReason: "valueReason", hoursBasis: "hoursBasis", fixPrompt: "fixPrompt" };

/** The input with PLANT added to one served finding's field, its marks made again for the new text. */
function plantFinding(lane: Lane, key: FindingKey): ReportInput {
  const input = loaded[lane].input;
  const clean = cleanDigest(lane);
  const field = FINDING_FIELDS[key];
  const marks = (f: Finding) => (f.orgWords as Record<string, { spans: Array<{ start: number; end: number }> } | undefined> | undefined)?.[MARK_KEY[key]];
  // One the digest serves as the data holds it, with its marks.
  const target = input.findings.find((f) => {
    const text = field.get(f);
    const served = clean.findings.find((d) => d.id === f.id);
    return has(text) && marks(f) && served && field.get(served as unknown as Finding) === text;
  });
  assert.ok(target, `a served finding with a ${key}`);
  const text = `${field.get(target)!}${PLANT}`;
  const planted = field.set(target, text);
  planted.orgWords = { ...target.orgWords, [MARK_KEY[key]]: markSentence(text, marks(target)!.spans)! } as Finding["orgWords"];
  return { ...input, findings: input.findings.map((f) => (f.id === target.id ? planted : f)) };
}

type MetricKey = "label" | "definition" | "assumptions" | "exclusions" | "reason";
const METRIC_KIND: Record<MetricKey, StrictKind> = { label: "metricLabel", definition: "metricDefinition", assumptions: "metricAssumptions", exclusions: "metricExclusions", reason: "metricReason" };

/** The input with PLANT added to one served metric's text, its marks made again. */
function plantMetric(lane: Lane, key: MetricKey): ReportInput {
  const input = loaded[lane].input;
  const clean = cleanDigest(lane);
  type Any = Metric & Record<string, unknown> & { orgWords?: Record<string, unknown> };
  const target = input.metrics.find((m) => {
    const a = m as Any;
    const served = clean.metrics.find((d) => d.id === m.id) as unknown as Any | undefined;
    if (!served || !a.orgWords?.[key]) return false;
    if (key === "assumptions" || key === "exclusions") {
      const list = a[key] as string[] | undefined;
      return !!list?.length && (a.orgWords[key] as unknown[])[0] != null && JSON.stringify(served[key]) === JSON.stringify(list);
    }
    return has(a[key] as string) && served[key] === a[key];
  }) as Any | undefined;
  assert.ok(target, `a served metric with a ${key}`);
  const planted = structuredClone(target);
  if (key === "assumptions" || key === "exclusions") {
    const list = [...(planted[key] as string[])];
    list[0] = `${list[0]}${PLANT}`;
    planted[key] = list;
    const marks = [...(planted.orgWords![key] as Array<{ spans: Array<{ start: number; end: number }>; textSha256: string } | null>)];
    marks[0] = markSentence(list[0]!, marks[0]!.spans)!;
    planted.orgWords![key] = marks;
  } else {
    const text = `${planted[key] as string}${PLANT}`;
    planted[key] = text;
    planted.orgWords![key] = markSentence(text, (planted.orgWords![key] as { spans: Array<{ start: number; end: number }> }).spans)!;
  }
  return { ...input, metrics: input.metrics.map((m) => (m.id === target.id ? (planted as Metric) : m)) };
}

describe("a clean run is released as today: strict 0, strictFailed 0, the digest byte for byte (DECISIONS.md 909)", () => {
  // The clean digests' SHA-256 under the engine before 909 (754cbd95), with these ids and this time.
  const TODAY = {
    // decision 924: spans dropped from 6 marks; texts unchanged (6a72c92a943ea3d643bb3fc4587b825e1f22825535eeddc092e703a4dbee0f44 before).
    automatic: "33d067cdf97aa502af70d8c1e03f1afbdca3ed9c69c6d72d35d212d8249d231e",
    // decision 924: spans dropped from 6 marks; texts unchanged (edf5c98a10c63ac624e6ec487b8999db3795e111484f28a516dda8c47cadd3b5 before).
    "gated scan": "89022fb5eb3f9be5b473665a6a10915843952eb70e58093a7e7b86b390d37283",
  } as const;
  for (const lane of LANES) {
    test(`${lane}: released, the strict trace's line says so, the digest is today's`, () => {
      const { checked, decision, lines, record } = judge(lane);
      assert.deepEqual([checked.held, checked.strict, checked.strictFailed, checked.masks, checked.unmatched, checked.unmarked], [null, 0, 0, 0, 0, 0]);
      assert.equal(decision.kind, "release");
      assert.equal(sha(checked.digest), TODAY[lane]);
      assert.match(lines[0]!, /^Run hc-strict: Strict trace: 0 of \d+ figures untraced; held: no\.$/);
      assert.ok(record && "wouldHold" in record && record.wouldHold === false);
    });
  }
});

describe("one untraced figure in each kind that counts holds the check, digest_held with strict 1; the trace masks nothing (DECISIONS.md 909)", () => {
  const COUNTED: StrictKind[] = STRICT_KINDS.filter((k) => k !== "readiness" && k !== "paths");
  const reached = new Set<StrictKind>();
  const plants: Array<[string, StrictKind, (lane: Lane) => { input?: ReportInput; strict?: Strict }]> = [
    ...(Object.keys(FINDING_FIELDS) as FindingKey[]).map((k) => [`finding ${k}`, FINDING_FIELDS[k].kind, (lane: Lane) => ({ input: plantFinding(lane, k) })] as [string, StrictKind, (lane: Lane) => { input?: ReportInput }]),
    ...(Object.keys(METRIC_KIND) as MetricKey[]).map((k) => [`metric ${k}`, METRIC_KIND[k], (lane: Lane) => ({ input: plantMetric(lane, k) })] as [string, StrictKind, (lane: Lane) => { input?: ReportInput }]),
    ...(["plan", "score", "value", "other"] as const).map((k) => [`${k}, in the text the trace reads`, k, () => ({ strict: plantInTrace(k) })] as [string, StrictKind, () => { strict: Strict }]),
  ];
  for (const lane of LANES) {
    for (const [name, kind, make] of plants) {
      test(`${lane}: ${name} (${kind})`, () => {
        const { input, strict } = make(lane);
        const real = judge(lane, input, strict);
        // The same run with a trace that finds nothing: the loose check alone.
        const loose = judge(lane, input, NONE);
        assert.equal(real.checked.strict, 1, JSON.stringify(real.checked.strictShadow));
        assert.equal(real.checked.strictFailed, 0);
        assert.equal(real.checked.held, "digest_held");
        assert.equal(real.decision.kind, "hold");
        assert.equal(real.held?.strict, 1);
        assert.equal(real.held?.strictFailed, 0);
        const shadow = real.checked.strictShadow!;
        assert.ok(shadow.ok && shadow.shadow.figures.some((f) => f.kind === kind && f.figure === "4,321"), JSON.stringify(shadow));
        reached.add(kind);
        // Nothing masked by the trace: what is served and counted is the loose check's, byte for byte.
        assert.deepEqual(served(real.checked), served(loose.checked));
        assert.match(real.lines[0]!, /; held: yes\.$/);
      });
    }
  }
  test("every kind that counts was reached", () => {
    assert.deepEqual(COUNTED.filter((k) => !reached.has(k)), []);
  });

  for (const lane of LANES) {
    for (const kind of ["readiness", "paths"] as const) {
      test(`${lane}: one in ${kind} holds nothing: released, strict 0`, () => {
        const real = judge(lane, undefined, plantInTrace(kind));
        const shadow = real.checked.strictShadow!;
        assert.ok(shadow.ok && shadow.shadow.byKind[kind]!.untraced === 1);
        assert.deepEqual([real.checked.held, real.checked.strict, real.decision.kind], [null, 0, "release"]);
        assert.match(real.lines[0]!, /\(.*\b(?:readiness|paths) 1\b.*\); held: no\.$/);
      });
    }
  }
});

describe("a trace that fails or runs out of time holds the check: strictFailed 1 (DECISIONS.md 909)", () => {
  for (const lane of LANES) {
    test(`${lane}: a trace that throws`, () => {
      const real = judge(lane, undefined, () => {
        throw new RangeError("planted");
      });
      assert.deepEqual([real.checked.held, real.checked.strict, real.checked.strictFailed, real.decision.kind], ["digest_held", 0, 1, "hold"]);
      assert.deepEqual([real.held?.strict, real.held?.strictFailed], [0, 1]);
      assert.deepEqual(served(real.checked), served(judge(lane).checked));
      assert.deepEqual(real.lines, ["Run hc-strict: Strict trace: couldn't be worked out (RangeError); held: yes."]);
    });

    test(`${lane}: a trace past its budget`, () => {
      let t = 0;
      const real = judge(lane, undefined, (d, r, s, n, _b, _now, nf) => strictShadow(d, r, s, n, 10_000, () => (t += 20_000), nf));
      assert.deepEqual(real.checked.strictShadow, { ok: false, failed: "timeout" });
      assert.deepEqual([real.checked.held, real.checked.strict, real.checked.strictFailed, real.decision.kind], ["digest_held", 0, 1, "hold"]);
      assert.deepEqual([real.held?.strict, real.held?.strictFailed], [0, 1]);
    });
  }
});

describe("a finding's title and a metric's label are never masked: a figure there stays and holds (DECISIONS.md 909 item 3)", () => {
  // A figure the run's data doesn't hold: taken out of the set the loose check reads, as release.test.ts does.
  const PLANTED = 987654;
  const withoutPlanted = (input: ReportInput) => {
    const report = buildReport(input);
    report.dataset = { ...report.dataset, figures: report.dataset.figures.filter((f) => f.value !== PLANTED) };
    return report;
  };
  const input = loaded.automatic.input;

  test("a title: its bytes as written, unmatched, held; before 909 it was masked", () => {
    const target = input.findings.find((f) => f.status === "issue" && f.orgWords?.title)!;
    const title = `${target.title} in ${PLANTED} places`;
    const planted = { ...input, findings: input.findings.map((f) => (f.id === target.id ? { ...f, title, orgWords: { ...f.orgWords, title: markSentence(title, f.orgWords!.title!.spans)! } } : f)) };
    const c = checkedDigest({ input: planted, pseudonyms: loaded.automatic.pseudonyms, inventory: null, madeAt: NOW().toISOString(), build: withoutPlanted, strict: NONE });
    const served = c.digest!.findings.find((f) => f.id === target.id)!;
    assert.equal(served.title, title);
    assert.ok(!served.title.includes(MASK));
    assert.ok(c.unmatched >= 1);
    assert.equal(c.held, "digest_held");
  });

  test("a metric's label: its bytes as written, unmatched, held", () => {
    const target = input.metrics.find((m) => m.orgWords?.label && m.status === "measured")!;
    const label = `${target.label} over ${PLANTED} records`;
    const planted = { ...input, metrics: input.metrics.map((m) => (m.id === target.id ? ({ ...m, label, orgWords: { ...m.orgWords, label: markSentence(label, m.orgWords!.label!.spans)! } } as Metric) : m)) };
    const c = checkedDigest({ input: planted, pseudonyms: loaded.automatic.pseudonyms, inventory: null, madeAt: NOW().toISOString(), build: withoutPlanted, strict: NONE });
    const served = c.digest!.metrics.find((m) => m.id === target.id)!;
    assert.equal(served.label, label);
    assert.ok(c.unmatched >= 1);
    assert.equal(c.held, "digest_held");
  });

  test("any other field is masked as before: a summary's figure is withheld", () => {
    const target = input.findings.find((f) => f.status === "issue" && f.orgWords?.summary)!;
    const summary = `${target.summary} It took ${PLANTED} steps.`;
    const planted = { ...input, findings: input.findings.map((f) => (f.id === target.id ? { ...f, summary, orgWords: { ...f.orgWords, summary: markSentence(summary, f.orgWords!.summary!.spans)! } } : f)) };
    const c = checkedDigest({ input: planted, pseudonyms: loaded.automatic.pseudonyms, inventory: null, madeAt: NOW().toISOString(), build: withoutPlanted, strict: NONE });
    assert.ok(c.digest!.findings.find((f) => f.id === target.id)!.summary.endsWith(`It took ${MASK} steps.`));
    assert.deepEqual([c.masks, c.unmatched, c.held], [1, 0, null]);
  });
});

describe("what the strict trace never reaches (DECISIONS.md 909 item 8)", () => {
  test("a consultant-led run and an ungated scan: no check, no trace, no line, no record", () => {
    for (const lane of LANES) {
      const lines: string[] = [];
      const out = checkedDigests({ runId: "hc-strict", dir: folders[lane], reportInput: loaded[lane].input, pseudonyms: loaded[lane].pseudonyms, inventory: null, automatic: false, gatedPulse: false, wording: false, now: NOW, log: (l) => lines.push(l), strict: () => { throw new Error("never called"); } });
      assert.deepEqual([out.checkedOne, out.checkedPulse, out.shadowRecord, lines], [null, null, null, []]);
    }
  });
});

