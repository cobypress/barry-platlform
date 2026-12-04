import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { SALES_CLOUD_MODULES } from "../../domains/index.ts";
import { runHealthCheck } from "../../engine/run.ts";
import { leftOutNotes } from "../../extract/opportunities.ts";
import type { ReportInput } from "../../narrative/sections.ts";
import { loadRun } from "../../render/render-run.ts";
import { MASK } from "../../render/repair.ts";
import { said, withOrgWords } from "../../engine/org-words.ts";
import type { RunDigest } from "../../schemas/digest.ts";
import { tempDir } from "../../testing/harness.ts";
import { loadCalibration, syntheticProvider } from "../../testing/replay.ts";
import { Simulator, SYNTHETIC_RECORDS } from "../../testing/simulator.ts";
import * as org from "../../testing/synthetic-org.ts";
import { checkedDigest } from "../checked.ts";
import { isStepNote } from "../step-notes.ts";

// Decision 920 (KAN-188): a step's note on the deals read ("1 deal couldn't be read and is left out.", decision
// 916's "1 deal has an Amount too large...") went on about 80 metrics and was withheld on each of a run with no
// marks stored, so the digest's masks rose from 95 to 168. It is served as ours now, its count traced, and
// nothing else on those metrics is served differently; a note-shaped text with an org word in it still isn't.

type Pipeline = typeof org.pipeline;
type Deal = Pipeline["opportunities"][number];

async function runWith(change: (deals: Deal[]) => void) {
  const pipeline = structuredClone(org.pipeline) as Pipeline;
  change(pipeline.opportunities.filter((o) => !o.IsClosed));
  const res = await runHealthCheck({ provider: syntheticProvider, calibration: loadCalibration(), modules: SALES_CLOUD_MODULES, outDir: tempDir(), now: new Date(org.AS_OF), transport: new Simulator({ records: { ...SYNTHETIC_RECORDS, pipeline } }), connectedUser: org.CONNECTED_USER, log: () => {} });
  const { input, pseudonyms } = loadRun(res.dir);
  const file = (name: string) => JSON.parse(readFileSync(join(res.dir, name), "utf8"));
  const check = (i: ReportInput = input) => checkedDigest({ input: i, pseudonyms, inventory: null, madeAt: "2026-11-24T09:00:00.000Z", named: file("named-values.json"), notFigures: file("not-figures.json") });
  return { input, check, checked: check() };
}

const plain = await runWith(() => {});
const big = await runWith((open) => void (open[0]!.Amount = 2e15));
const unread = await runWith((open) => void ((open[0] as { IsClosed: unknown }).IsClosed = "maybe"));
const many = await runWith((open) => {
  for (const d of open.slice(0, 2)) (d as { IsClosed: unknown }).IsClosed = "maybe";
  for (const d of open.slice(2, 4)) d.Amount = 3e15;
});

const NOTES = {
  big: ["1 deal has an Amount too large to be a real figure, so we count it as having no amount."],
  unread: ["1 deal couldn't be read and is left out."],
  many: ["2 deals have an Amount too large to be a real figure, so we count them as having no amount.", "2 deals couldn't be read and are left out."],
};

/** Each metric's texts as served, with the step's notes taken out. */
const withoutNotes = (d: RunDigest, notes: string[]) =>
  d.metrics.map((m) => (m.status === "measured" ? { id: m.id, assumptions: m.assumptions.filter((a) => !notes.includes(a)), exclusions: m.exclusions } : { id: m.id, reason: m.reason }));

describe("a step's note is served as ours (DECISIONS.md 920)", () => {
  test("the plain run: 95 masks, as released", () => {
    assert.equal(plain.checked.masks, 95);
    assert.equal(plain.checked.strict, 0);
  });

  for (const [name, run] of [["big", big], ["unread", unread], ["many", many]] as const) {
    test(`${name}: the same masks as the run with no note, the note served on metrics and findings, nothing else changed`, () => {
      const notes = NOTES[name];
      const { checked, input } = run;
      for (const note of notes) assert.ok(input.metrics.some((m) => m.status === "measured" && m.assumptions.includes(note)), note);
      assert.equal(checked.masks, plain.checked.masks);
      assert.equal(checked.unmatched, plain.checked.unmatched);
      assert.equal(checked.unmarked, plain.checked.unmarked);
      // The strict trace reads the count as the metric's and the finding's own: nothing more untraced.
      assert.ok(checked.strictShadow?.ok);
      assert.equal(checked.strict, plain.checked.strict);
      assert.equal(checked.strictShadow.shadow.untraced, plain.checked.strictShadow!.ok ? plain.checked.strictShadow!.shadow.untraced : -1);
      const d = checked.digest!;
      for (const note of notes) {
        const onMetrics = input.metrics.filter((m) => m.status === "measured" && m.assumptions.includes(note)).map((m) => m.id);
        const served = d.metrics.filter((m) => m.status === "measured" && m.assumptions.includes(note)).map((m) => m.id);
        assert.deepEqual(served, onMetrics.filter((id) => d.metrics.some((m) => m.id === id)));
        assert.ok(served.length > 60, `${served.length}`);
        assert.ok(d.findings.some((f) => f.summary.includes(note)), "on findings too");
      }
      // Every other text on every metric is served as it is with no note.
      assert.deepEqual(withoutNotes(d, notes), withoutNotes(plain.checked.digest!, []));
    });
  }
});

describe("nothing from the org becomes servable", () => {
  const NOTE = NOTES.big[0]!;
  /** The big run with its note, on every metric, swapped for another text. */
  const planted = (text: string): ReportInput => ({ ...big.input, metrics: big.input.metrics.map((m) => (m.status === "measured" ? { ...m, assumptions: m.assumptions.map((a) => (a === NOTE ? text : a)) } : m)) });
  const servedCount = (d: RunDigest, text: string) => d.metrics.filter((m) => m.status === "measured" && m.assumptions.includes(text)).length;

  for (const text of [
    "1 deal in Negotiation has an Amount too large to be a real figure, so we count it as having no amount.",
    "1 deal of Mark Example's couldn't be read and is left out.",
    "Negotiation deals couldn't be read and are left out.",
    "1 deal couldn't be read and is left out. Mark Example",
  ]) {
    test(`withheld: ${text}`, () => {
      const c = big.check(planted(text));
      assert.equal(servedCount(c.digest!, text), 0);
      assert.ok(c.digest!.metrics.some((m) => m.status === "measured" && m.assumptions.includes(MASK)));
    });
  }

  // The engine puts a step's note on a measured metric's assumptions alone (evaluate.ts:529): anywhere else it is read as before.
  test("the note as a metric's label, definition, exclusion or reason is withheld, as on the base", () => {
    const measured = big.input.metrics.find((m) => m.status === "measured" && m.assumptions.includes(NOTE))!;
    const notMeasured = big.input.metrics.find((m) => m.status === "not_measurable")!;
    for (const change of [{ label: NOTE }, { definition: NOTE }, { exclusions: [NOTE] }] as Array<{ label?: string; definition?: string; exclusions?: string[] }>) {
      const input = { ...big.input, metrics: big.input.metrics.map((m) => (m.id === measured.id ? { ...m, ...change, assumptions: m.assumptions.filter((a) => a !== NOTE) } : m)) };
      const m = big.check(input).digest!.metrics.find((x) => x.id === measured.id);
      const [key] = Object.keys(change) as Array<"label" | "definition" | "exclusions">;
      // A label is never masked (909): one that can't be marked leaves its metric out whole.
      const text = m === undefined ? undefined : key === "exclusions" ? (m.status === "measured" ? m.exclusions[0] : undefined) : m[key];
      assert.notEqual(text, NOTE, key);
    }
    const input = { ...big.input, metrics: big.input.metrics.map((m) => (m.id === notMeasured.id ? { ...m, reason: NOTE } : m)) };
    const m = big.check(input).digest!.metrics.find((x) => x.id === notMeasured.id);
    assert.ok(m === undefined || (m.status === "not_measurable" && m.reason !== NOTE));
  });

  test("the note said in the analysis the digest is made in keeps said's own marks, as engineOwn holds it", () => {
    // Never so in the worker, which makes the digest outside any analysis; here said's ledger holds the note, so it isn't read by its words.
    const inside = withOrgWords(() => {
      const made = said`1 deal has an Amount too large to be a real figure, so we count it as having no amount.`;
      assert.equal(made, NOTE);
      return big.check();
    });
    assert.equal(servedCount(inside.digest!, NOTE), 0);
    assert.ok(inside.masks > big.checked.masks, `${inside.masks}`);
  });

  test("the note itself, where the org chose a value equal to it, is withheld", () => {
    const input = { ...big.input, calibration: { ...big.input.calibration, stages: big.input.calibration.stages.map((s, i) => (i === 0 ? { ...s, name: NOTE } : s)) } };
    assert.equal(servedCount(big.check(input).digest!, NOTE), 0);
  });
});

describe("isStepNote", () => {
  test("holds the sentences leftOutNotes writes, for every kind and count", () => {
    for (const n of [1, 2, 9, 999, 1000, 1234, 1_234_567]) {
      for (const extract of [{ amountsTooLarge: n }, { leftOut: { deals: n } }, { leftOut: { history: n } }]) {
        const [note] = leftOutNotes(extract);
        assert.ok(note && isStepNote(note), `${n} ${note}`);
      }
    }
  });

  test("anything else is not one", () => {
    for (const text of [
      "0 deals couldn't be read and are left out.",
      "01 deal couldn't be read and is left out.",
      "1 deals couldn't be read and are left out.",
      "2 deal couldn't be read and is left out.",
      "1.5 deals couldn't be read and are left out.",
      "-1 deal couldn't be read and is left out.",
      "1234 deals couldn't be read and are left out.",
      "1,23 deals couldn't be read and are left out.",
      " 1 deal couldn't be read and is left out.",
      "1 deal couldn't be read and is left out",
      "1 deal couldn't be read and is left out. ",
      "Negotiation deal couldn't be read and is left out.",
      "1 Negotiation deal couldn't be read and is left out.",
    ]) assert.equal(isStepNote(text), false, text);
  });
});
