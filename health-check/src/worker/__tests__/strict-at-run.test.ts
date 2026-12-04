import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { checkedDigest, digestTextsAt, marksOf, TEXT_SLOTS } from "../../digest/checked.ts";
import { linesOf, ownerOf, shadowLines, STRICT_SHADOW_FILE, type StrictShadow } from "../../digest/strict.ts";
import { MAX_SHADOW_OWNERS, OWNER_ID_MAX, shadowOwner, STRICT_KINDS } from "../../digest/strict-ids.ts";
import { ADOPTION_METRIC_IDS } from "../../domains/adoption/index.ts";
import { AI_METRIC_IDS } from "../../domains/configuration/ai.ts";
import { DOCUMENTED_METRIC_IDS } from "../../domains/configuration/documented.ts";
import { PROCESS_METRIC_IDS } from "../../domains/historic-pipeline/process.ts";
import { ALL_MODULES } from "../../domains/index.ts";
import { PATH_INSIGHTS_RULE } from "../../domains/scoring.ts";
import { SERVICE_OPERATIONS_METRIC_IDS } from "../../domains/service/index.ts";
import { INVESTMENT_METRIC_IDS } from "../../domains/utilisation/investment.ts";
import { PILLARS } from "../../narrative/readiness.ts";
import { buildReport } from "../../narrative/sections.ts";
import { ACCOUNT_ENGAGEMENT_DOMAINS, CPQ_DOMAINS, SALES_CLOUD_DOMAINS, SERVICE_CLOUD_DOMAINS } from "../../schemas/common.ts";
import { SURVEY_METRIC_IDS } from "../../survey/summary.ts";
import { markSentence } from "../../engine/org-words.ts";
import { automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { loadRecording, ReplayTransport } from "../../testing/replay.ts";
import { Simulator } from "../../testing/simulator.ts";
import { ORG_ID } from "../../testing/synthetic-org.ts";
import { automatic, base, folderStrict, MADE_AT } from "../../digest/__tests__/readiness-scenarios.ts";
import { PostgresWorkerStore, RUN_STRICT_SHADOW_MIGRATION, RUN_STRICT_SHADOW_SQL, type SqlPool, type SqlResult } from "../postgres-store.ts";
import { keepStrictShadow, keptStrictShadow } from "../run-job.ts";
import { STRICT_SHADOW_COLUMN_MAX, StrictShadowAtRun } from "../strict-at-run.ts";
import { createJobHandler } from "../worker.ts";
import { baseDeps, consoleRun, RUN_ID, runInput, syntheticConnection } from "./helpers.ts";

// The strict trace's shadow on the run's own row (DECISIONS.md 812): exactly
// what the two log lines say, ids and counts, made by the same code; or the
// failure's word. Never a figure as written, a word of the org's or a name.
// Written on an automatic run and a gated pulse after the file, never on a
// consultant-led run; a database without the column costs the run nothing.

const AT = "2026-12-02T10:00:00.000Z";
const counts = (r: StrictShadowAtRun) => {
  assert.ok(!("failed" in r), JSON.stringify(r));
  return r;
};
/** The record without its version and time: what the lines are made from. */
const summaryOf = (r: StrictShadowAtRun) => {
  const { version: _v, at: _a, ...rest } = counts(r);
  return rest;
};

/** A run whose summary quotes the org's words, digits among them, and plants a figure of its own, as 775's test does. */
const HOSTILE = "Acme Holdings 4,321 Ltd Stage9 of 12";
const ORG_TEXT = /Acme|Holdings|Stage9|4,321|9,876|of 12|Ltd/;
function hostileRun() {
  const first = base.findings.filter((f) => f.status === "issue" && f.orgWords?.summary)[0]!;
  const text = `${HOSTILE} has 9,876 open deals.`;
  const input = { ...base, findings: base.findings.map((f) => (f.id === first.id ? { ...f, summary: text, orgWords: { ...f.orgWords, summary: markSentence(text, [{ start: 0, end: HOSTILE.length }])! } } : f)) };
  return checkedDigest({ input, pseudonyms: automatic.pseudonyms, inventory: null, madeAt: MADE_AT, ...folderStrict });
}
const hostile = hostileRun();
const hostileShadow = (hostile.strictShadow as { ok: true; shadow: StrictShadow }).shadow;

const valid = (): StrictShadowAtRun => ({
  version: 1,
  at: AT,
  checked: 10,
  untraced: 3,
  byKind: { summary: { checked: 6, untraced: 2 }, paths: { checked: 4, untraced: 1 } },
  byOwner: [{ id: "dq.stale-leads", untraced: 2 }, { id: "other", untraced: 1 }],
  currentMasks: 0,
  wouldHold: false,
});

describe("the record's schema: exactly the two forms of DECISIONS.md 812", () => {
  test("accepts the counts and the failure, nulls where there's no current check", () => {
    assert.ok(StrictShadowAtRun.safeParse(valid()).success);
    assert.ok(StrictShadowAtRun.safeParse({ ...valid(), byKind: {}, byOwner: [], checked: 0, untraced: 0, currentMasks: null, wouldHold: null }).success);
    assert.ok(StrictShadowAtRun.safeParse({ version: 1, at: AT, failed: "timeout" }).success);
    assert.ok(StrictShadowAtRun.safeParse({ version: 1, at: AT, failed: "RangeError" }).success);
    for (const k of STRICT_KINDS) assert.ok(StrictShadowAtRun.safeParse({ ...valid(), byKind: { [k]: { checked: 1, untraced: 0 } } }).success, k);
  });

  test("refuses any other key, at any level, and a mix of the two forms", () => {
    const refused = (v: unknown, why: string) => assert.equal(StrictShadowAtRun.safeParse(v).success, false, why);
    refused({ ...valid(), figures: [] }, "a figures key");
    refused({ ...valid(), failed: "timeout" }, "both forms");
    refused({ version: 1, at: AT, failed: "timeout", checked: 1 }, "failure with a count");
    refused({ ...valid(), byKind: { headline: { checked: 1, untraced: 0 } } }, "a kind not the strict check's");
    refused({ ...valid(), byKind: { summary: { checked: 1, untraced: 0, figure: "4,321" } } }, "a key in a kind");
    refused({ ...valid(), byOwner: [{ id: "dq.stale-leads", untraced: 1, figure: "4,321" }] }, "a key in an owner");
    refused({ ...valid(), version: 2 }, "another version");
    refused({ ...valid(), at: "yesterday" }, "a time that isn't one");
    const { wouldHold: _w, ...short } = valid() as Extract<StrictShadowAtRun, { checked: number }>;
    refused(short, "a key missing");
  });

  test("refuses an id that is figure-like, the org's, too long, or not OWNER-shaped; only ours or other", () => {
    for (const id of ["hist.4321", "dq.stale-leads-2", "a.4,321", "Acme Holdings", "Stage9", "acme", "4321", "", "dq.Stale", "dq stale", "x".repeat(10) + "." + "y".repeat(OWNER_ID_MAX)]) {
      assert.equal(StrictShadowAtRun.safeParse({ ...valid(), byOwner: [{ id, untraced: 1 }] }).success, false, id);
    }
    for (const id of ["other", "dq.stale-leads", "readiness:data", "areas:security", "plan:phases", "a." + "b".repeat(OWNER_ID_MAX - 2)]) {
      assert.ok(StrictShadowAtRun.safeParse({ ...valid(), byOwner: [{ id, untraced: 1 }] }).success, id);
    }
  });

  test("refuses more than 100 owners, an owner with none untraced, a negative, fractional or unsafe count, and a failure that isn't a word", () => {
    const owners = (n: number) => Array.from({ length: n }, (_, i) => ({ id: `r.${String.fromCharCode(97 + (i % 26))}${String.fromCharCode(97 + Math.floor(i / 26))}`, untraced: 1 }));
    assert.ok(StrictShadowAtRun.safeParse({ ...valid(), byOwner: owners(MAX_SHADOW_OWNERS) }).success);
    assert.equal(StrictShadowAtRun.safeParse({ ...valid(), byOwner: owners(MAX_SHADOW_OWNERS + 1) }).success, false);
    for (const bad of [-1, 1.5, Number.MAX_SAFE_INTEGER + 1, Number.NaN, Infinity]) {
      assert.equal(StrictShadowAtRun.safeParse({ ...valid(), checked: bad }).success, false, `checked ${bad}`);
      assert.equal(StrictShadowAtRun.safeParse({ ...valid(), untraced: bad }).success, false, `untraced ${bad}`);
      assert.equal(StrictShadowAtRun.safeParse({ ...valid(), currentMasks: bad }).success, false, `masks ${bad}`);
      assert.equal(StrictShadowAtRun.safeParse({ ...valid(), byKind: { summary: { checked: bad, untraced: 0 } } }).success, false, `kind ${bad}`);
      assert.equal(StrictShadowAtRun.safeParse({ ...valid(), byOwner: [{ id: "other", untraced: bad }] }).success, false, `owner ${bad}`);
    }
    assert.equal(StrictShadowAtRun.safeParse({ ...valid(), byOwner: [{ id: "other", untraced: 0 }] }).success, false);
    for (const failed of ["Acme 4,321", "Error2", "", "timeout because", "x".repeat(41)]) assert.equal(StrictShadowAtRun.safeParse({ version: 1, at: AT, failed }).success, false, failed);
  });

  test("the largest record a run can make is well under the column's 16,000 characters", () => {
    // Every kind and count at the most the schema allows, 100 owners at the longest id it allows, the longest time.
    const big = Number.MAX_SAFE_INTEGER;
    const longest = (i: number) => `r.${String.fromCharCode(97 + (i % 26))}${String.fromCharCode(97 + Math.floor(i / 26))}${"z".repeat(OWNER_ID_MAX - 4)}`;
    const record = {
      version: 1,
      at: "2026-12-02T10:00:00.123456789Z",
      checked: big,
      untraced: big,
      byKind: Object.fromEntries(STRICT_KINDS.map((k) => [k, { checked: big, untraced: big }])),
      byOwner: Array.from({ length: MAX_SHADOW_OWNERS }, (_, i) => ({ id: longest(i), untraced: big })),
      currentMasks: big,
      wouldHold: false,
    };
    assert.ok(StrictShadowAtRun.safeParse(record).success, "the schema allows it: so it is the largest");
    const json = JSON.stringify(record);
    // Postgres prints jsonb with a space after every colon and comma: the longer of the two.
    const jsonb = json.replace(/([:,])/g, "$1 ");
    assert.ok(jsonb.length < STRICT_SHADOW_COLUMN_MAX, String(jsonb.length));
    assert.equal(json.length, 11_638);
    assert.equal(jsonb.length, 12_143);
    // One character more in any id, one more owner, or a count past the safest whole number is refused.
    assert.equal(StrictShadowAtRun.safeParse({ ...record, byOwner: [{ id: longest(0) + "z", untraced: 1 }] }).success, false);
    assert.equal(StrictShadowAtRun.safeParse({ ...record, at: "2026-12-02T10:00:00.12345678901234567890Z" }).success, false);
  });
});

describe("the record is the log lines: made from one summary (DECISIONS.md 812)", () => {
  test("every number and id in the lines is in the record, and every count and id in the record is in the lines", () => {
    const dir = mkdtempSync(join(tmpdir(), "hc-shadow-row-"));
    const lines: string[] = [];
    const record = keepStrictShadow(dir, "hc-run", hostile.strictShadow, (l) => lines.push(l), { masks: hostile.masks, held: hostile.held }, AT)!;
    assert.ok(StrictShadowAtRun.safeParse(record).success);
    const r = counts(record);
    assert.deepEqual(lines, shadowLines("hc-run", hostileShadow, { masks: hostile.masks, held: hostile.held }));
    assert.deepEqual(lines, linesOf("hc-run", summaryOf(record)));
    // The first line, read back into the record's own fields. Before 909 it was "strict trace would mask N of M figures (...);
    // current check masks N; would hold: yes|no." The loose check's masks are in the record (currentMasks) and the hold's counts, not the line.
    const [, untraced, checked, kinds, hold] = lines[0]!.match(/^Run hc-run: Strict trace: (\d+) of (\d+) figures untraced(?: \(([^)]*)\))?; held: (yes|no)\.$/)!;
    assert.equal(r.untraced, Number(untraced));
    assert.equal(r.checked, Number(checked));
    assert.equal(r.currentMasks, hostile.masks);
    assert.equal(r.wouldHold, hold === "yes");
    assert.equal(r.wouldHold, hostile.held === "digest_held" && hostile.strict > 0);
    const lineKinds = (kinds ?? "").split(", ").filter(Boolean).map((p) => p.split(" "));
    assert.deepEqual(lineKinds, STRICT_KINDS.filter((k) => r.byKind[k]?.untraced).map((k) => [k, String(r.byKind[k]!.untraced)]));
    // Every kind the shadow read is in the record, with both counts, and no other.
    assert.deepEqual(Object.keys(r.byKind), STRICT_KINDS.filter((k) => hostileShadow.byKind[k]));
    for (const k of STRICT_KINDS) if (hostileShadow.byKind[k]) assert.deepEqual(r.byKind[k], hostileShadow.byKind[k]);
    // The second line: the owners, in order, exactly.
    const owners = lines[1]!.replace(/^Run hc-run: strict trace untraced by rule: /, "").replace(/\.$/, "").split(", ").map((p) => p.split(" "));
    assert.deepEqual(owners, r.byOwner.map((o) => [o.id, String(o.untraced)]));
    // Nothing of the org's: not in the lines, not in the record; the file keeps the figure as written.
    assert.doesNotMatch(JSON.stringify(record) + lines.join("\n"), ORG_TEXT);
    assert.ok(readFileSync(join(dir, STRICT_SHADOW_FILE), "utf8").includes("9,876"));
  });

  test("an owner that isn't one of ours is counted under other, never named; past 100 owners the rest are added there, and the counts still sum to untraced", () => {
    const ids = Array.from({ length: 150 }, (_, i) => `rule.r${String.fromCharCode(97 + (i % 26))}${String.fromCharCode(97 + Math.floor(i / 26))}`);
    const figures = [
      ...ids.flatMap((id, i) => Array.from({ length: 1 + (i % 5) }, () => ({ ruleId: id, kind: "summary" as const, figure: "1" }))),
      { ruleId: "Acme Holdings 4,321", kind: "summary" as const, figure: "4,321" },
      { ruleId: "hist.q3", kind: "summary" as const, figure: "2" },
      { ruleId: "readiness:" + "x".repeat(OWNER_ID_MAX), kind: "readiness" as const, figure: "3" },
    ];
    const shadow: StrictShadow = { version: 1, checked: figures.length + 5, untraced: figures.length, byKind: { summary: { checked: figures.length + 4, untraced: figures.length - 1 }, readiness: { checked: 1, untraced: 1 } }, figures };
    const lines: string[] = [];
    const r = counts(keepStrictShadow(mkdtempSync(join(tmpdir(), "hc-shadow-row-")), "hc-run", { ok: true, shadow }, (l) => lines.push(l), { masks: 2, held: null }, AT)!);
    assert.equal(r.byOwner.length, MAX_SHADOW_OWNERS);
    assert.equal(r.byOwner.reduce((n, o) => n + o.untraced, 0), r.untraced);
    // The three not ours, and the 150 ranked past the 99 most: all under other.
    const ranked = ids.map((id, i) => ({ id, untraced: 1 + (i % 5) })).sort((a, b) => b.untraced - a.untraced || a.id.localeCompare(b.id));
    assert.deepEqual(r.byOwner.find((o) => o.id === "other"), { id: "other", untraced: 3 + ranked.slice(99).reduce((n, o) => n + o.untraced, 0) });
    assert.deepEqual(r.byOwner.filter((o) => o.id !== "other").map((o) => o.id), ranked.slice(0, 99).map((o) => o.id).sort((a, b) => ranked.findIndex((o) => o.id === a) - ranked.findIndex((o) => o.id === b)));
    // Most first, then by id.
    for (let i = 1; i < r.byOwner.length; i++) {
      const [a, b] = [r.byOwner[i - 1]!, r.byOwner[i]!];
      assert.ok(a.untraced > b.untraced || (a.untraced === b.untraced && a.id.localeCompare(b.id) < 0), `${a.id} before ${b.id}`);
    }
    assert.deepEqual(lines, linesOf("hc-run", summaryOf(r)));
    assert.doesNotMatch(JSON.stringify(r) + lines.join("\n"), /Acme|4,321|q3|xxxx/);
    // Held by the strict trace: any figure in a kind but readiness and paths (909; before, the masks added to the current check's past 10).
    assert.equal(r.wouldHold, true);
    assert.equal(counts(keepStrictShadow(mkdtempSync(join(tmpdir(), "hc-shadow-row-")), "hc-run", { ok: true, shadow: { ...shadow, byKind: { readiness: { checked: 99, untraced: 99 }, paths: { checked: 9, untraced: 9 } } } }, () => {}, { masks: 2, held: null }, AT)!).wouldHold, false);
  });

  test("under 100 owners too, one that isn't ours is counted under other, never named, in the line and the record alike", () => {
    const figures = [
      ...Array.from({ length: 5 }, () => ({ ruleId: "Acme Holdings 4,321", kind: "summary" as const, figure: "4,321" })),
      { ruleId: "hist.q3", kind: "summary" as const, figure: "2" },
      { ruleId: "dq.stale-leads", kind: "title" as const, figure: "7" },
    ];
    const shadow: StrictShadow = { version: 1, checked: 9, untraced: 7, byKind: { summary: { checked: 7, untraced: 6 }, title: { checked: 2, untraced: 1 } }, figures };
    const lines: string[] = [];
    const r = counts(keepStrictShadow(mkdtempSync(join(tmpdir(), "hc-shadow-row-")), "hc-run", { ok: true, shadow }, (l) => lines.push(l), { masks: 0, held: null }, AT)!);
    assert.deepEqual(r.byOwner, [{ id: "other", untraced: 6 }, { id: "dq.stale-leads", untraced: 1 }]);
    assert.equal(lines[1], "Run hc-run: strict trace untraced by rule: other 6, dq.stale-leads 1.");
  });

  test("every owner the strict check can name is named as it is, past five run-wide blocks: the longest is 39 characters", () => {
    // Every owner ownerOf can give: a finding's rule, a metric, a readiness pillar, an area, and each run-wide block by its path.
    const digest = hostile.digest!;
    const report = buildReport(base);
    const rules = [...ALL_MODULES.flatMap((m) => m.rules.map((r) => r.id)), PATH_INSIGHTS_RULE];
    const metrics = [...base.metrics.map((m) => m.id), ...AI_METRIC_IDS, ...ADOPTION_METRIC_IDS, ...DOCUMENTED_METRIC_IDS, ...INVESTMENT_METRIC_IDS, ...PROCESS_METRIC_IDS, ...SERVICE_OPERATIONS_METRIC_IDS, ...SURVEY_METRIC_IDS];
    const readiness = Object.keys(PILLARS).map((k) => `readiness:${k}`);
    const domains = [...SALES_CLOUD_DOMAINS, ...SERVICE_CLOUD_DOMAINS, ...CPQ_DOMAINS, ...ACCOUNT_ENGAGEMENT_DOMAINS, ...ALL_MODULES.map((m) => m.id), ...digest.areas.map((a) => a.domain)];
    const areas = domains.map((d) => `areas:${d}`);
    const perItem = /^(?:findings|metrics|areas)\[\]\.|^readiness\.pillars\[\]\.|^paths\.insights\[\]\./;
    const runWide = Object.keys(TEXT_SLOTS).filter((p) => !perItem.test(p)).map((path) => ownerOf(digest, report, { path, at: [], text: "" }));
    const ours = new Set([...rules, ...metrics, ...readiness, ...areas, ...runWide]);
    assert.ok(metrics.length > 80 && readiness.length === 6 && runWide.length > 10, "each kind of owner is read");
    // Every owner a real run's texts are given is among them.
    for (const t of digestTextsAt(digest)) if (marksOf(digest, t) && t.text !== "") assert.ok(ours.has(ownerOf(digest, report, t)), ownerOf(digest, report, t));
    // Five run-wide blocks have a capital in their path, and so are counted under "other" today (reported, DECISIONS.md 812 names them).
    const folded = [...ours].filter((id) => shadowOwner(id) !== id).sort();
    assert.deepEqual(folded, ["editionNote:text", "paths:notStated", "plan:hoursTotal", "value:currencyNote", "value:currencySuggested"]);
    for (const id of ours) if (!folded.includes(id)) assert.equal(shadowOwner(id), id, id);
    // The longest is a metric's: OWNER_ID_MAX keeps every one, with room.
    const longest = [...ours].reduce((a, b) => (b.length > a.length ? b : a));
    assert.deepEqual([longest, longest.length], ["historic.win_rate_including_no_decision", 39]);
    assert.ok(longest.length <= OWNER_ID_MAX);
  });
});

describe("a shadow that failed, or none at all (DECISIONS.md 812)", () => {
  test("a failure stores the word its line gives; none stores nothing", () => {
    for (const [failed, word] of [["timeout", "timeout"], ["RangeError", "RangeError"], ["string", "string"], ["Acme 4,321", "other"]] as const) {
      const lines: string[] = [];
      const record = keepStrictShadow(mkdtempSync(join(tmpdir(), "hc-shadow-row-")), "hc-run", { ok: false, failed }, (l) => lines.push(l), undefined, AT);
      assert.deepEqual(record, { version: 1, at: AT, failed: word });
      assert.deepEqual(lines, [`Run hc-run: Strict trace: couldn't be worked out (${word}); held: yes.`]);
    }
    const lines: string[] = [];
    assert.equal(keepStrictShadow(mkdtempSync(join(tmpdir(), "hc-shadow-row-")), "hc-run", undefined, (l) => lines.push(l)), null);
    assert.deepEqual(lines, []);
  });

  // The trace was worked out (strictFailed 0), so no record says it failed (909 review): none is kept, and the reason is the record's.
  test("counts the console couldn't read are never the record: the file is kept, no record, and the reason is \"invalid\" as its line says", () => {
    const lines: string[] = [];
    const dir = mkdtempSync(join(tmpdir(), "hc-shadow-row-"));
    const kept = keptStrictShadow(dir, "hc-run", { ok: true, shadow: { ...hostileShadow, checked: -1 } }, (l) => lines.push(l), undefined, AT);
    assert.deepEqual(kept, { record: null, notKept: "invalid" });
    assert.match(lines.at(-1)!, /couldn't be recorded on the run \(invalid\)/);
    assert.ok(readFileSync(join(dir, STRICT_SHADOW_FILE), "utf8").length > 0);
  });

  test("a shadow that couldn't be kept: no record, the reason the line says; counts already said stay the record", () => {
    const lines: string[] = [];
    const broken = { ok: true as const, shadow: { ...hostileShadow, checked: 1n as unknown as number } };
    const lost = keptStrictShadow(mkdtempSync(join(tmpdir(), "hc-shadow-row-")), "hc-run", broken, (l) => lines.push(l), undefined, AT);
    assert.deepEqual(lost, { record: null, notKept: "TypeError" });
    assert.match(lines.at(-1)!, /couldn't be kept \(TypeError\)/);
    // A folder that can't be written: the lines were said, and the record is them.
    const said: string[] = [];
    const kept = keepStrictShadow("/nonexistent/hc-shadow", "hc-run", hostile.strictShadow, (l) => said.push(l), { masks: 0, held: null }, AT)!;
    assert.deepEqual(said.slice(0, 2), linesOf("hc-run", summaryOf(kept)));
    assert.match(said.at(-1)!, /couldn't be kept \(Error\)/);
  });
});

class Pool implements SqlPool {
  readonly statements: Array<{ text: string; values: unknown[] }> = [];
  readonly fail: string | undefined;
  constructor(fail?: string) {
    this.fail = fail;
  }
  async query(text: string, values: unknown[] = []): Promise<SqlResult> {
    this.statements.push({ text, values });
    if (this.fail) throw Object.assign(new Error(`refused: ${String(values[1])}`), { code: this.fail });
    return { rows: [], rowCount: 1 };
  }
  async connect(): Promise<never> {
    throw new Error("not used");
  }
}

describe("the Postgres store's write (DECISIONS.md 812)", () => {
  test("one UPDATE of the one column, the record as JSON", async () => {
    const pool = new Pool();
    assert.equal(await new PostgresWorkerStore(pool).recordRunStrictShadow(RUN_ID, valid()), true);
    assert.deepEqual(pool.statements, [{ text: RUN_STRICT_SHADOW_SQL, values: [RUN_ID, JSON.stringify(valid())] }]);
    assert.equal(RUN_STRICT_SHADOW_SQL, `UPDATE "HealthCheckRun" SET "strictShadow" = $2::jsonb WHERE "id" = $1`);
    assert.equal(RUN_STRICT_SHADOW_MIGRATION, "20261223_health_check_run_strict_shadow.sql");
  });

  test("no column (42703): false, never throws, said once with the migration, never a value", async () => {
    const lines: string[] = [];
    const store = new PostgresWorkerStore(new Pool("42703"), { log: (l) => lines.push(l) });
    for (let i = 0; i < 3; i++) assert.equal(await store.recordRunStrictShadow(RUN_ID, valid()), false);
    assert.equal(lines.length, 1);
    assert.match(lines[0]!, /no "strictShadow" column yet[\s\S]*20261223_health_check_run_strict_shadow\.sql/);
    assert.doesNotMatch(lines[0]!, /refused|dq\.stale/);
  });

  test("any other error: false, by its SQLSTATE alone; a record the console couldn't read is never sent", async () => {
    const lines: string[] = [];
    assert.equal(await new PostgresWorkerStore(new Pool("57014"), { log: (l) => lines.push(l) }).recordRunStrictShadow(RUN_ID, valid()), false);
    assert.match(lines[0]!, /SQLSTATE 57014/);
    const pool = new Pool();
    const bad = { ...valid(), byOwner: [{ id: "Acme 4,321", untraced: 1 }] } as StrictShadowAtRun;
    assert.equal(await new PostgresWorkerStore(pool, { log: () => {} }).recordRunStrictShadow(RUN_ID, bad), false);
    assert.equal(pool.statements.length, 0);
  });

  test("nothing else the Postgres store writes names the column, and the worker never reads it", () => {
    const source = readFileSync(new URL("../postgres-store.ts", import.meta.url), "utf8");
    assert.equal(source.match(/"strictShadow"/g)?.length, 3, "RUN_STRICT_SHADOW_SQL, its 42703 line and the migration's comment alone");
    assert.equal(source.match(/"strictShadow"\s*=/g)?.length, 1, "RUN_STRICT_SHADOW_SQL alone sets it");
    assert.doesNotMatch(source, /SELECT[^`]*"strictShadow"/);
  });
});

describe("the worker writes it on an automatic run and a gated pulse, never on a consultant-led one (DECISIONS.md 812)", () => {
  const ORG15 = ORG_ID.slice(0, 15);
  const ON = { on: true };

  async function automaticRun(setup: (deps: ReturnType<typeof baseDeps>) => void = () => {}) {
    const deps = baseDeps({ dataTransport: new Simulator(), automatic: ON });
    deps.store.addRun(runInput({ run: consoleRun({ reviewMode: "automatic" }), calibration: await automaticSyntheticCalibration(), intake: null, answers: [] }));
    await deps.tokens.save(syntheticConnection());
    setup(deps);
    const outcome = await createJobHandler(deps)({ kind: "run", runId: RUN_ID }, { final: false });
    return { deps, outcome };
  }

  test("an automatic run: the record, as its log lines say, after the file", async () => {
    const { deps, outcome } = await automaticRun();
    assert.equal(outcome.outcome, "done", outcome.detail);
    const record = deps.store.strictShadowAtRun.get(RUN_ID)!;
    assert.ok(record, "recorded");
    const said = deps.lines.filter((l) => l.toLowerCase().startsWith(`run ${RUN_ID}: strict trace`));
    assert.ok(said.length >= 1);
    assert.deepEqual(said, linesOf(RUN_ID, summaryOf(record)));
    // The worker's own clock.
    assert.equal(record.at, deps.now!().toISOString());
    const file = JSON.parse(readFileSync(join(deps.store.runs.get(RUN_ID)!.runDir!, STRICT_SHADOW_FILE), "utf8")) as StrictShadow;
    assert.equal(counts(record).untraced, file.untraced);
  });

  test("without the column, or a store that throws or hangs: the run is done just the same, and says so once", async () => {
    const plain = await automaticRun();
    for (const [name, setup] of [
      ["no column", (d: ReturnType<typeof baseDeps>) => void (d.store.strictShadowColumn = false)],
      ["throws 42703", (d: ReturnType<typeof baseDeps>) => void (d.store.recordRunStrictShadow = async () => Promise.reject(Object.assign(new Error('column "strictShadow" does not exist'), { code: "42703" })))],
      ["throws at once", (d: ReturnType<typeof baseDeps>) => void (d.store.recordRunStrictShadow = (() => { throw new Error("boom"); }) as never)],
      ["hangs", (d: ReturnType<typeof baseDeps>) => void ((d.store.recordRunStrictShadow = () => new Promise<boolean>(() => {})), (d.deliveryWriteMs = 20))],
    ] as const) {
      const { deps, outcome } = await automaticRun(setup);
      assert.equal(outcome.outcome, "done", name);
      assert.deepEqual(outcome, plain.outcome, name);
      assert.equal(deps.store.strictShadowAtRun.size, 0, name);
      assert.deepEqual(deps.store.runs.get(RUN_ID)!.run.status, plain.deps.store.runs.get(RUN_ID)!.run.status, name);
      assert.ok(!deps.lines.join("\n").includes("does not exist"), name);
      assert.ok(!deps.lines.join("\n").includes("boom"), name);
    }
  });

  test("a consultant-led run: nothing recorded", async () => {
    const deps = baseDeps({ dataTransport: new ReplayTransport(loadRecording()) });
    deps.store.addRun(runInput({ run: consoleRun() }));
    await deps.tokens.save(syntheticConnection());
    assert.equal((await createJobHandler(deps)({ kind: "run", runId: RUN_ID }, { final: false })).outcome, "done");
    assert.equal(deps.store.strictShadowAtRun.size, 0);
    assert.ok(!deps.lines.some((l) => /strict trace|strict check's shadow/i.test(l)));
  });

  test("an automatic customer's pulse: recorded, as its lines say", async () => {
    const BASELINE = "hc-2026-09-30-00000001";
    const PULSE = "hc-2026-10-31-00000002";
    const calibration = await automaticSyntheticCalibration();
    const deps = baseDeps({ dataTransport: new Simulator(), automatic: ON });
    await deps.tokens.save(syntheticConnection());
    const handle = createJobHandler(deps);
    deps.store.addRun(runInput({ run: consoleRun({ id: BASELINE, reviewMode: "automatic" }), calibration, intake: null, answers: [] }));
    await handle({ kind: "run", runId: BASELINE }, { final: true });
    deps.dataTransport = new Simulator();
    deps.store.addRun(runInput({ run: consoleRun({ id: PULSE, product: "pulse", baselineRunId: BASELINE }), calibration }));
    assert.equal((await handle({ kind: "run", runId: PULSE }, { final: true })).outcome, "done");
    const record = deps.store.strictShadowAtRun.get(PULSE)!;
    assert.ok(record, "recorded");
    assert.deepEqual(deps.lines.filter((l) => l.toLowerCase().startsWith(`run ${PULSE.toLowerCase()}: strict trace`)), linesOf(PULSE, summaryOf(record)));
  });
});
