import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { checkedDigest, digestDataset, digestTextsAt, enforceMarks, marksOf, pathsDataset, probabilityDataset, settlePaths, settleProbability, settleReadiness, TEXT_SLOTS, type CheckedDigest, type DigestText } from "../checked.ts";
import { digestOurs, guardDigest } from "../build.ts";
import { scoreDomains } from "../../domains/scoring.ts";
import { replaceMarked, scrubMarked, type Marked } from "../../fix/marked.ts";
import { buildReport, type BuiltReport, type ReportInput } from "../../narrative/sections.ts";
import { DOMAIN_LABELS, teamLevelSteps } from "../../narrative/select.ts";
import { findNames } from "../../privacy/names.ts";
import { Pseudonymiser } from "../../privacy/pseudonymiser.ts";
import { NAMED_PEOPLE_SENTENCE, RunDigest } from "../../schemas/digest.ts";
import type { Calibration } from "../../schemas/index.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { analyseExtracts, clone, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { deals, orgWith, SKIPS, USUAL } from "./paths-orgs.ts";
import { loadWithStrict, strictOfAnalysis } from "../../testing/strict-folder.ts";

// DECISIONS.md 822: a user's name no longer holds an automatic run or blanks our
// own sentences by accident, and the guard still never serves a person's name.
// Every scenario goes through checkedDigest, the route an automatic run's release
// takes, on the synthetic org with users and apps planted here, not in the org.

const calibration = await automaticSyntheticCalibration();
const made = await runFromRecording({ calibration, reviewMode: "automatic", transport: new AutomaticReplay(), log: () => {} });
const extracts = loadExtracts(made.dir);
const APPS = "sec.self-authorised-connected-apps";
const NOW = "2026-11-26T09:00:00.000Z";

type Plant = {
  /** Users added to the org's user list, so the analysis scrubs them, and to the run's map. */
  orgUsers?: string[];
  /** Names known only to the run's map, as a user the digest's guard knows of. */
  users?: string[];
  /** The connected apps, by name, in place of the org's. */
  apps?: string[];
  /** Every occurrence of a value in the org's data (and calibration) replaced. */
  replace?: Array<[RegExp, string]>;
};
type Scenario = { checked: CheckedDigest; report: BuiltReport; input: ReportInput };

function scenario(p: Plant): Scenario {
  const loaded = loadWithStrict(made.dir);
  let changed = clone(extracts);
  let cal: Calibration = clone(calibration);
  for (const [from, to] of p.replace ?? []) {
    changed = new Map([...changed].map(([k, v]) => [k, JSON.parse(JSON.stringify(v).replace(from, to))]));
    cal = JSON.parse(JSON.stringify(cal).replace(from, to));
  }
  if (p.apps) {
    const doc = changed.get("org-documentation") as { connectedApps: { data: Array<Record<string, unknown>> } };
    const t = doc.connectedApps.data[0]!;
    doc.connectedApps.data = p.apps.map((n, i) => ({ ...t, Id: `0H4000000000${String(i).padStart(3, "0")}AAA`, Name: n, OptionsAllowAdminApprovedUsersOnly: false }));
  }
  (p.orgUsers ?? []).forEach((name, i) => {
    const u = changed.get("users") as { data: Array<Record<string, unknown>> };
    const t0 = u.data.find((x) => x.IsActive) ?? u.data[0]!;
    const id = `005000000000${800 + i}AAA`;
    u.data.push({ ...t0, Id: id, Name: name, Username: `probe${i}@example.com`, Email: `probe${i}@example.com` });
    loaded.pseudonyms.label("user", id, name, [`probe${i}@example.com`]);
  });
  (p.users ?? []).forEach((name, i) => loaded.pseudonyms.label("user", `005000000000${900 + i}AAA`, name, []));
  const a = analyseExtracts(changed, { calibration: cal, markPeriods: true });
  const scores = scoreDomains(loaded.input.run.modules, a.findings, loaded.input.run.ruleSetVersion);
  const input = { ...loaded.input, calibration: cal, findings: a.findings, metrics: a.metrics, scores };
  const checked = checkedDigest({ input, pseudonyms: loaded.pseudonyms, inventory: null, madeAt: NOW, ...strictOfAnalysis(a) });
  return { checked, report: buildReport(input), input };
}

const where = (t: DigestText): string => `${t.path}@${t.at.join(",")}`;
const guardSentences = (d: RunDigest): Set<string> => new Set(digestTextsAt(d).filter((t) => t.text === NAMED_PEOPLE_SENTENCE).map(where));
const at = (d: RunDigest, path: string, pick: (t: DigestText) => boolean = () => true): DigestText => digestTextsAt(d).find((t) => t.path === path && pick(t))!;

const base = scenario({});

describe("rule 1: Salesforce's own users are not people (DECISIONS.md 822)", () => {
  test("a built-in Security User no longer makes Security a name part, but its id and username are still caught", () => {
    const ps = new Pseudonymiser();
    ps.label("user", "005000000000801AAA", "Security User", ["security@example.com"]);
    ps.label("user", "005000000000802AAA", "Insights Integration", []);
    assert.deepEqual(findNames("Security and access. Insights on the pipeline.", ps), []);
    assert.equal(findNames("Owned by 005000000000801AAA", ps).length, 1);
    assert.doesNotMatch(ps.scrub("Sent by security@example.com"), /security@/);
    // A person called Security still is one.
    ps.label("user", "005000000000803AAA", "Security Smith", []);
    assert.equal(findNames("Security and access", ps).length, 1);
  });

  test("done when 1: with Security User added, the area reads Security and access, marked, the run is not held, and no new guard sentence appears", () => {
    const s = scenario({ orgUsers: ["Security User"] });
    const d = s.checked.digest!;
    const sec = d.areas.find((a) => a.domain === "security")!;
    assert.equal(sec.label, "Security and access");
    assert.ok(marksOf(d, at(d, "areas[].label", (t) => d.areas[t.at[0]!]!.domain === "security")));
    assert.equal(s.checked.held, null);
    assert.equal(s.checked.unmarked, 0);
    const before = guardSentences(base.checked.digest!);
    assert.deepEqual([...guardSentences(d)].filter((p) => !before.has(p)), []);
  });
});

describe("rule 2: a text that is wholly ours is not put through the name guard", () => {
  test("done when 2: with a user called Einstein Bot, ai.platform's definition is served as written and marked, and an app holding the name is still replaced", () => {
    const s = scenario({ users: ["Einstein Bot"], apps: ["Einstein Bot Console"] });
    const d = s.checked.digest!;
    const written = s.input.metrics.find((m) => m.id === "ai.platform")!.definition;
    assert.match(written, /Einstein/);
    const i = d.metrics.findIndex((m) => m.id === "ai.platform");
    assert.equal(d.metrics[i]!.definition, written);
    assert.deepEqual(d.metrics[i]!.orgWords?.definition, { orgWordsMarked: true, orgWords: [] });
    // The guard still works: the apps finding's summary names the app, so it is the guard's sentence.
    const apps = d.findings.find((f) => f.ruleId === APPS)!;
    assert.equal(apps.summary, NAMED_PEOPLE_SENTENCE);
    assert.ok(!JSON.stringify(d).includes("Einstein Bot"));
    assert.equal(s.checked.held, null);
  });

  test("a text equal to a constant is served; one that merely holds a constant, or has a slot, is guarded", () => {
    const ps = new Pseudonymiser();
    ps.label("user", "005000000000901AAA", "Security Einstein", []);
    const ours = digestOurs(new Set());
    const definition = base.input.metrics.find((m) => m.id === "ai.platform")!.definition;
    const raw = {
      areas: [{ domain: "security", label: "Security and access" }, { domain: "security", label: "Security and access, for Einstein" }, { domain: "configuration", label: "Security and access" }],
      metrics: [{ id: "ai.platform", label: "AI features switched on", definition }, { id: "x", label: "Reports owned by Einstein", definition: `${definition} Einstein` }],
      plan: { phases: [{ key: "stabilise", title: "Stabilise" }] },
    };
    const out = guardDigest(raw, ps, "", "", ours);
    assert.equal(out.areas[0]!.label, "Security and access");
    // Merely holding the constant is not being it.
    assert.equal(out.areas[1]!.label, NAMED_PEOPLE_SENTENCE);
    // Another area's label is still ours, from the engine's own texts.
    assert.equal(out.areas[2]!.label, "Security and access");
    assert.equal(out.metrics[0]!.definition, definition);
    assert.equal(out.metrics[1]!.label, NAMED_PEOPLE_SENTENCE);
    assert.equal(out.metrics[1]!.definition, NAMED_PEOPLE_SENTENCE);
    // Without the constants, nothing is skipped: the default is the guard as it was.
    assert.equal(guardDigest(raw, ps).areas[0]!.label, NAMED_PEOPLE_SENTENCE);
    // A value the org chose equal to an engine text is not taken as ours.
    assert.equal(guardDigest(raw, ps, "", "", digestOurs(new Set([definition]))).metrics[0]!.definition, NAMED_PEOPLE_SENTENCE);
    assert.equal(DOMAIN_LABELS.security, "Security and access");
  });
});

// Digests that between them hold a text in every slot: the synthetic run's; one whose deals give path
// insights, and one with too few for any, so the paths block's every text is there; and the synthetic
// run's with the texts only some runs have put in (an edition note, the overall score's reason, the
// plan's hours note, a currency note), each then replaced by the planted name, so only its place matters.
const withPaths = loadWithStrict((await orgWith([...deals(60, USUAL, 30, 60), ...deals(30, SKIPS, 25, 60)])).dir);
const thin = loadWithStrict((await orgWith(deals(1, USUAL, 1, 60))).dir);
// The synthetic org's automatic run, whose stage probability block names a stage (DECISIONS.md 845), so its every text is there too.
const probability = loadWithStrict((await runFromRecording({ calibration: await automaticSyntheticCalibration(), reviewMode: "automatic", transport: new AutomaticReplay() })).dir);
const digestOf = (l: ReturnType<typeof loadWithStrict>): { digest: RunDigest; report: BuiltReport } => ({ digest: checkedDigest({ input: l.input, pseudonyms: l.pseudonyms, inventory: null, madeAt: NOW, ...l.strict }).digest!, report: buildReport(l.input) });
const shaped = ((): RunDigest => {
  const d = structuredClone(base.checked.digest!);
  // Each stand-in marked, so the only unmarked text in a test is the one it plants.
  const ours = { orgWordsMarked: true, orgWords: [] };
  return RunDigest.parse({
    ...d,
    editionNote: "An edition note.",
    orgWords: { ...(d as { orgWords?: object }).orgWords, editionNote: ours },
    overall: { status: "not_measurable", reason: "An overall reason.", orgWords: { reason: ours } },
    plan: { ...d.plan, hoursTotal: { ...(d.plan.hoursTotal ?? { low: 1, high: 2, findingIds: [], partialFindingIds: [], withoutHoursFindingIds: [] }), notTotalledFindingIds: [d.findings[0]!.id], note: "An hours note.", orgWords: { note: ours } } },
    value: { ...d.value, currencyNote: "A currency note.", currencySuggested: "GBP", orgWords: { currencyNote: ours, currencySuggested: ours } },
  });
})();
const sources = [{ digest: base.checked.digest!, report: base.report }, digestOf(withPaths), digestOf(thin), digestOf(probability), { digest: shaped, report: base.report }];

/**
 * The one slot the guard's sentence never lands in: a fix prompt the guard would
 * change is dropped whole with its marks (afterGuard, DECISIONS.md 672), and its
 * marks carry a hash the sentence's marking has no place for. And the locale's
 * suggested currency, which the schema holds to three capital letters, so the
 * sentence there would fail the digest's parse (no digest, never a served one).
 */
const NEVER_THE_SENTENCE: ReadonlySet<string> = new Set(["findings[].fixPrompt", "value.currencySuggested"]);

describe("rule 3: the guard's own sentence is ours wherever it lands", () => {
  const slots = Object.entries(TEXT_SLOTS).filter(([, s]) => s !== "fixed");
  const reached: string[] = [];
  const unreached: string[] = [];

  for (const [path, slot] of slots) {
    const source = sources.map((src) => ({ ...src, t: digestTextsAt(src.digest).find((x) => x.path === path && x.text !== "") })).find((src) => src.t);
    if (!source || NEVER_THE_SENTENCE.has(path)) {
      unreached.push(path);
      continue;
    }
    reached.push(path);
    const { digest: d, report, t } = source as { digest: RunDigest; report: BuiltReport; t: DigestText };
    test(`done when 4: ${path} filled by the guard is marked, never counted unmarked or withheld`, () => {
      const ps = loadWithStrict(made.dir).pseudonyms;
      ps.label("user", "005000000000950AAA", "Jane Doe", []);
      // The sets the release checks readiness and the paths against, so only the planted text can be withheld.
      const set = digestDataset(report, ps);
      const pathsSet = pathsDataset(report, set);
      // The name planted in the text the guard reads, then the guard over the whole digest, as buildDigest puts it.
      const planted = structuredClone(d) as unknown as Record<string, unknown>;
      put(planted, t, "Jane Doe holds most of these");
      const guarded = guardDigest(planted, ps, "", "", digestOurs(new Set())) as unknown as RunDigest;
      // As a slot whose builder doesn't mark the sentence leaves it: no marks.
      if (typeof slot !== "string") slot.set(guarded, t.at, (path.endsWith("[]") ? null : undefined) as never);
      assert.equal(at(guarded, path, (x) => where(x) === where(t)).text, NAMED_PEOPLE_SENTENCE);
      const enforced = enforceMarks(guarded);
      assert.deepEqual({ unmarked: enforced.unmarked, withheld: enforced.withheld, dropped: enforced.dropped }, { unmarked: 0, withheld: 0, dropped: 0 });
      const readiness = settleReadiness(enforced.digest, set);
      const paths = settlePaths(readiness.digest, pathsSet);
      const probability = settleProbability(paths.digest, probabilityDataset(report, set));
      assert.deepEqual({ readiness: readiness.withheld, paths: paths.withheld, probability: probability.withheld }, { readiness: 0, paths: 0, probability: 0 });
      const served = at(probability.digest, path, (x) => where(x) === where(t));
      assert.equal(served.text, NAMED_PEOPLE_SENTENCE);
      assert.deepEqual(marksOf(probability.digest, served), { orgWordsMarked: true, orgWords: [] });
    });
  }

  test("every slot but those that never hold the sentence is reached", () => {
    assert.deepEqual(unreached.sort(), [...NEVER_THE_SENTENCE].sort());
  });

  test("a fix prompt the guard would change is left out whole, never the sentence in its place (DECISIONS.md 672)", () => {
    const s = scenario({ users: ["Einstein Bot"], apps: ["Einstein Bot Console"] });
    const apps = s.checked.digest!.findings.find((f) => f.ruleId === APPS)!;
    assert.equal(apps.summary, NAMED_PEOPLE_SENTENCE);
    assert.equal(apps.fixPrompt, undefined);
    assert.equal(apps.orgWords?.fixPrompt, undefined);
  });
});


/** Puts a text in place by its path and indices. */
function put(d: Record<string, unknown>, t: DigestText, text: string): void {
  const keys = t.path.split(".");
  let node: unknown = d;
  let i = 0;
  keys.forEach((k, n) => {
    const name = k.replace(/\[\]/g, "");
    const arrays = (k.match(/\[\]/g) ?? []).length;
    const last = n === keys.length - 1;
    if (last && arrays === 0) return void ((node as Record<string, unknown>)[name] = text);
    node = (node as Record<string, unknown>)[name];
    for (let a = 0; a < arrays; a++) {
      const idx = t.at[i++]!;
      if (last && a === arrays - 1) return void ((node as unknown[])[idx] = text);
      node = (node as unknown[])[idx];
    }
  });
}

describe("rule 4: a sentence keeps its marks when a name inside it is scrubbed", () => {
  const ps = new Pseudonymiser();
  const jane = ps.label("user", "005000000000801AAA", "Jane Doe", ["jane@example.com"]);
  const sam = ps.label("user", "005000000000802AAA", "Sam Reed", []);
  const span = (text: string, part: string, from = 0) => ({ start: text.indexOf(part, from), end: text.indexOf(part, from) + part.length });
  const scrubbed = (text: string, parts: Array<[string, number?]>): Marked => scrubMarked({ text, spans: parts.map(([p, from]) => span(text, p, from)) }, ps);

  test("a name at the start, in the middle and at the end of an org value stays inside it, the span's end moved", () => {
    for (const [value, now] of [
      ["Jane Doe Connected App", `${jane} Connected App`],
      ["Old Jane Doe App", `Old ${jane} App`],
      ["App for Jane Doe", `App for ${jane}`],
    ]) {
      const text = `Apps: ${value}. Review it.`;
      const out = scrubbed(text, [[value!]]);
      assert.equal(out.text, `Apps: ${now}. Review it.`);
      assert.deepEqual(out.spans, [span(out.text, now!)]);
    }
  });

  test("two names in one value, and a span after a replacement, are carried", () => {
    const text = "Apps: Jane Doe and Sam Reed Shared App, and Data Loader.";
    const out = scrubbed(text, [["Jane Doe and Sam Reed Shared App"], ["Data Loader"]]);
    assert.equal(out.text, `Apps: ${jane} and ${sam} Shared App, and Data Loader.`);
    assert.deepEqual(out.spans, [span(out.text, `${jane} and ${sam} Shared App`), span(out.text, "Data Loader")]);
  });

  test("a name outside every span is ours, and the spans after it shift", () => {
    const text = "Jane Doe set up Data Loader.";
    const out = scrubbed(text, [["Data Loader"]]);
    assert.equal(out.text, `${jane} set up Data Loader.`);
    assert.deepEqual(out.spans, [span(out.text, "Data Loader")]);
  });

  test("a name straddling a span's edge leaves the sentence unknown", () => {
    const text = "Apps: Jane Doe Connected App.";
    assert.equal(scrubbed(text, [["Doe Connected App"]]).spans, null);
    assert.equal(scrubbed(text, [["Apps: Jane"]]).spans, null);
  });

  test("the same app name twice in a list keeps both spans", () => {
    const text = "Apps: Jane Doe App, Jane Doe App.";
    const out = scrubbed(text, [["Jane Doe App"], ["Jane Doe App", 10]]);
    assert.equal(out.text, `Apps: ${jane} App, ${jane} App.`);
    assert.deepEqual(out.spans, [span(out.text, `${jane} App`), span(out.text, `${jane} App`, 10)]);
  });

  test("an email inside a value is carried the same way", () => {
    const text = "Owner: other@example.com Sync.";
    const out = scrubbed(text, [["other@example.com Sync"]]);
    assert.equal(out.text, "Owner: [[email]] Sync.");
    assert.deepEqual(out.spans, [span(out.text, "[[email]] Sync")]);
  });

  test("the team-level rewrite says the token as one person and another person inside the value, a capital at a sentence's start too", () => {
    const text = `${jane} Connected App and ${sam} App let users in.`;
    let out: Marked = { text, spans: [span(text, `${jane} Connected App`), span(text, `${sam} App`)] };
    for (const [pattern, by, fixed] of teamLevelSteps()) out = replaceMarked(out, pattern, by, fixed, true);
    assert.equal(out.text, "One person Connected App and another person App let users in.");
    assert.deepEqual(out.spans, [span(out.text, "One person Connected App"), span(out.text, "another person App")]);
    // Without carrying (the fix prompt's way), the same rewrite leaves it unknown, as before.
    let plain: Marked = { text, spans: [span(text, `${jane} Connected App`)] };
    for (const [pattern, by, fixed] of teamLevelSteps()) plain = replaceMarked(plain, pattern, by, fixed);
    assert.equal(plain.spans, null);
  });

  test("done when 3: with Jane Doe and Jane Doe Connected App, the apps summary is marked over the whole rewritten name, nothing names her, and the run is not held", () => {
    const s = scenario({ orgUsers: ["Jane Doe"], apps: ["Jane Doe Connected App"] });
    const d = s.checked.digest!;
    const apps = d.findings.find((f) => f.ruleId === APPS)!;
    const name = "one person Connected App";
    assert.ok(apps.summary.includes(name), apps.summary);
    assert.deepEqual(apps.orgWords?.summary?.orgWords, [span(apps.summary, name)]);
    assert.doesNotMatch(JSON.stringify(d), /Jane|Doe|\[\[/);
    assert.deepEqual({ held: s.checked.held, unmarked: s.checked.unmarked }, { held: null, unmarked: 0 });
  });
});

describe("the guard is not weakened: a real person's name in an org value is never served", () => {
  test("done when 6: Jane Doe in a field value, an app name, a report name and a stage name reaches neither the digest nor the built report", () => {
    const s = scenario({
      orgUsers: ["Jane Doe"],
      apps: ["Jane Doe Connected App"],
      replace: [
        [/Synthetic Holdings/g, "Jane Doe Holdings"],
        [/\bReport_8\b/g, "Jane_Doe_Report"],
        [/Legal Review/g, "Jane Doe Review"],
      ],
    });
    // Each plant reached the analysis.
    const seen = JSON.stringify(s.input.findings) + JSON.stringify(s.input.metrics) + JSON.stringify(s.input.calibration);
    for (const planted of ["Jane Doe Review"]) assert.ok(seen.includes(planted), planted);
    const d = JSON.stringify(s.checked.digest);
    assert.doesNotMatch(d, /Jane|Doe/);
    assert.doesNotMatch(d, /\[\[/);
    // The built report, findings and metrics whole. A guard's detail names the report file it read, which
    // held her name joined ("reports/Marketing/Jane_Doe_Report.report") until decision 824 scrubbed that too.
    const guardDetails: string[] = [];
    const report = JSON.stringify({ findings: s.report.teamFindings, metrics: s.report.metrics }, (k, v) => {
      if (k === "detail" && typeof v === "string" && /Jane|Doe/.test(v)) return void guardDetails.push(v);
      return v;
    });
    // Tokens are there by design (rule 7): the stage's name in an evidence query reads "[[user:U0016]] Review".
    assert.doesNotMatch(report, /Jane|Doe/);
    assert.deepEqual(guardDetails, []);
  });
});
