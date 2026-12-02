import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { ALL_MODULES } from "../../domains/index.ts";
import { ENGINE_TEXT_KEYS } from "../../digest/engine-texts.ts";
import { scanEngineTextsByDir } from "../../digest/engine-texts-scan.ts";
import { FINDING_IDENTIFIERS, METRIC_IDENTIFIERS, oursIn, Pseudonymiser } from "../../privacy/pseudonymiser.ts";
import { FIELDS } from "../../render/repair.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadRecording } from "../../testing/replay.ts";
import { USERS } from "../../testing/synthetic-org.ts";
import type { Finding, Metric } from "../../schemas/index.ts";
import { markSentence, textSha256 } from "../org-words.ts";
import { rescrubFinding } from "../rescrub.ts";
import { loadRun } from "../../render/render-run.ts";
import { writeFileSync } from "node:fs";
import { promptIsSafe } from "../../fix/prompt.ts";

// Decision 824 (and 825's whitespace): a user's full name is scrubbed however its
// words are joined, and nothing else changes: not text with no joined name, not
// an identifier of ours.

const id = (n: number): string => `005${String(n).padStart(12, "0")}AAA`;

function withUsers(names: readonly string[]): Pseudonymiser {
  const p = new Pseudonymiser();
  names.forEach((name, i) => p.label("user", id(i + 1), name, [`user${i + 1}@example.com`]));
  return p;
}

/** scrub() as it was before 824: the whole-name step and the email step, which 824 left as they were. */
const before = (p: Pseudonymiser, text: string): string => p.scrubSteps(false).reduce((out, [pattern, by]) => out.replace(pattern, by), text);

const ORDINARY = ["Lead Source", "Close Date", "Case Manager", "Data Fix", "Will Field"];

describe("done when 1: the joined forms of a name scrub to its token, the rest of the text intact", () => {
  const p = withUsers(["Jane Doe", "Mary Ann Smith"]);
  const JANE = "[[user:U0001]]";
  const MARY = "[[user:U0002]]";
  const scrubbed: Array<[string, string]> = [
    ["Jane_Doe", JANE],
    ["Jane-Doe", JANE],
    ["Jane.Doe", JANE],
    ["JaneDoe", JANE],
    // Run together only where the text's capitals say so (DECISIONS.md 826).
    ["xJaneDoeSync", `x${JANE}Sync`],
    ["JaneDoeSync", `${JANE}Sync`],
    ["DoeJane", JANE],
    ["janeDoe", JANE],
    ["jane_doe", JANE],
    ["JANE_DOE", JANE],
    ["Doe_Jane", JANE],
    ["Doe, Jane", JANE],
    ["Jane%20Doe", JANE],
    ["Jane+Doe", JANE],
    ["Jane_Doe_Sync", `${JANE}_Sync`],
    ["x_Jane_Doe", `x_${JANE}`],
    ["reports/Marketing/Jane_Doe_Report.report", `reports/Marketing/${JANE}_Report.report`],
    ["Jane Doe", JANE],
    ["Ask Jane Doe today", `Ask ${JANE} today`],
    // 825: a space inside, then joined to more.
    ["Jane Doe_Report", `${JANE}_Report`],
    ["Jane Doe_Sync", `${JANE}_Sync`],
    ["Mary_Ann_Smith", MARY],
    ["MaryAnnSmith", MARY],
    ["mary-ann.smith_Flow", `${MARY}_Flow`],
    ["Mary Ann_Smith", MARY],
  ];
  for (const [text, want] of scrubbed) test(`${JSON.stringify(text)} becomes ${JSON.stringify(want)}`, () => assert.equal(p.scrub(text), want));

  // 826: all lower or all upper case run together, and "doe, jane", are left: in any case they read people in "make" and "like".
  const kept = ["janedoe", "JANEDOE", "Janedoe", "doe, jane", "Jane_Report", "Janet_Doering", "Jane_Doering", "Doe", "Janet Doering", "Jane Doering", "Jane Doester", "Doe Jane", "the doe, said jane", "Smith_Mary_Ann", "Jane_Doer"];
  for (const text of kept) test(`${JSON.stringify(text)} is not changed`, () => assert.equal(p.scrub(text), text));

  test("\"Doe, Jane\" is a name, but \"the field, will be\" is not a user Will Field (826)", () => {
    const q = withUsers(["Jane Doe", "Will Field"]);
    assert.equal(q.scrub("Doe, Jane"), "[[user:U0001]]");
    assert.equal(q.scrub("Field, Will"), "[[user:U0002]]");
    assert.equal(q.scrub("the field, will be"), "the field, will be");
    assert.equal(q.scrub("the Field, will be"), "the Field, will be");
  });

  test("an email and an id behave exactly as before", () => {
    const q = withUsers(["Jane Doe"]);
    q.label("user", id(9), "Sam Reed", ["jane.doe@example.com"]);
    for (const text of ["jane.doe@example.com", "jane.doe@other.example", "x.jane.doe@other.example", id(1), `${id(1)}_x`, "user1@example.com", "sent to jane_doe@example.org"]) assert.equal(q.scrub(text), before(q, text), text);
    assert.equal(q.scrub("jane.doe@example.com"), "[[user:U0002]]");
    assert.equal(q.scrub("jane.doe@other.example"), "[[email]]");
  });

  test("a user whose joined name spells a token's kind can't break a token", () => {
    const q = withUsers(["Alex Morgan", "Us Er", "U 0001"]);
    assert.equal(q.scrub("Alex Morgan"), "[[user:U0001]]");
    assert.equal(q.scrub(q.scrub("Alex Morgan")), "[[user:U0001]]");
  });
});

describe("people only, and built only when a person's name is new (824 review)", () => {
  test("an account named Lead Source keeps the whole-name scrub and gets no joined forms; a user Jane Doe still has every one", () => {
    const p = new Pseudonymiser();
    p.label("account", "001000000000001AAA", "Lead Source");
    p.label("customer", "00D000000000001AAA", "Close Date");
    p.label("user", id(1), "Jane Doe");
    for (const text of ["LeadSource", "lead_source", "Lead_Source__c", "leadSource", "Source_Lead", "Close_Date", "CloseDate"]) assert.equal(p.scrub(text), text, text);
    assert.equal(p.scrub("the Lead Source report"), "the [[account:A0001]] report");
    for (const text of ["Jane_Doe", "JaneDoe", "Doe_Jane", "Doe, Jane", "Jane%20Doe", "jane-doe.x", "Jane Doe_Sync"]) assert.match(p.scrub(text), /^\[\[user:U0001\]\]/, text);
  });

  test("labelling an account, a one-word name or a person whose name is already there keeps the step; a new person's full name rebuilds it", () => {
    const p = withUsers(["Jane Doe"]);
    const joined = (): RegExp => p.scrubSteps().at(-1)![0];
    const first = joined();
    p.label("account", "001000000000001AAA", "001000000000001AAA");
    p.label("customer", "00D000000000001AAA", "SYN-0001");
    p.label("user", id(50), "Sales");
    p.label("user", id(51), "jane  doe");
    assert.equal(joined(), first);
    assert.equal(p.scrub("Jane_Doe_Sync"), "[[user:U0001]]_Sync");
    p.label("user", id(52), "Sam Reed");
    assert.notEqual(joined(), first);
    assert.equal(p.scrub("Sam_Reed_Sync"), "[[user:U0004]]_Sync");
  });
});

describe("done when 2: text with no joined name scrubs byte for byte as before", () => {
  test("every string of the synthetic org's recording, with its users", () => {
    const p = withUsers(USERS.map((u) => u.name));
    const texts = new Set<string>();
    const walk = (v: unknown): void => {
      if (typeof v === "string") texts.add(v);
      else if (Array.isArray(v)) v.forEach(walk);
      else if (v && typeof v === "object") for (const [k, x] of Object.entries(v)) (texts.add(k), walk(x));
    };
    for (const { text } of loadRecording().exchanges) {
      try {
        walk(JSON.parse(text));
      } catch {
        for (const line of text.split("\n")) texts.add(line);
      }
    }
    const changed = [...texts].filter((t) => p.scrub(t) !== before(p, t));
    assert.ok(texts.size > 10_000, `${texts.size} strings`);
    assert.deepEqual(changed, []);
  });

  test("awkward names and text: $ in a name, overlapping names, regex characters", () => {
    const names = ["Jane $mith", "Alex Morgan", "Alex Morgan-Smith", "Ann (Temp) Lee", "J.R. [Bob]", "Zoë Ångström", "Tim $& Tam"];
    const p = withUsers(names);
    const words = [...new Set(names.flatMap((n) => n.split(" ")))];
    const filler = ["the", "flow", "$1", "$&", "price", "Morganite", "Smithy", "(x)", "[y]", "Leeds", "Bobby", "a.b", "Zoe", "café"];
    const gaps = [" ", ". ", "; ", "! ", " (", ") ", ", and ", "\t"];
    let seed = 824;
    const next = (n: number): number => ((seed = (seed * 1103515245 + 12345) % 2 ** 31), seed % n);
    const texts: string[] = names.map((n) => `Owned by ${n}, then ${n}.`);
    for (let i = 0; i < 3000; i++) {
      let text = "";
      for (let w = 0; w < 2 + next(10); w++) {
        const pick = next(3) === 0 ? names[next(names.length)]! : next(2) ? words[next(words.length)]! : filler[next(filler.length)]!;
        text += (w === 0 ? "" : gaps[next(gaps.length)]) + pick;
      }
      texts.push(text);
    }
    // A gap of whitespace alone between two words of a name in order is a join since 825: such texts aren't "no joined name".
    const joinedByGap = (t: string): boolean => names.some((n) => { const [a, ...r] = n.split(" "); return new RegExp(`${a!.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}\\t${r.join(" ").replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}`, "i").test(t); });
    const changed = texts.filter((t) => !joinedByGap(t) && p.scrub(t) !== before(p, t));
    assert.deepEqual(changed, []);
    assert.equal(p.scrub("Alex Morgan-Smith and Alex Morgan"), "[[user:U0003]] and [[user:U0002]]");
    assert.equal(p.scrub("Alex_Morgan-Smith_Flow and Alex_Morgan_Flow"), "[[user:U0003]]_Flow and [[user:U0002]]_Flow");
    assert.equal(p.scrub("Jane_$mith_Job"), "[[user:U0001]]_Job");
    assert.equal(p.scrub("Ann_(Temp)_Lee"), "[[user:U0004]]");
  });
});

describe("done when 3: identifiers of ours never change", () => {
  const names = [...USERS.map((u) => u.name), ...ORDINARY];
  const p = withUsers(names);

  test("the key list: every identifier is one the stored data never prints as prose (src/render/repair.ts)", () => {
    for (const path of FINDING_IDENTIFIERS) assert.ok((FIELDS.finding.unmasked as readonly string[]).includes(path), path);
    for (const path of METRIC_IDENTIFIERS) assert.ok((FIELDS.metric.unmasked as readonly string[]).includes(path), path);
  });

  test("every rule id, in a finding's id, ruleId and engine evidence path, under the synthetic org's users and five ordinary names", () => {
    const rules = ALL_MODULES.flatMap((m) => m.rules.map((r) => r.id));
    // The test bites: the joined step alone would change some of them.
    assert.ok(rules.some((r) => p.scrub(r) !== r), "no rule id would change without the key list");
    for (const ruleId of rules) {
      const draft = { id: ruleId, ruleId, summary: "Jane", evidence: [{ kind: "engine", path: ruleId }, { kind: "metadata", path: `x/${ruleId}` }], guards: [{ guardId: ruleId, evidence: [{ kind: "engine", path: ruleId }] }] };
      const out = p.scrubDeep(draft, oursIn(FINDING_IDENTIFIERS));
      assert.deepEqual([out.id, out.ruleId, out.evidence[0]!.path, out.guards[0]!.guardId, out.guards[0]!.evidence[0]!.path], [ruleId, ruleId, ruleId, ruleId, ruleId]);
      // A metadata path is the org's, scrubbed in full.
      assert.equal(out.evidence[1]!.path, p.scrub(`x/${ruleId}`));
    }
  });

  test("every metric id and finding of the synthetic org's run, and every engine-texts key", async () => {
    const { dir } = await runFromRecording();
    const metrics = JSON.parse(readFileSync(join(dir, "metrics.json"), "utf8")) as Metric[];
    const findings = JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Finding[];
    assert.ok(metrics.length > 20 && findings.length > 20);
    for (const m of metrics) assert.equal(p.scrubDeep(m, oursIn(METRIC_IDENTIFIERS)).id, m.id);
    for (const f of findings) {
      const out = p.scrubDeep(f, oursIn(FINDING_IDENTIFIERS));
      assert.deepEqual([out.id, out.ruleId, out.domain, out.status, out.severity], [f.id, f.ruleId, f.domain, f.status, f.severity]);
    }
    for (const key of ENGINE_TEXT_KEYS) assert.equal(p.scrub(key), key);
  });

  test("our own texts: none changes for the synthetic org's users; for the ordinary names, only those that write CloseDate (admitted, 825)", () => {
    const src = fileURLToPath(new URL("../../", import.meta.url));
    const texts = [...scanEngineTextsByDir(src).values()].flatMap((s) => [...s]);
    const synthetic = withUsers(USERS.map((u) => u.name));
    assert.deepEqual(texts.filter((t) => synthetic.scrub(t) !== before(synthetic, t)), []);
    const ordinary = withUsers(ORDINARY);
    const changed = texts.filter((t) => ordinary.scrub(t) !== before(ordinary, t));
    assert.ok(changed.length > 0 && changed.every((t) => t.includes("CloseDate")), changed.join("\n"));
  });
});

describe("826: two short names never read a person in our own words or the run's", () => {
  const USERS_826 = ["Ma Ke", "Ke Ma", "Li Ke", "Ed Mark", "Al So", "An Other", "To Tal", "Su Re", "In Put", "Re Port", "Work Flow", "Hu Man", "For Mat"];

  test("each user changes nothing in the engine's texts or the synthetic run's finding texts", async () => {
    const src = fileURLToPath(new URL("../../", import.meta.url));
    const engine = [...scanEngineTextsByDir(src).values()].flatMap((t) => [...t]);
    const { dir } = await runFromRecording();
    const findings = JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Finding[];
    const run = findings.flatMap((f) => [f.title, f.summary, f.recommendation, f.fixPrompt, f.notMeasurableReason].filter((t): t is string => typeof t === "string"));
    assert.ok(engine.length > 2000 && run.length > 300, `${engine.length} and ${run.length}`);
    const counts = USERS_826.map((u) => {
      const p = withUsers([u]);
      return [u, engine.filter((t) => p.scrub(t) !== before(p, t)).length, run.filter((t) => p.scrub(t) !== before(p, t)).length];
    });
    assert.deepEqual(counts, USERS_826.map((u) => [u, 0, 0]));
  });

  test("with a user Ma Ke, every fix prompt of the synthetic run is still safe to give", async () => {
    const { dir } = await runFromRecording();
    const map = JSON.parse(readFileSync(join(dir, "pseudonym-map.json"), "utf8"));
    const p = new Pseudonymiser(map);
    p.label("user", id(98), "Ma Ke");
    const findings = (JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Finding[]).filter((f) => f.fixPrompt);
    assert.ok(findings.length > 50, `${findings.length}`);
    assert.deepEqual(findings.filter((f) => !promptIsSafe(f.fixPrompt!, f, p)).map((f) => f.ruleId), []);
  });
});

describe("done when 6: a finding stored before 824 is scrubbed again where documents are built from it", () => {
  const summary = "3 of 7 asynchronous Apex jobs failed: Jane_Doe_Sync 3, FinanceSync 1.";
  const span = { start: summary.indexOf("Jane_Doe_Sync"), end: summary.indexOf("Jane_Doe_Sync") + "Jane_Doe_Sync".length };
  const stored = (): Finding =>
    ({
      id: "f-000000000001", ruleId: "int.failed-async-jobs", ruleVersion: 1, domain: "integrations", status: "issue", title: "Asynchronous jobs are failing",
      summary, recommendation: "Fix Jane_Doe_Sync first.", recommendationType: "investigate", severity: "high", confidence: "high",
      evidence: [{ kind: "engine", path: "int.failed-async-jobs", count: null, dateRange: null, exclusions: [], capturedAt: "2026-10-31T09:00:00.000Z" }],
      value: { kind: "not_sized", reason: "Not sized." }, effort: { size: "S" }, owner: "Admin", dependencies: [], guards: [], segmentsChecked: [], segmentExemptReason: null,
      subjects: [{ type: "Apex class", label: "Jane_Doe_Sync" }], facts: {}, notMeasurableReason: null, manualStepIds: [],
      orgWords: { summary: markSentence(summary, [span])!, title: markSentence("Asynchronous jobs are failing", [])! },
    }) as Finding;

  test("its summary, subjects and recommendation lose the name, its id and rule id stay, and the summary keeps its marks", () => {
    const p = withUsers(["Jane Doe"]);
    const out = rescrubFinding(stored(), p);
    assert.equal(out.summary, "3 of 7 asynchronous Apex jobs failed: [[user:U0001]]_Sync 3, FinanceSync 1.");
    assert.equal(out.subjects[0]!.label, "[[user:U0001]]_Sync");
    assert.equal(out.recommendation, "Fix [[user:U0001]]_Sync first.");
    assert.deepEqual([out.id, out.ruleId, out.evidence[0]!.kind === "engine" && out.evidence[0]!.path], ["f-000000000001", "int.failed-async-jobs", "int.failed-async-jobs"]);
    const start = out.summary.indexOf("[[user:U0001]]_Sync");
    assert.deepEqual(out.orgWords?.summary, { spans: [{ start, end: start + "[[user:U0001]]_Sync".length }], textSha256: textSha256(out.summary) });
    assert.deepEqual(out.orgWords?.title, stored().orgWords!.title);
  });

  test("one stored since comes back as it was", () => {
    const p = withUsers(["Jane Doe"]);
    const once = rescrubFinding(stored(), p);
    assert.equal(rescrubFinding(once, p), once);
  });

  test("loadRun, which every document is built from, reads it scrubbed", async () => {
    const { dir } = await runFromRecording();
    const map = JSON.parse(readFileSync(join(dir, "pseudonym-map.json"), "utf8")) as Array<{ token: string; id: string; name: string; aliases: string[] }>;
    writeFileSync(join(dir, "pseudonym-map.json"), JSON.stringify([...map, { token: "[[user:U0099]]", id: id(99), name: "Jane Doe", aliases: ["Jane Doe", id(99)] }]));
    const findings = JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Finding[];
    const old = { ...findings[0]!, summary: `${findings[0]!.summary} Jane_Doe_Sync` };
    writeFileSync(join(dir, "findings.json"), JSON.stringify([old, ...findings.slice(1)]));
    const read = loadRun(dir, { baseline: false }).input.findings[0]!;
    assert.equal(read.summary, `${findings[0]!.summary} [[user:U0099]]_Sync`);
  });
});
