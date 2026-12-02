import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { createDecipheriv } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { buildReport, type ReportInput } from "../../narrative/sections.ts";
import { Pseudonymiser, type PseudonymEntry } from "../../privacy/pseudonymiser.ts";
import { areaWeight, scoreDomains } from "../../domains/scoring.ts";
import { scorecard } from "../../narrative/select.ts";
import { rankScorecard } from "../../render/charts.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration } from "../../testing/replay.ts";
import { checkNumbers } from "../../numbercheck/index.ts";
import { buildMicrositePages, pageText } from "../pages.ts";
import { syntheticInterviews } from "../../testing/interviews.ts";
import { micrositeKey, MicrositeKeyError, sealPages } from "../seal.ts";

// The console's fixed vector (blackcloud-next docs/health-check/microsite-crypto-vector.json). Synthetic.
const VECTOR = {
  keyBase64: "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=",
  ivBase64url: "oKGio6Slpqeoqaqr",
  runId: "run-vector-0001",
  plaintext: '{"pages":[{"slug":"summary","title":"Summary","html":"<h1>Synthetic Co: your Salesforce health check</h1><p>Score 64 out of 100.</p>"}]}',
  sealed:
    "v1.oKGio6Slpqeoqaqr.Es7_G-Gi6vBVNN6WVUb_BQ.wvNNB5rQKSZFVdlJgulV43XtkmotBQ3lVSL30XA6sUFdtLvyzYHFWUAXsuCEGmxPbdsc5va5wr152tCJrEJvDdgrwMTtRHbRo_8zhiKJmrOo7HAkCpU3VqGXp1aTr3XCbLthNn3OMJiatT5IIAWTtITyb0Pxv6ml5I4ultt3AvvGojbBE7i2jg",
};

const open = (sealed: string, runId: string, key: Buffer): string => {
  const [, iv, tag, ct] = sealed.split(".");
  const d = createDecipheriv("aes-256-gcm", key, Buffer.from(iv!, "base64url"));
  d.setAAD(Buffer.from(runId, "utf8"));
  d.setAuthTag(Buffer.from(tag!, "base64url"));
  return Buffer.concat([d.update(Buffer.from(ct!, "base64url")), d.final()]).toString("utf8");
};

describe("sealing the microsite", () => {
  test("matches the console's fixed vector exactly", () => {
    const key = Buffer.from(VECTOR.keyBase64, "base64");
    assert.equal(sealPages(VECTOR.plaintext, VECTOR.runId, key, Buffer.from(VECTOR.ivBase64url, "base64url")), VECTOR.sealed);
  });

  test("a value sealed for one run won't open as another's", () => {
    const key = Buffer.from(VECTOR.keyBase64, "base64");
    const sealed = sealPages("{}", "run-a", key);
    assert.equal(open(sealed, "run-a", key), "{}");
    assert.throws(() => open(sealed, "run-b", key));
  });

  test("the key is 32 bytes of base64, different from both connect keys, and optional", () => {
    assert.equal(micrositeKey({}), null);
    assert.throws(() => micrositeKey({ HC_MICROSITE_KEY: "not base64!" }), MicrositeKeyError);
    assert.throws(() => micrositeKey({ HC_MICROSITE_KEY: Buffer.alloc(16).toString("base64") }), MicrositeKeyError);
    const same = Buffer.alloc(32, 7).toString("base64");
    assert.throws(() => micrositeKey({ HC_MICROSITE_KEY: same, HC_CONNECT_KEY: same }), /differ from HC_CONNECT_KEY/);
    assert.equal(micrositeKey({ HC_MICROSITE_KEY: same })?.length, 32);
  });
});

describe("the microsite's pages", async () => {
  const { output, run, dir } = await runFromRecording({ answers: loadAnswers() });
  const pseudonyms = new Pseudonymiser(JSON.parse(readFileSync(join(dir, "pseudonym-map.json"), "utf8")) as PseudonymEntry[]);
  const input: ReportInput = { run, calibration: loadCalibration(), findings: output!.findings, metrics: output!.metrics, manualSteps: output!.manualSteps, scores: scoreDomains(run.modules, output!.findings) };
  const report = buildReport(input);
  const { pages } = buildMicrositePages(report, pseudonyms);

  test("the overview lists every line behind the total, with its range, adding up to it (DECISIONS.md 326)", () => {
    const overview = pages.find((p) => p.slug === "overview")!.html;
    for (const g of report.value.groups.filter((x) => x.kind !== "exposure")) assert.ok(overview.includes(g.label.replace(/'/g, "&#39;")), g.label);
    assert.match(overview, /Total, each counted once/);
    assert.match(overview, /Kept apart from this total/);
  });

  test("references sit apart from their words, charts say what they show, and the interview table stacks on a phone (DECISIONS.md 329)", () => {
    const withInterviews = buildMicrositePages(buildReport({ ...input, interviews: syntheticInterviews() }), pseudonyms).pages;
    const overview = withInterviews.find((p) => p.slug === "overview")!.html;
    assert.match(overview, /\.bcr \.ref \{[^}]*margin-left: 4px/);
    assert.match(overview, /<table class="stack">/);
    assert.match(overview, /<td data-label="Role">/);
    assert.match(overview, /@media \(max-width: 600px\)/);
    const all = pages.map((p) => p.html).join("");
    if (all.includes("doc-cols charts")) assert.match(all, /<h3 class="cap">Monthly active users<\/h3>/);
  });

  test("the plan shows days 1 to 30's quick wins as their own box (DECISIONS.md 366)", () => {
    const plan = pages.find((p) => p.slug === "plan")!.html;
    assert.match(plan, /<div class="good"><h2 style="margin-top:4px">Small jobs, also in days 1 to 30<\/h2>/);
    assert.ok(plan.indexOf("Small jobs, also in days 1 to 30") > plan.indexOf("Days 1 to 30: Stabilise"));
  });

  test("an overview, every issue, the plan, the comparison when there's one, and the org documented", () => {
    assert.deepEqual(pages.map((p) => p.slug), ["overview", "issues", "plan", "compare", "org"]);
    for (const p of pages) assert.match(p.slug, /^[a-z0-9][a-z0-9-]{0,79}$/);
    const issues = pages.find((p) => p.slug === "issues")!.html;
    // Each issue's title as stored, its people named, as the page prints it (DECISIONS.md 830).
    const named = pseudonyms.customerWords();
    for (const f of report.namedFindings.filter((x) => x.status === "issue")) assert.ok(issues.includes(f.id) || issues.includes(named(f.title).replace(/'/g, "&#39;")), f.title);
  });

  test("nothing runs or loads from elsewhere, and no name token survives", () => {
    for (const p of pages) {
      // A link may only jump within its own page, to an id the page holds (DECISIONS.md 410): it loads nothing.
      assert.doesNotMatch(p.html, /<script|<iframe|<link|src=|href=(?!"#[a-z0-9-]+")|url\(|@import|on\w+=/i, p.slug);
      for (const [, id] of p.html.matchAll(/href="#([a-z0-9-]+)"/g)) assert.ok(p.html.includes(`id="${id}"`), `${p.slug}: #${id} is on the page`);
      assert.doesNotMatch(p.html, /\[\[user:/, p.slug);
    }
  });

  test("every issue is reached from links to its area, in the scorecard's order, with what good looks like after the issues (DECISIONS.md 410)", () => {
    const html = pages.find((p) => p.slug === "issues")!.html;
    const jumps = [...html.matchAll(/<a href="#(area-[a-z0-9-]+)">/g)].map((m) => m[1]!);
    const sections = [...html.matchAll(/<section id="(area-[a-z0-9-]+)">/g)].map((m) => m[1]!);
    assert.ok(jumps.length > 5);
    assert.deepEqual(jumps, sections, "a link for every area, in the order the areas come");
    const ranked = rankScorecard(scorecard(report.teamFindings, report.input.scores ?? []), areaWeight).filter((row) => report.teamFindings.some((f) => f.domain === row.domain && f.status === "issue"));
    assert.deepEqual(sections, ranked.map((row) => `area-${row.domain.replace(/_/g, "-")}`));
    for (const section of html.split("<section ").slice(1)) {
      const good = section.indexOf("What good looks like");
      if (good >= 0) assert.ok(good > section.lastIndexOf('<div class="issue">'), "what good looks like follows the area's issues");
    }
  });

  test("every figure on every page traces to the report", () => {
    for (const p of pages) assert.deepEqual(checkNumbers(pageText(p.html), report.dataset).unmatched, [], p.slug);
  });

  test("a page with a figure the report doesn't hold stops the microsite", () => {
    const tampered = { ...report, value: { ...report.value, total: { ...report.value.total, expected: report.value.total.expected + 123_457 } } };
    assert.throws(() => buildMicrositePages(tampered, pseudonyms), /number check/);
  });
});
