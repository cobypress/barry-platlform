import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { AUTOMATIC_NO_STATED_PROBLEMS, buildReport, type BuiltReport } from "../../narrative/sections.ts";
import { fullReportHtml } from "../../render/full-report.ts";
import { AutomaticReplay, automaticSyntheticCalibration, CONSOLE_AUTOMATIC_LINE } from "../../testing/automatic.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { applyNarrative } from "../../narrative/apply.ts";
import type { NarrativeClient } from "../../narrative/client.ts";
import { intakeFromRow } from "../postgres-store.ts";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import ts from "typescript";
import { executiveHtml } from "../../render/executive.ts";
import { onePagerHtml } from "../../render/one-pager.ts";
import { micrositePages, pageText } from "../../microsite/pages.ts";
import { checkedDigest } from "../../digest/checked.ts";
import { AUTOMATIC_FORBIDDEN, readerText } from "../../narrative/prompt.ts";
import { checkSections } from "../release.ts";
import { createJobHandler } from "../worker.ts";
import { baseDeps, consoleRun, RUN_ID, runInput, syntheticConnection } from "./helpers.ts";
import { AUTOMATIC_STATED_UNLINKED } from "../../narrative/sections.ts";
import { loadWithStrict } from "../../testing/strict-folder.ts";

// The automatic run as production makes it (DECISIONS.md 860): the console
// starts every automatic check with its own line as the intake's stated
// problems (blackcloud-next lib/health-check/automatic/start.ts), and the
// worker reads the intake through intakeFromRow. That line is ours, not the
// customer's: it reaches no page and no prompt, and nothing a customer reads
// on a check made by code mentions a consultant.

const CONSOLE_LINE = CONSOLE_AUTOMATIC_LINE;
const CONSULTANT_LINK = "A consultant hasn't yet linked the stated problems to findings.";

const made = await runFromRecording({ calibration: await automaticSyntheticCalibration(), reviewMode: "automatic", transport: new AutomaticReplay() });
const loaded = loadWithStrict(made.dir);
const run = loaded.input.run;

/** The intake production gives an automatic run: the console's line, and the customer's answers when they gave some. */
const productionIntake = (customerAnswers: unknown = null) => intakeFromRow({ statedProblems: CONSOLE_LINE, customerAnswers, namedRepConsent: false, caseStudyConsent: false }, run);
const ANSWERS = { companyName: "Synthetic Co Ltd", industry: "technology", headcountBand: "51-200", problems: "Our forecast calls feel unreliable.", goals: "Grow new business." };

const engineBody = (report: BuiltReport, key: string): string => {
  const built = report.outputs.full_health_check;
  const section = built.sections.find((s) => s.key === key)!;
  return built.versions.find((v) => v.sectionId === section.id && v.source === "engine")!.body;
};

const capturing = (prompts: string[]): NarrativeClient => ({
  complete: async ({ prompt, model }) => {
    prompts.push(prompt);
    return { stopReason: "end_turn", text: JSON.stringify({ paragraphs: [] }), model };
  },
});

describe("an automatic run with the intake production gives it, and nothing the customer raised (DECISIONS.md 860)", () => {
  const input = { ...loaded.input, intake: productionIntake() };

  test("the console's line is read as a stated problem nobody raised: the fault this guards", () => {
    assert.deepEqual(input.intake.statedProblems.map((p) => [p.statement, p.raisedBy]), [[CONSOLE_LINE, undefined]]);
  });

  test("both sections say the customer hasn't told us yet; neither quotes our line or names a consultant", () => {
    const report = buildReport(input);
    assert.equal(engineBody(report, "stated_problems"), AUTOMATIC_NO_STATED_PROBLEMS);
    assert.equal(engineBody(report, "stated_vs_actual"), AUTOMATIC_NO_STATED_PROBLEMS);
  });

  test("the full report prints neither our line under \"In your words\" nor the consultant sentence", () => {
    const html = fullReportHtml(buildReport(input), loaded.pseudonyms);
    assert.ok(html.includes("In your words"));
    assert.ok(!html.includes(CONSOLE_LINE), "our line printed as the customer's words");
    assert.ok(!html.includes(CONSULTANT_LINK.replace(/'/g, "&#39;")) && !html.includes(CONSULTANT_LINK), "the consultant sentence printed");
  });

  test("no section's text, in any output, holds our line or the consultant sentence", () => {
    const bodies = Object.values(buildReport(input).outputs).flatMap((o) => o.versions.map((v) => v.body));
    for (const body of bodies) {
      assert.ok(!body.includes(CONSOLE_LINE), body.slice(0, 200));
      assert.ok(!body.includes(CONSULTANT_LINK), body.slice(0, 200));
    }
  });

  test("no prompt Claude is sent holds our line", async () => {
    const prompts: string[] = [];
    await applyNarrative(buildReport(input), capturing(prompts), loaded.pseudonyms);
    assert.ok(prompts.length > 0);
    for (const prompt of prompts) assert.ok(!prompt.includes(CONSOLE_LINE), "our line reached a prompt");
  });
});

describe("an automatic run whose customer raised a problem on the connect page's questions", () => {
  const input = { ...loaded.input, intake: productionIntake(ANSWERS) };

  test("the customer's problem is marked as theirs; our line is not", () => {
    assert.deepEqual(input.intake.statedProblems.map((p) => [p.statement, p.raisedBy]), [[CONSOLE_LINE, undefined], [ANSWERS.problems, "customer"]]);
  });

  test("their problem and their goals print as theirs, without our line", () => {
    const body = engineBody(buildReport(input), "stated_problems");
    assert.ok(body.includes(ANSWERS.problems));
    assert.ok(body.includes(ANSWERS.goals));
    assert.ok(!body.includes(CONSOLE_LINE));
  });

  test("the section that sets it against findings has our own sentence, naming nobody", () => {
    const body = engineBody(buildReport(input), "stated_vs_actual");
    assert.equal(body, AUTOMATIC_STATED_UNLINKED);
    assert.notEqual(body, CONSULTANT_LINK);
    assert.doesNotMatch(body, /consultant/i);
  });

  test("Claude is sent their problem, and not our line", async () => {
    const prompts: string[] = [];
    await applyNarrative(buildReport(input), capturing(prompts), loaded.pseudonyms);
    assert.ok(prompts.some((p) => p.includes(ANSWERS.problems)));
    for (const prompt of prompts) assert.ok(!prompt.includes(CONSOLE_LINE), "our line reached a prompt");
  });
});

/**
 * Every page an automatic run released by code prints, as its reader sees it,
 * with the org's own words left out: the names the pseudonymiser knows, the
 * calibration's stage and record type names, and what the customer told us.
 */
function printed(intake: ReturnType<typeof productionIntake>): Record<string, string> {
  const input = { ...loaded.input, intake };
  const report = buildReport(input);
  // Released by code: each section checked, and a failed draft fallen back to ours (there are no drafts here: every word is the engine's).
  assert.deepEqual(checkSections(report, loaded.pseudonyms), { fellBack: 0, failed: 0 });
  const p = loaded.pseudonyms;
  const digest = checkedDigest({ input, pseudonyms: p, inventory: null, madeAt: "2026-11-24T09:00:00.000Z", ...loaded.strict }).digest;
  const org = [...input.calibration.stages.map((x) => x.name), ...(input.calibration.scope.recordTypes === "all" ? [] : input.calibration.scope.recordTypes), ...intake.statedProblems.filter((x) => x.raisedBy === "customer").map((x) => x.statement), ...(ANSWERS.goals ? [ANSWERS.goals] : [])];
  const leaveOut = (text: string): string => org.reduce((t, w) => t.split(w).join(" "), p.scrub(text));
  return {
    executive: leaveOut(readerText(executiveHtml(report, p))),
    full: leaveOut(readerText(fullReportHtml(report, p))),
    ceo: leaveOut(readerText(onePagerHtml(report, p))),
    microsite: leaveOut(micrositePages(report, p).map((page) => pageText(page.html)).join("\n")),
    // The digest's lists of rule ids are never printed (DECISIONS.md 718).
    digest: leaveOut(JSON.stringify(digest ? { ...digest, rulesRun: [], rulesKnown: [] } : null)),
  };
}

const hits = (pages: Record<string, string>, patterns: readonly RegExp[]): string[] =>
  Object.entries(pages).flatMap(([page, text]) => patterns.flatMap((p) => [...text.matchAll(new RegExp(p.source, "gi"))].map((m) => `${page}: ${text.slice(Math.max(0, m.index - 60), m.index + 60).replace(/\s+/g, " ")}`)));

describe("the walk: every engine text an automatic run's documents, microsite and digest print (DECISIONS.md 860)", () => {
  test("with nothing the customer raised: none of the automatic guard's words", () => assert.deepEqual(hits(printed(productionIntake()), AUTOMATIC_FORBIDDEN), []));
  test("with a problem the customer raised: none either", () => assert.deepEqual(hits(printed(productionIntake(ANSWERS)), AUTOMATIC_FORBIDDEN), []));
  test("no automatic run's finding has an owner naming Black Cloud, or a consultant", () => {
    for (const f of loaded.input.findings) assert.doesNotMatch(f.owner, /Black Cloud|consultant/i, `${f.ruleId}: ${f.owner}`);
    // The one finding whose owner is ours is reached only with a calibration a person confirmed, which an automatic run never has.
    assert.equal(loaded.input.findings.find((f) => f.ruleId === "pipe.unmapped-stages")?.status, "not_measurable");
  });
});

/**
 * Each refusal connect-job can give an automatic link, as the admin reads it:
 * `ask` as the automatic link chooses it, and any other value as X.
 */
function automaticRefusals(): string[] {
  const root = join(import.meta.dirname, "..");
  const texts: string[] = [];
  const consts = new Map<string, string>();
  for (const file of ["connect-job.ts", "apps.ts"]) {
    const source = ts.createSourceFile(file, readFileSync(join(root, file), "utf8"), ts.ScriptTarget.Latest, true);
    const text = (node: ts.Node): string | null => {
      if (ts.isStringLiteral(node) || ts.isNoSubstitutionTemplateLiteral(node)) return node.text;
      if (ts.isTemplateExpression(node)) return node.head.text + node.templateSpans.map((span) => `${/\bask\b/.test(span.expression.getText()) ? "Get in touch with us" : "X"}${span.literal.text}`).join("");
      return null;
    };
    const visit = (node: ts.Node, inside: boolean): void => {
      if (ts.isVariableDeclaration(node) && ts.isIdentifier(node.name) && /_AT_CONNECT$/.test(node.name.text) && node.initializer) consts.set(node.name.text, text(node.initializer) ?? "");
      const refusing = inside || (ts.isNewExpression(node) && node.expression.getText() === "Refusal") || (ts.isFunctionDeclaration(node) && node.name?.text === "exchangeReason");
      const t = refusing ? text(node) : null;
      if (t !== null && /\s/.test(t.trim())) texts.push(t);
      ts.forEachChild(node, (child) => visit(child, refusing));
    };
    visit(source, false);
  }
  return [...texts, ...consts.values()];
}

describe("the connect refusals an automatic link can give (DECISIONS.md 860, item 5 of its brief)", () => {
  // "Get in touch with us" is the wording decision 693 chose for an automatic link, so that one pattern is not read here.
  const patterns = AUTOMATIC_FORBIDDEN.filter((p) => !p.test("Get in touch with us"));
  test("found at least the ones they hold", () => assert.ok(automaticRefusals().length >= 15));
  test("none names a consultant", { todo: "the two refusals in apps.ts:23 and connect-job.ts:46 wait on the console's copies (see the lane's report)" }, () => {
    assert.deepEqual(automaticRefusals().filter((t) => patterns.some((p) => p.test(t))), []);
  });
});

describe("released by code, with the intake production gives it (DECISIONS.md 860)", async () => {
  const runRow = consoleRun({ reviewMode: "automatic" });
  const deps = baseDeps({ dataTransport: new AutomaticReplay(), automatic: { on: true } });
  const intake = intakeFromRow({ statedProblems: CONSOLE_LINE, customerAnswers: null, namedRepConsent: false, caseStudyConsent: false }, runRow);
  deps.store.addRun(runInput({ run: runRow, calibration: await automaticSyntheticCalibration(), intake, answers: [] }));
  await deps.tokens.save(syntheticConnection());
  const outcome = await createJobHandler(deps)({ kind: "run", runId: RUN_ID }, { final: false });
  const out = deps.store.runs.get(RUN_ID)!.output!;

  test("it is released, with no person", () => assert.deepEqual(outcome, { outcome: "done", detail: `Run ${RUN_ID} is released` }));
  test("what it saved for the customer holds neither our line nor the consultant sentence", () => {
    const current = new Set(out.sections.map((s) => s.currentVersionId));
    const saved = out.versions.filter((v) => current.has(v.id));
    assert.ok(saved.length > 0);
    for (const v of saved) {
      assert.ok(!v.body.includes(CONSOLE_LINE), v.body.slice(0, 200));
      assert.ok(!v.body.includes(CONSULTANT_LINK), v.body.slice(0, 200));
    }
    assert.ok(saved.some((v) => v.body === AUTOMATIC_NO_STATED_PROBLEMS));
  });
});
