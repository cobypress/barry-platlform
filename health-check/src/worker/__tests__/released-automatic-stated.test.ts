import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { cpSync, mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { approvedReport, renderReleased, type ApprovedRun, type ReleasedDocuments } from "../../render/render-released.ts";
import { loadRun } from "../../render/render-run.ts";
import { AUTOMATIC_NO_STATED_PROBLEMS, AUTOMATIC_STATED_UNLINKED, buildReport, CONSULTANT_STATED_UNLINKED } from "../../narrative/sections.ts";
import type { NarrativeClient } from "../../narrative/client.ts";
import { readerText } from "../../narrative/prompt.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import { AutomaticReplay, automaticSyntheticCalibration, CONSOLE_AUTOMATIC_LINE } from "../../testing/automatic.ts";
import type { Intake } from "../../narrative/intake.ts";
import type { ReportSection, SectionVersion } from "../../schemas/index.ts";
import type { DocumentDrive, FolderSharing } from "../drive.ts";
import { createJobHandler } from "../worker.ts";
import type { DocumentsJobInput } from "../types.ts";
import { forbiddenInFrame, PORTAL_OUTPUTS, type PortalDocumentsSwitch } from "../portal-documents.ts";
import { intakeFromRow } from "../postgres-store.ts";
import type { MemoryWorkerStore } from "../memory-store.ts";
import { baseDeps, consoleRun, RUN_ID, runInput, syntheticConnection } from "./helpers.ts";

// Decision 863: a check made by code and released before decision 860 keeps
// the section text it was released with. Its stated-problem sections were
// written about the console's own line: the engine's copy quoted that line
// under "In your words" and said a consultant would link it, and a Claude
// draft there was written about it. At documents time such a check prints the
// engine's text as built now, so its documents come out right and are not held
// by 860's backstop. This is the independent review's probe of 860, kept.

const KEY = randomBytes(32);
const ON: PortalDocumentsSwitch = { on: true, key: KEY, keyProblem: null };
const PORTAL = { kind: "documents" as const, runId: RUN_ID, deliver: "portal" as const };
const LINE = CONSOLE_AUTOMATIC_LINE;
const CONSULTANT_PREFIX = "A consultant hasn";
const ANSWERS = { companyName: "Synthetic Co Ltd", industry: "technology", headcountBand: "51-200", problems: "Our forecast calls feel unreliable.", goals: "Grow new business." };

/** What a pre-860 engine stored for a check made by code: our line, under the summary and as a stated problem. */
const OLD_STATED = `${LINE}\n\n${LINE}`;
const OLD_DRAFT = "This bears on what you told us.";
/** The stated-against-findings draft Claude wrote about our line, as stored. */
const OLD_STATED_DRAFT = "What you told us is borne out by what we found.";
const CUSTOMER_DRAFT = "Your concern about forecast calls bears on what we found in the pipeline.";

/** Claude writing one sentence for every section it is asked to draft. */
const writing = (text: string): NarrativeClient => ({
  complete: async ({ prompt, model }) => {
    const ids = (JSON.parse(prompt.slice(prompt.indexOf("<sources>") + 9, prompt.indexOf("</sources>"))) as Array<{ id: string }>).map((s) => s.id).slice(0, 1);
    return { stopReason: "end_turn", text: JSON.stringify({ paragraphs: [{ text, sources: ids }] }), model };
  },
});

const untouchable = <T extends object>(what: string): T =>
  new Proxy({} as T, {
    get: (_t, prop) => {
      if (prop === "then") return undefined;
      if (prop === "rootFolderId") return "root-folder-0001";
      return () => assert.fail(`${what}.${String(prop)} was called for a portal make`);
    },
  });

type Stored = Record<string, { body: string; source: SectionVersion["source"] }>;

/**
 * The synthetic automatic run with production's intake, released by code, then
 * its documents made for the portal from section versions as an older engine
 * stored them (`stored`, by output:key). Returns what each page printed.
 */
async function releasedThenMade(client: NarrativeClient, customerAnswers: unknown, stored: Stored) {
  const runRow = consoleRun({ reviewMode: "automatic" });
  const intake: Intake = intakeFromRow({ statedProblems: LINE, customerAnswers, namedRepConsent: false, caseStudyConsent: false }, runRow);
  const deps = baseDeps({ dataTransport: new AutomaticReplay(), automatic: { on: true }, narrative: client });
  deps.store.addRun(runInput({ run: runRow, calibration: await automaticSyntheticCalibration(), intake, answers: [] }));
  await deps.tokens.save(syntheticConnection());
  const released = await createJobHandler(deps)({ kind: "run", runId: RUN_ID }, { final: false });
  const pages: Record<string, string> = {};
  const made: { last?: ReleasedDocuments } = {};
  Object.assign(deps, {
    portalDocuments: ON,
    drive: untouchable<DocumentDrive>("drive"),
    sharing: untouchable<FolderSharing>("sharing"),
    micrositeKey: randomBytes(32),
    alert: async () => {},
    renderReleased: async (dir: string, approved: ApprovedRun, out: string) => {
      const result = await renderReleased(dir, { ...approved, portal: { onPrinted: (doc, html) => ((pages[doc] = html), approved.portal?.onPrinted(doc, html)) } }, out);
      if (!("refused" in result)) made.last = result;
      return result;
    },
  });
  const store = deps.store as MemoryWorkerStore;
  const row = store.runs.get(RUN_ID)!;
  const out = row.output!;
  const current = new Set(out.sections.map((s) => s.currentVersionId));
  const input: DocumentsJobInput = { run: structuredClone(row.run), intake, sections: structuredClone(out.sections), versions: structuredClone(out.versions.filter((v) => current.has(v.id))), overrides: [], preparedBy: null, state: null, driveFolderId: null, files: [] };
  let replaced = 0;
  for (const s of input.sections) {
    const old = stored[`${s.output}:${s.key}`];
    if (!old) continue;
    Object.assign(input.versions.find((v) => v.id === s.currentVersionId)!, old);
    replaced++;
  }
  assert.equal(replaced, Object.keys(stored).length, "every stored version found its section");
  const versionsBefore = structuredClone(out.versions);
  store.addDocumentsJob(input);
  const outcome = await createJobHandler(deps)(PORTAL, { final: true });
  return { released, outcome, pages, made, rows: PORTAL_OUTPUTS.map((o) => store.portalDocuments.get(`${RUN_ID}|${o}`)), flags: store.flagsOf(RUN_ID), versionsBefore, versionsAfter: store.runs.get(RUN_ID)!.output!.versions };
}

/** The text of one section of the full report as printed: from its heading to the next. */
const sectionText = (html: string, heading: string): string => {
  const text = readerText(html);
  const at = text.indexOf(heading);
  assert.ok(at >= 0, `the full report has "${heading}"`);
  return text.slice(at, at + 600);
};

const OLD_REFUSED: Stored = {
  "full_health_check:stated_problems": { body: OLD_STATED, source: "engine" },
  "full_health_check:stated_vs_actual": { body: CONSULTANT_STATED_UNLINKED, source: "engine" },
  "raw_notes:intake_summary": { body: OLD_STATED, source: "engine" },
};
const OLD_ACCEPTED: Stored = { ...OLD_REFUSED, "full_health_check:stated_vs_actual": { body: OLD_STATED_DRAFT, source: "claude_draft" } };

for (const [shape, client, stored] of [
  ["its draft refused: the engine's stored text quotes our line and names a consultant", writing("A consultant reviewed it, and will walk you through it."), OLD_REFUSED],
  ["its draft accepted: Claude's stored draft was written about our line", writing(OLD_DRAFT), OLD_ACCEPTED],
] as const) {
  describe(`a check made by code, released before 860, ${shape} (DECISIONS.md 863)`, async () => {
    const r = await releasedThenMade(client, null, stored);

    test("it was released by code, and its three documents are sealed, none held, no flag", () => {
      assert.deepEqual(r.released, { outcome: "done", detail: `Run ${RUN_ID} is released` });
      assert.equal(r.outcome.outcome, "done", r.outcome.detail);
      assert.deepEqual(r.rows.map((row) => row?.heldForUs), [false, false, false]);
      assert.deepEqual(r.flags, []);
    });
    test("the number check and the layout check pass on the documents as printed", () => {
      assert.deepEqual(r.made.last?.held, []);
      assert.equal(r.made.last?.repairs, "none");
      for (const doc of ["executive", "full", "ceo"]) assert.deepEqual(forbiddenInFrame(r.pages[doc]!), [], doc);
    });
    test("the full report holds neither the consultant sentence nor our line", () => {
      const text = readerText(r.pages.full!);
      assert.ok(!text.includes(CONSULTANT_PREFIX), "the consultant sentence printed");
      assert.ok(!text.includes(LINE), "our line printed");
      for (const doc of ["executive", "ceo"]) assert.ok(!readerText(r.pages[doc]!).includes(LINE), doc);
    });
    test("both sections read that the customer hasn't told us yet", () => {
      const said = readerText(AUTOMATIC_NO_STATED_PROBLEMS);
      assert.ok(sectionText(r.pages.full!, "In your words").includes(said));
      const text = readerText(r.pages.full!);
      assert.equal(text.split(said).length - 1, 2, "printed once for each section");
      assert.ok(!text.includes(OLD_STATED_DRAFT), "the draft written about our line printed");
    });
    test("the documents make rewrites no stored version", () => assert.deepEqual(r.versionsAfter, r.versionsBefore));
  });
}

describe("a check made by code whose customer raised a problem, with Claude's draft setting it against findings (DECISIONS.md 863)", async () => {
  const stored: Stored = { "full_health_check:stated_vs_actual": { body: CUSTOMER_DRAFT, source: "claude_draft" } };
  const r = await releasedThenMade(writing(OLD_DRAFT), ANSWERS, stored);

  test("sealed, none held, no flag", () => {
    assert.equal(r.outcome.outcome, "done", r.outcome.detail);
    assert.deepEqual(r.rows.map((row) => row?.heldForUs), [false, false, false]);
    assert.deepEqual(r.flags, []);
    assert.deepEqual(r.made.last?.held, []);
  });
  test("the draft still prints: it is about a real problem", () => {
    const text = readerText(r.pages.full!);
    assert.ok(text.includes(CUSTOMER_DRAFT));
    assert.ok(text.includes(ANSWERS.problems));
    assert.ok(!text.includes(LINE));
    assert.ok(!text.includes(readerText(AUTOMATIC_NO_STATED_PROBLEMS)));
  });
});

describe("a check made by code whose customer raised a problem, released before 860 in the engine's own words (DECISIONS.md 863)", async () => {
  // What the engine stored then: our line beside the customer's problem, and the consultant sentence where nothing linked it.
  const stored: Stored = {
    "full_health_check:stated_problems": { body: `${LINE}\n\n${ANSWERS.problems}`, source: "engine" },
    "full_health_check:stated_vs_actual": { body: CONSULTANT_STATED_UNLINKED, source: "engine" },
  };
  const r = await releasedThenMade(writing("A consultant reviewed it, and will walk you through it."), ANSWERS, stored);

  test("sealed, none held, no flag", () => {
    assert.equal(r.outcome.outcome, "done", r.outcome.detail);
    assert.deepEqual(r.rows.map((row) => row?.heldForUs), [false, false, false]);
    assert.deepEqual(r.flags, []);
    assert.deepEqual(r.made.last?.held, []);
  });
  test("the engine's sections print as it writes them now: the customer's problem, our sentence naming nobody, no line of ours", () => {
    const text = readerText(r.pages.full!);
    assert.ok(text.includes(ANSWERS.problems));
    assert.ok(text.includes(readerText(AUTOMATIC_STATED_UNLINKED)));
    assert.ok(!text.includes(CONSULTANT_PREFIX));
    assert.ok(!text.includes(LINE));
  });
});

describe("a consultant-led check prints its approved text exactly as stored (DECISIONS.md 863)", async () => {
  const { dir: recorded } = await runFromRecording({ answers: loadAnswers() });
  const dir = join(mkdtempSync(join(tmpdir(), "hc-863-")), "hc-2026-10-31-0000000c");
  cpSync(recorded, dir, { recursive: true });
  const report = buildReport(loadRun(dir).input);
  const OLD = "The stored copy, as a consultant approved it.";
  const sections: ReportSection[] = [];
  const versions: SectionVersion[] = [];
  for (const built of Object.values(report.outputs)) {
    for (const s of built.sections) {
      const v = built.versions.find((x) => x.id === s.currentVersionId)!;
      sections.push({ ...s, status: "approved", currentVersionId: v.id, approval: { approvedBy: "consultant@example.com", approvedAt: "2026-11-23T09:00:00.000Z" } });
      versions.push(["stated_problems", "stated_vs_actual", "overview"].includes(s.key) && s.output === "full_health_check" ? { ...v, body: OLD } : v);
    }
  }
  test("its engine sections, stated-problem sections included, print the stored text, not the engine's now", () => {
    const { report: made } = approvedReport(dir, { intake: null, sections, versions, overrides: [] });
    const full = made.outputs.full_health_check;
    for (const key of ["stated_problems", "stated_vs_actual", "overview"]) {
      const s = full.sections.find((x) => x.key === key)!;
      assert.equal(full.versions.find((v) => v.id === s.currentVersionId)!.body, OLD, key);
    }
  });
});
