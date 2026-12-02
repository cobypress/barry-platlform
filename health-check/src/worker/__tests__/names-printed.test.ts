import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { cpSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { strFromU8, unzipSync } from "fflate";
import type { NarrativeClient } from "../../narrative/client.ts";
import { buildReport } from "../../narrative/sections.ts";
import { buildPlan, topIssues } from "../../narrative/select.ts";
import { MASK } from "../../render/repair.ts";
import { loadRun, OUTPUT_FILES } from "../../render/render-run.ts";
import { renderReleased, type ApprovedRun, type ReleasedDocuments } from "../../render/render-released.ts";
import type { Transport, TransportRequest, TransportResponse } from "../../salesforce/transport.ts";
import type { Finding, ReportSection, SectionVersion } from "../../schemas/index.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import { USERS } from "../../testing/synthetic-org.ts";
import { isSalesforceUserName } from "../../privacy/pseudonymiser.ts";
import { processDocumentsJob } from "../documents-job.ts";
import type { DocumentDrive, DriveItem } from "../drive.ts";
import { PORTAL_OUTPUTS, type PortalDocumentsSwitch } from "../portal-documents.ts";
import type { MemoryWorkerStore } from "../memory-store.ts";
import { createJobHandler } from "../worker.ts";
import type { DocumentsJobInput } from "../types.ts";
import { baseDeps, consoleRun, INTAKE, RUN_ID, runInput, syntheticConnection } from "./helpers.ts";

// Decision 830 through the worker's own jobs: the run job, then the documents
// job, on an automatic run (the portal's make) and on a consultant-led run
// (Drive, the microsite and the benchmark). The customer's documents and the
// microsite (832) name a person in a finding's own words; nothing the worker stores in the clear,
// nothing sent to Claude, and no digest does (decision 831: a name is stored
// only inside the customer's sealed documents).

// The synthetic org's admin, whom cfg.setup-change-concentration names, is planted under another name at the source.
const ADMIN = "Jo Ellis";
/**
 * A name with a number the number check reads as a figure to trace (DECISIONS.md 682), and one the synthetic org's
 * data does not hold (asserted below): "Agent 47 Smith" hid the fault, since 47 is in the data and traced, while
 * "Agent 9173 Smith" held the portal's make until a person with such a name was printed by role (DECISIONS.md 834).
 */
const DIGITS = "Agent 9173 Smith";
/** A 40-character name. */
const LONG = "Maximilian Alexander Fitzgerald-Worthing";
assert.equal(LONG.length, 40);
const PEOPLE = USERS.map((u) => u.name).filter((n) => !isSalesforceUserName(n));

/** The org as recorded, with one user's name changed wherever Salesforce returns it. */
class Renamed implements Transport {
  readonly #inner: Transport;
  readonly #from: string;
  readonly #to: string;
  constructor(inner: Transport, from: string, to: string) {
    this.#inner = inner;
    this.#from = JSON.stringify(from);
    this.#to = JSON.stringify(to);
  }
  async send(request: TransportRequest): Promise<TransportResponse> {
    const res = await this.#inner.send(request);
    return { status: res.status, header: (name) => res.header(name), text: res.text.split(this.#from).join(this.#to) };
  }
}

/** Claude, as a stub: every prompt kept, and a draft that cites the first source. */
function capturing(prompts: string[]): NarrativeClient {
  return {
    complete: async ({ prompt, model }) => {
      prompts.push(prompt);
      const ids = (JSON.parse(prompt.slice(prompt.indexOf("<sources>") + 9, prompt.indexOf("</sources>"))) as Array<{ id: string }>).map((s) => s.id).slice(0, 1);
      return { stopReason: "end_turn", text: JSON.stringify({ paragraphs: [{ text: "The forecast leans on hand adjustments.", sources: ids }] }), model };
    },
  };
}

/** Everything the store holds in the clear, as text: the sealed bytes are left out here and searched apart. */
function plainStore(store: MemoryWorkerStore): string {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(store)) out[k] = v instanceof Map ? [...v.entries()] : v;
  return JSON.stringify(out, (key, value) => (key === "sealed" || key === "sealedPages" ? "[sealed]" : value));
}

/** Whether these bytes hold the name as plain text, in any of the encodings a file might write it in. */
const holdsPlain = (bytes: Buffer, name: string): boolean => ["utf8", "latin1", "utf16le"].some((enc) => bytes.includes(Buffer.from(name, enc as BufferEncoding)));

const ON: PortalDocumentsSwitch = { on: true, key: randomBytes(32), keyProblem: null };

/** An automatic run of the synthetic org with its admin under this name, released by code, then the portal's make, with the real renderer watched. */
async function automaticRun(name: string) {
  const prompts: string[] = [];
  const deps = baseDeps({ dataTransport: new Renamed(new AutomaticReplay(), ADMIN, name), automatic: { on: true }, narrative: capturing(prompts) });
  deps.store.addRun(runInput({ run: consoleRun({ reviewMode: "automatic" }), calibration: await automaticSyntheticCalibration(), intake: null, answers: [] }));
  await deps.tokens.save(syntheticConnection());
  const handle = createJobHandler(deps);
  const ran = await handle({ kind: "run", runId: RUN_ID }, { final: false });
  const pages: Record<string, string> = {};
  const made: { last?: ReleasedDocuments; out?: string } = {};
  Object.assign(deps, {
    portalDocuments: ON,
    micrositeKey: randomBytes(32),
    alert: async () => {},
    renderReleased: async (dir: string, approved: ApprovedRun, out: string) => {
      const result = await renderReleased(dir, { ...approved, portal: { onPrinted: (doc, html) => ((pages[doc] = html), approved.portal?.onPrinted(doc, html)) } }, out);
      if (!("refused" in result)) made.last = result;
      made.out = out;
      return result;
    },
  });
  const stored = deps.store.runs.get(RUN_ID)!;
  const current = new Set(stored.output!.sections.map((s) => s.currentVersionId));
  deps.store.addDocumentsJob({ run: structuredClone(stored.run), intake: null, sections: structuredClone(stored.output!.sections), versions: structuredClone(stored.output!.versions.filter((v) => current.has(v.id))), overrides: [], preparedBy: null, state: null, driveFolderId: null, files: [] });
  const madeOutcome = await handle({ kind: "documents", runId: RUN_ID, deliver: "portal" }, { final: true });
  return { deps, store: deps.store, ran, madeOutcome, pages, made, prompts };
}

// The same run with the admin's own name: the layout checks' findings a name mustn't add to. Its full health check has
// one overflow, on its page 84, on the code before 830 too, where every finding printed at team level.
const asRecorded = await automaticRun(ADMIN);
/** Another person's issue on the same run, as the full health check prints it named: the words after their name. */
const OTHER = (() => {
  const run = loadRun(join(asRecorded.deps.runsDir, RUN_ID));
  const admin = run.pseudonyms.entries().find((e) => e.name === ADMIN)!.token;
  for (const f of asRecorded.store.runs.get(RUN_ID)!.output!.findings) {
    for (const m of f.title.matchAll(/\[\[user:[^\]]+\]\]/g)) {
      if (m[0] === admin) continue;
      const who = run.pseudonyms.entries().find((e) => e.token === m[0])!.name;
      const words = `${who}${f.title.slice(m.index! + m[0].length).split(/[,.(]/)[0]}`;
      if (asRecorded.pages.full!.includes(words)) return { who, words };
    }
  }
  return { who: "", words: "" };
})();

for (const name of [DIGITS, LONG]) {
  describe(`an automatic run whose admin is called "${name}" (DECISIONS.md 830, 831)`, async () => {
    const { deps, store, ran, madeOutcome, pages, made, prompts } = await automaticRun(name);
    const others = PEOPLE.filter((p) => p !== ADMIN);

    test("is released by code, and its portal documents are made, with nothing held, withheld or masked", () => {
      assert.deepEqual(ran, { outcome: "done", detail: `Run ${RUN_ID} is released` });
      assert.equal(store.held.has(RUN_ID), false);
      assert.equal(madeOutcome.outcome, "done", madeOutcome.detail);
      assert.equal(made.last?.repairs, "none");
      assert.deepEqual(made.last?.held, []);
      for (const output of PORTAL_OUTPUTS) assert.equal(store.portalDocuments.get(`${RUN_ID}|${output}`)!.heldForUs, false, output);
      for (const doc of ["executive", "full", "ceo"]) assert.ok(!pages[doc]!.includes(MASK) && !pages[doc]!.includes("detail withheld"), doc);
    });

    if (name === LONG) {
      test("the full health check prints the name in the finding's own words, and every page passes its layout checks", () => {
        assert.ok(pages.full!.includes(`${name} made 90% of 30 setup changes`));
        assert.ok(!pages.full!.includes("One person made 90% of 30 setup changes"));
        assert.deepEqual(made.last?.warnings, asRecorded.made.last?.warnings, "a name adds no layout problem");
      });
    } else {
      test("the run's data does not hold the name's number, so it is a figure the number check could not trace", () => {
        const report = buildReport(loadRun(join(deps.runsDir, RUN_ID)).input);
        assert.ok(!JSON.stringify(report.dataset).includes("9173"));
      });

      test("the issue about them prints by role in every checked document, another person's issue is still named, and the tickets name them (DECISIONS.md 834)", () => {
        for (const doc of ["executive", "full", "ceo"]) assert.ok(!pages[doc]!.includes(name) && !pages[doc]!.includes("9173"), doc);
        assert.ok(pages.full!.includes("One person made 90% of 30 setup changes"));
        assert.ok(!pages.full!.includes(`${name} made 90% of 30 setup changes`));
        assert.ok(OTHER.words.length > 0 && pages.full!.includes(OTHER.words), `another person's issue is named: ${OTHER.words}`);
        assert.ok(asRecorded.pages.full!.includes(OTHER.words), "and named as on the run with the admin's own name");
        assert.ok(made.last?.microsite?.ok, "the microsite was made");
        const site = JSON.stringify(made.last!.microsite);
        assert.ok(!site.includes(name) && site.includes("One person made 90% of 30 setup changes"));
        assert.ok(site.includes(OTHER.words), "the microsite names the other person");
        assert.ok(readFileSync(join(made.out!, OUTPUT_FILES.tickets), "utf8").includes(`${name} made 90% of 30 setup changes`), "tickets.csv names them");
        assert.deepEqual(made.last?.warnings, asRecorded.made.last?.warnings, "a name adds no layout problem");
      });
    }

    test("no prompt sent to Claude holds a name, the planted one or any of the org's people, nor a finding's words as stored where they name someone", () => {
      assert.ok(prompts.length > 0, "Claude was asked to draft");
      // Each place a stored finding's own words hold a person's token, with what follows it: the team-level words say "one person" there.
      const stored = store.runs.get(RUN_ID)!.output!.findings.flatMap((f) => [f.title, f.summary, f.recommendation]).flatMap((t) => [...t.matchAll(/\[\[user:[^\]]+\]\][^.[]{6,24}/g)].map((m) => m[0]));
      assert.ok(stored.length > 0, "the run's findings name someone as stored");
      for (const prompt of prompts) {
        for (const p of [name, ...others]) assert.ok(!prompt.includes(p), p);
        for (const words of stored) assert.ok(!prompt.includes(words), words);
      }
      // Byte for byte the prompts of the run with the admin's own name. Not for "Agent 47 Smith": the run's map takes the
      // first word of a name as an alias (src/privacy, before 830 and outside it), so the word "agent" in our own metric
      // texts becomes that person's token in every prompt. A token, never the name, as the test above holds.
      if (name === LONG) assert.deepEqual(prompts, asRecorded.prompts, "the prompts are the same whatever the person is called");
    });

    test("the store's plain columns, the digest among them, never hold the name, and the sealed PDFs don't hold it as plain bytes", () => {
      const plain = plainStore(store);
      assert.ok(store.getRunDigest(RUN_ID), "the digest was written");
      for (const p of [name, ...others]) assert.ok(!plain.includes(p), p);
      for (const output of PORTAL_OUTPUTS) {
        const sealed = Buffer.from(store.portalDocuments.get(`${RUN_ID}|${output}`)!.sealed);
        for (const p of [name, ...others]) assert.ok(!holdsPlain(sealed, p), `${output}: ${p}`);
      }
    });
  });
}

class MemoryDrive implements DocumentDrive {
  readonly rootFolderId = "root-folder-0001";
  readonly items = new Map<string, DriveItem & { parent: string; folder: boolean; body?: Buffer }>();
  #next = 1;
  #add(parent: string, name: string, folder: boolean): DriveItem {
    const id = `drive-item-${String(this.#next++).padStart(4, "0")}`;
    const item = { id, name, url: `https://drive.example.com/${id}`, parent, folder, createdAt: "2026-11-04T18:00:00.000Z" };
    this.items.set(id, item);
    return item;
  }
  async folder(id: string) {
    const f = this.items.get(id);
    return f?.folder ? f : null;
  }
  async folders(parentId: string) {
    return [...this.items.values()].filter((i) => i.parent === parentId && i.folder);
  }
  async files(parentId: string) {
    return [...this.items.values()].filter((i) => i.parent === parentId && !i.folder);
  }
  async createFolder(parentId: string, name: string) {
    return this.#add(parentId, name, true);
  }
  async putFile(parentId: string, name: string, _mime: string, body: Buffer, replaceId?: string) {
    const item = replaceId ? this.items.get(replaceId)! : (this.#add(parentId, name, false) as DriveItem & { body?: Buffer });
    Object.assign(item, { name, body });
    return item;
  }
  async moveFile(id: string, _from: string, to: string) {
    this.items.get(id)!.parent = to;
  }
}

/** Every section approved, as the console holds a consultant's release, from the run folder as it is. */
function approvals(dir: string, intake: DocumentsJobInput["intake"]): Pick<DocumentsJobInput, "sections" | "versions"> {
  const report = buildReport({ ...loadRun(dir).input, intake });
  const sections: ReportSection[] = [];
  const versions: SectionVersion[] = [];
  for (const built of Object.values(report.outputs)) {
    for (const s of built.sections) {
      sections.push({ ...s, status: "approved", approval: { approvedBy: "consultant@example.com", approvedAt: "2026-11-04T18:00:00.000Z" } });
      versions.push(built.versions.find((v) => v.id === s.currentVersionId)!);
    }
  }
  return { sections, versions };
}

describe("a consultant-led run, released before 830 and made again after it (DECISIONS.md 830)", async () => {
  const { dir: recorded } = await runFromRecording({ answers: loadAnswers() });
  const deps = baseDeps({ drive: new MemoryDrive() });
  const dir = join(deps.runsDir, RUN_ID);
  cpSync(recorded, dir, { recursive: true });
  // A person's token planted in the first sentence of the recommendation the executive summary and the one-pager print.
  const token = loadRun(dir).pseudonyms.entries().find((e) => e.name === ADMIN)!.token;
  const first = buildReport(loadRun(dir).input);
  const ids = new Set([buildPlan(first.teamFindings, first.added).phases.find((p) => p.findings.length)!.findings[0]!.id, topIssues(first.teamFindings, 1, first.added)[0]!.id]);
  const findings = JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Finding[];
  writeFileSync(join(dir, "findings.json"), JSON.stringify(findings.map((f) => (ids.has(f.id) ? { ...f, recommendation: `Ask ${token} to lead this. ${f.recommendation}` } : f))));
  // Approved on the run as it was made: the section text is the team-level prose 830 leaves alone.
  const intake: DocumentsJobInput["intake"] = { ...INTAKE, customerName: "Synthetic Co", industry: "technology", headcountBand: "51-200" };
  const approved = approvals(dir, intake);
  const input: DocumentsJobInput = { run: consoleRun({ status: "released", customerRef: "SYN-0001", benchmarkOptIn: true }), intake, ...approved, overrides: [], preparedBy: null, state: "queued", driveFolderId: null, files: [] };
  deps.store.addDocumentsJob(input);
  deps.micrositeKey = randomBytes(32);
  const pages: Record<string, string> = {};
  const made: { last?: ReleasedDocuments } = {};
  deps.renderReleased = async (d, a, out) => {
    // Watched only: a consultant-led make reads no more of `portal` than this (render-released.ts).
    const result = await renderReleased(d, { ...a, portal: { onPrinted: (doc, html) => void (pages[doc] = html) } }, out);
    if (!("refused" in result)) made.last = result;
    return result;
  };
  const outcome = await processDocumentsJob(RUN_ID, deps, { final: true });
  const files = join(dir, "documents");

  test("its approvals stand: every section prints as approved, none falls back, nothing is held", () => {
    assert.equal(outcome.outcome, "done", outcome.detail);
    assert.equal(made.last?.repairs, "none");
    assert.deepEqual(made.last?.held, []);
    assert.deepEqual(made.last?.warnings, []);
    const report = buildReport({ ...loadRun(dir).input, intake: input.intake });
    for (const built of Object.values(report.outputs)) {
      for (const s of built.sections) {
        const was = approved.versions.find((v) => v.id === approved.sections.find((x) => x.id === s.id)!.currentVersionId)!;
        assert.equal(built.versions.find((v) => v.id === s.currentVersionId)!.body, was.body, `${built.output}: ${s.key}`);
      }
    }
  });

  test("the three PDFs, the action lists and the tickets name the person in the finding's own words", () => {
    assert.ok(pages.full!.includes(`${ADMIN} made 90% of 30 setup changes`));
    for (const doc of ["executive", "full", "ceo"]) assert.ok(pages[doc]!.includes(`Ask ${ADMIN} to lead this.`), doc);
    const tickets = readFileSync(join(files, OUTPUT_FILES.tickets), "utf8");
    assert.ok(tickets.includes(`${ADMIN} made 90% of 30 setup changes`));
    const xml = Object.entries(unzipSync(readFileSync(join(files, OUTPUT_FILES.actionLists)))).filter(([k]) => k.startsWith("xl/worksheets/sheet")).map(([, v]) => strFromU8(v)).join("\n");
    assert.ok(xml.includes(`Ask ${ADMIN} to lead this.`));
  });

  test("the microsite's pages name the person in the finding's own words too (DECISIONS.md 832)", () => {
    assert.ok(made.last?.microsite?.ok, "the microsite was made");
    const site = JSON.stringify(made.last!.microsite);
    assert.ok(site.includes(`${ADMIN} made 90% of 30 setup changes`) && site.includes(`Ask ${ADMIN} to lead this.`));
    assert.ok(!site.includes("One person made 90% of 30 setup changes"));
  });

  test("the digest, the benchmark rows and everything else the store holds in the clear name nobody; the sealed microsite holds no name as plain bytes", () => {
    assert.ok(deps.store.digests.has(RUN_ID), "the digest was written");
    assert.ok(deps.store.benchmarkRows.length > 0, "the benchmark took the run's figures");
    assert.ok(deps.store.microsites.has(RUN_ID), "the microsite was sealed and saved");
    const plain = plainStore(deps.store);
    for (const p of PEOPLE) {
      assert.ok(!plain.includes(p), `store: ${p}`);
      assert.ok(!holdsPlain(Buffer.from(deps.store.microsites.get(RUN_ID)!.sealedPages), p), `sealed microsite: ${p}`);
    }
  });
});
