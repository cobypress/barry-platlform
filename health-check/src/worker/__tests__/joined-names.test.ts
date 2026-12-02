import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { strFromU8, strToU8, unzipSync, zipSync } from "fflate";
import { renderReleased, type ApprovedRun, type ReleasedDocuments } from "../../render/render-released.ts";
import { automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { docxText } from "../../testing/docx-text.ts";
import { Simulator, SYNTHETIC_RECORDS } from "../../testing/simulator.ts";
import { usersTable, userId } from "../../testing/synthetic-org.ts";
import type { Transport, TransportRequest, TransportResponse } from "../../salesforce/transport.ts";
import type { Finding } from "../../schemas/index.ts";
import { processDocumentsJob } from "../documents-job.ts";
import { createJobHandler } from "../worker.ts";
import { textSha256 } from "../../engine/org-words.ts";
import type { DocumentsJobInput } from "../types.ts";
import { baseDeps, consoleRun, RUN_ID, runInput, syntheticConnection } from "./helpers.ts";

// Decision 824, end to end, the way a run does it: an org with a user called
// Jane Doe and an Apex class, a flow and a report named after her, through the
// real job handler, then the portal's documents job with the real renderer. Her
// name, in any form, must reach no stored finding, no digest, no fix prompt and
// no customer document but the raw notes and the readout kit, which name people
// by design and are held only to printing no raw token (DECISIONS.md 825).
//
// The org is the synthetic org with three of its names changed on the wire, so
// nothing shared with other tests moves: what the engine asks for by the new
// name is asked of the simulator by the old, and every answer, zipped metadata
// included, comes back with the new.

const RENAMED: ReadonlyArray<readonly [RegExp, string, RegExp, string]> = [
  [/LegacySync/g, "Jane_Doe_Sync", /Jane_Doe_Sync/g, "LegacySync"],
  [/Opportunity_Old_Process/g, "Jane_Doe_Old_Process", /Jane_Doe_Old_Process/g, "Opportunity_Old_Process"],
  [/\bReport_8\b/g, "Jane_Doe_Report", /Jane_Doe_Report/g, "Report_8"],
];
const toNew = (text: string): string => RENAMED.reduce((t, [from, to]) => t.replace(from, to), text);
const toOld = (text: string): string => RENAMED.reduce((t, [, , from, to]) => t.replace(from, to), text);

/** A retrieve's zip, its files renamed and rewritten. */
function renamedZip(base64: string): string {
  const files = unzipSync(new Uint8Array(Buffer.from(base64, "base64")));
  const out: Record<string, Uint8Array> = {};
  for (const [name, bytes] of Object.entries(files)) out[toNew(name)] = strToU8(toNew(strFromU8(bytes)));
  return Buffer.from(zipSync(out)).toString("base64");
}

class RenamingOrg implements Transport {
  readonly #inner: Transport;
  constructor(inner: Transport) {
    this.#inner = inner;
  }
  async send(request: TransportRequest): Promise<TransportResponse> {
    const response = await this.#inner.send({ ...request, url: toOld(request.url), ...(request.body === undefined ? {} : { body: toOld(request.body) }) });
    const text = toNew(response.text.replace(/<zipFile>([^<]+)<\/zipFile>/, (_m, zip: string) => `<zipFile>${renamedZip(zip)}</zipFile>`));
    return { status: response.status, header: response.header, text };
  }
}

const JANE = { ...usersTable[0]!, Id: userId(16), Name: "Jane Doe", Username: "jane.doe@example.com", Email: "jane.doe@example.com" };
// Either word in any case, but not "does" or "doer".
const NAMED = /jane|doe(?![sr])/i;

/** Every string in a value, with where it sits. */
function strings(value: unknown, at = "$", out: Array<[string, string]> = []): Array<[string, string]> {
  if (typeof value === "string") out.push([at, value]);
  else if (Array.isArray(value)) value.forEach((v, i) => strings(v, `${at}[${i}]`, out));
  else if (value && typeof value === "object") for (const [k, v] of Object.entries(value)) strings(v, `${at}.${k}`, out);
  return out;
}

const xlsxText = (bytes: Buffer): string =>
  Object.entries(unzipSync(new Uint8Array(bytes)))
    .filter(([n]) => n.endsWith(".xml"))
    .map(([, d]) => strFromU8(d))
    .join("\n");

/** A printed page's words: no styles, scripts, tags or embedded fonts and images. */
const pageText = (html: string): string =>
  html
    .replace(/<(style|script)[\s\S]*?<\/\1>/gi, " ")
    .replace(/data:[^"')\s]+/g, " ")
    .replace(/<[^>]+>/g, " ")
    .replace(/&[a-z#0-9]+;/gi, " ");

/** Where the name is in a text, with a little either side. */
const hits = (text: string): string[] => [...text.matchAll(new RegExp(NAMED.source, "gi"))].map((m) => text.slice(Math.max(0, m.index - 60), m.index + 40).replace(/\s+/g, " "));

describe("a user's name joined in API names reaches no customer document (DECISIONS.md 824)", async () => {
  const deps = baseDeps({ dataTransport: new RenamingOrg(new Simulator({ records: { ...SYNTHETIC_RECORDS, users: [...usersTable, JANE] } })), automatic: { on: true } });
  deps.store.addRun(runInput({ run: consoleRun({ reviewMode: "automatic" }), calibration: await automaticSyntheticCalibration(), intake: null, answers: [] }));
  await deps.tokens.save(syntheticConnection());
  const outcome = await createJobHandler(deps)({ kind: "run", runId: RUN_ID }, { final: false });
  const store = deps.store;
  const stored = store.runs.get(RUN_ID)!;
  const dir = stored.runDir!;
  const findings = JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Finding[];
  const map = JSON.parse(readFileSync(join(dir, "pseudonym-map.json"), "utf8")) as Array<{ token: string; name: string }>;
  const jane = map.find((e) => e.name === "Jane Doe")?.token;

  // The portal's documents, as the console asks for them.
  const pages: Record<string, string> = {};
  let made: ReleasedDocuments | undefined;
  const out = stored.output!;
  const current = new Set(out.sections.map((s) => s.currentVersionId));
  const input: DocumentsJobInput = { run: structuredClone(stored.run), intake: null, sections: structuredClone(out.sections), versions: structuredClone(out.versions.filter((v) => current.has(v.id))), overrides: [], preparedBy: null, state: null, driveFolderId: null, files: [] };
  store.addDocumentsJob(input);
  Object.assign(deps, {
    portalDocuments: { on: true, key: randomBytes(32), keyProblem: null },
    micrositeKey: randomBytes(32),
    alert: async () => {},
    renderReleased: async (d: string, approved: ApprovedRun, o: string) => {
      const result = await renderReleased(d, { ...approved, portal: { onPrinted: (doc, html) => ((pages[doc] = html), approved.portal?.onPrinted(doc, html)) } }, o);
      if (!("refused" in result)) made = result;
      return result;
    },
  });
  const documents = await processDocumentsJob(RUN_ID, deps, { final: true }, "portal");
  const files = (made?.files ?? {}) as Record<string, string>;

  test("the planted names were read: the class, the flow and the report are each in a finding", () => {
    assert.ok(jane, "Jane Doe is in the run's pseudonym map");
    const all = JSON.stringify(findings);
    for (const rest of ["_Sync", "_Old_Process", "_Report"]) assert.ok(all.includes(`${jane}${rest}`), `${jane}${rest} in a finding`);
  });

  test("the run was released by code, not held, and its documents were made", () => {
    assert.deepEqual(outcome, { outcome: "done", detail: `Run ${RUN_ID} is released` });
    assert.equal(stored.run.status, "released");
    assert.ok(made, JSON.stringify(documents));
    for (const key of ["executive_summary", "full_health_check", "ceo_one_pager", "raw_notes", "tickets"]) assert.ok(files[key], `${key} made`);
  });

  test("done when 5: the summary that held Jane_Doe_Sync keeps its marks, the token's span inside the class's own", () => {
    const failed = findings.find((f) => f.ruleId === "int.failed-async-jobs")!;
    const name = `${jane}_Sync`;
    const at = failed.summary.indexOf(name);
    assert.ok(at >= 0, failed.summary);
    const marked = failed.orgWords?.summary;
    assert.ok(marked, "the summary is marked");
    assert.equal(marked.textSha256, textSha256(failed.summary));
    assert.ok(marked.spans.some((sp) => sp.start === at && sp.end === at + name.length), JSON.stringify(marked.spans));
    // And in the digest, said at team level, the span moves with "one person".
    const served = (store.digests.get(RUN_ID)!.digest as unknown as { findings: Array<{ ruleId: string; summary: string; orgWords?: { summary?: { orgWords: Array<{ start: number; end: number }> } } }> }).findings.find((f) => f.ruleId === "int.failed-async-jobs")!;
    const said = served.summary.indexOf("one person_Sync");
    assert.ok(said >= 0, served.summary);
    assert.ok(served.orgWords?.summary?.orgWords.some((sp) => sp.start === said && sp.end === said + "one person_Sync".length), JSON.stringify(served.orgWords));
  });

  test("no stored finding holds the name: summary, subjects, guards and evidence, and the fix prompts", () => {
    const named = findings.flatMap((f) => strings(f, f.ruleId).filter(([, s]) => NAMED.test(s)));
    assert.deepEqual(named, []);
  });

  test("the digest holds none of it", () => {
    const named = strings(store.digests.get(RUN_ID)).filter(([, s]) => NAMED.test(s));
    assert.deepEqual(named, []);
  });

  test("no PDF, microsite page, ticket or action list prints the name but as a finding's own words name the component; none of them, the raw notes or the readout kit prints a raw token", () => {
    const texts: Record<string, string> = Object.fromEntries(Object.entries(pages).map(([k, v]) => [k, pageText(v)]));
    for (const page of made?.microsite && "pages" in made.microsite ? (made.microsite.pages as { pages: Array<{ slug: string; html: string }> }).pages : []) texts[`microsite:${page.slug}`] = pageText(page.html);
    // Named by design (DECISIONS.md 825): held to no raw token only.
    const naming: Record<string, string> = { raw_notes: docxText(readFileSync(files.raw_notes!)), ...(files.readout_kit ? { readout_kit: docxText(readFileSync(files.readout_kit)) } : {}) };
    texts.tickets = readFileSync(files.tickets!, "utf8");
    if (files.action_lists) texts.action_lists = xlsxText(readFileSync(files.action_lists));
    assert.ok(Object.keys(texts).some((k) => k.startsWith("microsite:")), "microsite pages made");
    // Decision 830: a customer's document prints a finding's own words as stored, named at render, so a component named
    // after her prints as her user record writes the name ("Jane Doe_Sync", admitted in 830). Every other form is still held.
    const named = Object.entries(texts).flatMap(([name, text]) => [...new Set(hits(text.replace(/Jane Doe_(?:Sync|Old_Process|Report)\b/g, "")))].map((h) => `${name}: ${h}`));
    const tokens = Object.entries({ ...texts, ...naming }).filter(([, text]) => /\[\[/.test(text)).map(([name]) => name);
    assert.deepEqual({ named, tokens }, { named: [], tokens: [] });
    assert.ok(/Jane Doe_Sync/.test(texts.tickets!), "the tickets name the component as the user's record writes the name");
  });
});
