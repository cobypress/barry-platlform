import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { webcrypto } from "node:crypto";
import { ALL_MODULES } from "../../domains/index.ts";
import { textSha256, type OrgSpan } from "../../engine/org-words.ts";
import { sealPages } from "../../microsite/seal.ts";
import { buildReport, type BuiltReport } from "../../narrative/sections.ts";
import { orgFree } from "../../numbercheck/dataset.ts";
import { checkNumbers } from "../../numbercheck/index.ts";
import { isIdLabelled, Pseudonymiser, tokenSource } from "../../privacy/pseudonymiser.ts";
import { loadRun } from "../../render/render-run.ts";
import type { RunDigest } from "../../schemas/digest.ts";
import type { Finding } from "../../schemas/index.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import { checkSections, decideRelease } from "../../worker/release.ts";
import { buildDigest } from "../build.ts";
import { checkedDigest, digestDataset } from "../checked.ts";
import { buildNamedWording, namedAad, namedKey, NAMED_KEY_INFO, NamedWording, openNamedForTests, sealNamed, type NamedFor } from "../named.ts";

// The portal's named wording (DECISIONS.md 840), as the engine makes it: the
// fixed vector the console opens, each reason a field is left out, and the
// digest and the release decision the same with it as without it.

const VECTOR = JSON.parse(readFileSync(join(import.meta.dirname, "../../../docs/portal-named-wording-vector.json"), "utf8")) as Record<string, string>;
const vectorKey = Buffer.from(VECTOR.key!, "base64");

describe("the fixed vector (contract item 8)", () => {
  test("holds exactly the contract's fields, and is what the real seal makes from its plaintext with its IV", () => {
    assert.deepEqual(Object.keys(VECTOR).sort(), ["digestMadeAt", "iv", "key", "plaintext", "runId", "sealed"]);
    const wording = NamedWording.parse(JSON.parse(VECTOR.plaintext!));
    assert.equal(JSON.stringify(wording), VECTOR.plaintext, "the plaintext is the wording's own JSON, byte for byte");
    assert.equal(sealNamed(wording, vectorKey, Buffer.from(VECTOR.iv!, "base64url")), VECTOR.sealed);
    assert.ok(VECTOR.sealed!.startsWith(`v1.${VECTOR.iv}.`));
  });

  test("the subkey is HKDF-SHA256 with an empty salt and the wording's own info, as WebCrypto derives it", async () => {
    const base = await webcrypto.subtle.importKey("raw", vectorKey, "HKDF", false, ["deriveBits"]);
    const bits = await webcrypto.subtle.deriveBits({ name: "HKDF", hash: "SHA-256", salt: new Uint8Array(0), info: new TextEncoder().encode(NAMED_KEY_INFO) }, base, 256);
    assert.deepEqual(namedKey(vectorKey), Buffer.from(bits));
    assert.equal(NAMED_KEY_INFO, "hc-portal-named-wording-v1");
    assert.equal(namedAad("r", "m"), "hc-portal-named\u0000r\u0000m");
  });

  test("opens under its run, its digest's madeAt and the subkey, and under nothing else", () => {
    const { runId, digestMadeAt, sealed, plaintext } = VECTOR as Record<string, string>;
    assert.equal(JSON.stringify(openNamedForTests(sealed!, runId!, digestMadeAt!, vectorKey)), plaintext);
    const [v, iv, tag, body] = sealed!.split(".");
    const flip = (s: string) => `${s.slice(0, -2)}${s.at(-2) === "A" ? "B" : "A"}${s.at(-1)}`;
    assert.equal(openNamedForTests([v, iv, tag, flip(body!)].join("."), runId!, digestMadeAt!, vectorKey), null, "tampered ciphertext");
    assert.equal(openNamedForTests([v, iv, flip(tag!), body].join("."), runId!, digestMadeAt!, vectorKey), null, "tampered tag");
    assert.equal(openNamedForTests(sealed!, "hc-2026-10-31-00000002", digestMadeAt!, vectorKey), null, "another run");
    assert.equal(openNamedForTests(sealed!, runId!, "2026-10-31T12:00:00.001Z", vectorKey), null, "an older or newer digest");
    // The same plaintext sealed under the master key itself, with the wording's own associated data: not the vector, and it doesn't open.
    const underMaster = sealPages(plaintext!, namedAad(runId!, digestMadeAt!), vectorKey, Buffer.from(VECTOR.iv!, "base64url"));
    assert.notEqual(underMaster, sealed);
    assert.equal(openNamedForTests(underMaster, runId!, digestMadeAt!, vectorKey), null, "the master key instead of the subkey");
    // Sealed as the microsite's pages are: the master key, the run id as associated data.
    assert.equal(openNamedForTests(sealPages(plaintext!, runId!, vectorKey), runId!, digestMadeAt!, vectorKey), null, "the same text sealed as microsite pages");
  });
});

const calibration = await automaticSyntheticCalibration();
const made = await runFromRecording({ calibration, reviewMode: "automatic", transport: new AutomaticReplay() });
const loaded = loadRun(made.dir);
const MADE_AT = "2026-11-24T09:00:00.000Z";
const report = buildReport(loaded.input);
const digest = buildDigest({ report, pseudonyms: loaded.pseudonyms, inventory: null, madeAt: MADE_AT });
const set = digestDataset(report, loaded.pseudonyms);
const base: NamedFor = { report, digest, pseudonyms: loaded.pseudonyms, set, marksRequired: true };
const asMade = buildNamedWording(base);
const USER = new RegExp(tokenSource("user"));
/** The admin's issue: its summary names them by a token at its start, marked as the org's. */
const admin = report.namedFindings.find((f) => USER.test(f.summary) && f.summary.indexOf("[[user:") === 0 && asMade.wording?.findings[f.id]?.summary)!;
const adminToken = admin.summary.match(USER)![0];
const adminName = loaded.pseudonyms.entries().find((e) => e.token === adminToken)!.name;

/** The report with one named finding's field as given, its marks recomputed for it (or none). */
function planted(key: "title" | "summary" | "recommendation", text: string, spans: OrgSpan[] | null): Pick<BuiltReport, "namedFindings" | "teamFindings"> {
  const named = report.namedFindings.map((f): Finding => {
    if (f.id !== admin.id) return f;
    const orgWords = { ...f.orgWords };
    if (spans) orgWords[key] = { spans, textSha256: textSha256(text) };
    else delete orgWords[key];
    return { ...f, [key]: text, orgWords };
  });
  return { namedFindings: named, teamFindings: report.teamFindings };
}
const adminSpans = admin.orgWords!.summary!.spans;
/** The admin's summary with words added after it, its marks as they were. */
const withTail = (tail: string) => planted("summary", `${admin.summary}${tail}`, adminSpans);
const summaryOf = (outcome: ReturnType<typeof buildNamedWording>) => outcome.wording?.findings[admin.id]?.summary;

describe("what the wording keeps (DECISIONS.md 840)", () => {
  test("the synthetic run's issues about people are named, each field differing from the digest's and left out nowhere", () => {
    assert.ok(asMade.wording, "a wording was made");
    assert.ok(asMade.kept > 0);
    assert.deepEqual(asMade.leftOut, { same: 0, restore: 0, name: 0, figures: 0, marks: 0, long: 0 });
    assert.equal(summaryOf(asMade)!.text, `${adminName}${admin.summary.slice(adminToken.length)}`);
    for (const [id, fields] of Object.entries(asMade.wording!.findings)) {
      const shown = digest.findings.find((f) => f.id === id)!;
      for (const [key, field] of Object.entries(fields)) assert.notEqual(field.text, shown[key as "title"], `${id}.${key}`);
    }
  });

  test("every span fits its text and covers each name put back, and every figure traces against the digest's own set", () => {
    const people = loaded.pseudonyms.entries().filter((e) => !isIdLabelled(e));
    const free = orgFree(set);
    let names = 0;
    for (const fields of Object.values(asMade.wording!.findings)) {
      for (const field of Object.values(fields)) {
        assert.ok(field.orgWords, "an automatic run's fields all carry their marks");
        assert.equal(NamedWording.safeParse({ ...asMade.wording, findings: { x: { title: field } } }).success, true);
        for (const p of people) {
          for (let at = field.text.indexOf(p.name); at >= 0; at = field.text.indexOf(p.name, at + 1)) {
            names++;
            assert.ok(field.orgWords!.some((s) => s.start <= at && at + p.name.length <= s.end), `${p.name} at ${at} is inside an org span`);
          }
        }
        assert.deepEqual(checkNumbers(field.text, free, { orgWords: field.orgWords! }).unmatched, [], field.text);
      }
    }
    assert.ok(names > 0, "names were put back");
  });

  test("a consultant-led run's field keeps its text with its marks unknown, as its digest does; an automatic run's is left out", () => {
    const unmarked = planted("summary", admin.summary, null);
    const automatic = buildNamedWording({ ...base, report: unmarked });
    assert.equal(summaryOf(automatic), undefined);
    assert.equal(automatic.leftOut.marks, 1);
    const consultant = buildNamedWording({ ...base, report: unmarked, marksRequired: false });
    assert.equal(summaryOf(consultant)!.text, summaryOf(asMade)!.text);
    assert.equal(summaryOf(consultant)!.orgWords, undefined, "orgWords absent means unknown");
  });
});

describe("each reason a field is left out, never masked and never a hold (DECISIONS.md 840)", () => {
  test("the same as the digest's", () => {
    const same: RunDigest = { ...digest, findings: digest.findings.map((f) => (f.id === admin.id ? { ...f, summary: summaryOf(asMade)!.text } : f)) };
    const out = buildNamedWording({ ...base, digest: same });
    assert.equal(summaryOf(out), undefined);
    assert.equal(out.leftOut.same, 1);
  });

  test("a person whose name the number check would read as a figure is not named (834): by namedOf, and by the wording's own check for any record", () => {
    const entries = loaded.pseudonyms.entries().map((e) => (e.token === adminToken ? { ...e, name: "Agent 9173 Smith", aliases: ["Agent 9173 Smith"] } : e));
    const renamed = new Pseudonymiser(entries);
    const byRole = buildNamedWording({ ...base, pseudonyms: renamed });
    assert.equal(summaryOf(byRole), undefined);
    assert.ok(!JSON.stringify(byRole.wording).includes("9173"));
    // A contact is a person namedOf doesn't read by role: the wording's own printable-name check leaves it out.
    const withContact = new Pseudonymiser(loaded.pseudonyms.entries());
    const contact = withContact.label("contact", "003000000000001AAA", "Agent 9173 Smith");
    const text = `${contact}${admin.summary.slice(adminToken.length)}`;
    const out = buildNamedWording({ ...base, pseudonyms: withContact, report: planted("summary", text, [{ start: 0, end: contact.length }]) });
    assert.equal(summaryOf(out), undefined);
    assert.equal(out.leftOut.name, 1);
  });

  for (const [what, tail] of [
    ["an email", " Write to them at jo@example.com."],
    ["an id's shape", " Their user is 005000000000001AAA."],
    ["a leftover token", " Write to [[email]]."],
  ] as const) {
    test(`${what}`, () => {
      const out = buildNamedWording({ ...base, report: withTail(tail) });
      assert.equal(summaryOf(out), undefined);
      assert.equal(out.leftOut.name, 1);
    });
  }

  test("a token the run's map doesn't have", () => {
    const out = buildNamedWording({ ...base, report: withTail(` So did ${adminToken.replace("]]", "9]]")}.`) });
    assert.equal(summaryOf(out), undefined);
    assert.equal(out.leftOut.name, 1);
  });

  test("a figure that doesn't trace", () => {
    assert.ok(!JSON.stringify(report.dataset).includes("98765"));
    const out = buildNamedWording({ ...base, report: withTail(" That is 98765 changes.") });
    assert.equal(summaryOf(out), undefined);
    assert.equal(out.leftOut.figures, 1);
  });

  test("every other finding keeps its fields when one is left out", () => {
    const out = buildNamedWording({ ...base, report: withTail(" That is 98765 changes.") });
    const others = (w: NamedWording | null) => Object.entries(w!.findings).filter(([id]) => id !== admin.id);
    assert.deepEqual(others(out.wording), others(asMade.wording));
  });
});

describe("one lettering per finding, as a document's (DECISIONS.md 842)", () => {
  // Two accounts the run labels by their own ids, so the wording says them as our nouns, never their ids.
  const withAccounts = new Pseudonymiser(loaded.pseudonyms.entries());
  const a = withAccounts.label("account", "001000000000001AAA", "001000000000001AAA");
  const b = withAccounts.label("account", "001000000000002AAA", "001000000000002AAA");
  const other = report.namedFindings.find((f) => f.id !== admin.id && digest.findings.some((d) => d.id === f.id && d.title && d.summary))!;
  /** The report with each finding's fields as given; marks unknown, as on a consultant-led run. */
  const plant = (by: Record<string, Partial<Record<"title" | "summary" | "recommendation", string>>>) => ({
    namedFindings: report.namedFindings.map((f): Finding => (by[f.id] ? { ...f, ...by[f.id], orgWords: {} } : f)),
    teamFindings: report.teamFindings,
  });
  const make = (by: Parameters<typeof plant>[0]) => buildNamedWording({ ...base, pseudonyms: withAccounts, report: plant(by), marksRequired: false }).wording!;
  // The reviewer's two sentences (adv840e/p1.ts): alone, the second account read "One account" in one field and "account B" in the other.
  const both = `The account ${a} and ${b} by ${adminToken}.`;
  const alone = `The account ${b} alone, said by ${adminToken}.`;

  test("the reviewer's sentences as one finding's title and summary give the same account the same letter in both", () => {
    const w = make({ [admin.id]: { title: both, summary: alone } }).findings[admin.id]!;
    assert.equal(w.title!.text, `Account A and account B by ${adminName}.`);
    assert.equal(w.summary!.text, `Account B alone, said by ${adminName}.`);
  });

  test("a finding naming one account in one field and two in another letters both, whichever field comes first", () => {
    const w = make({ [admin.id]: { title: alone, summary: both } }).findings[admin.id]!;
    // The title meets the second account first, so it is account A throughout the finding.
    assert.equal(w.title!.text, `Account A alone, said by ${adminName}.`);
    assert.equal(w.summary!.text, `Account B and account A by ${adminName}.`);
    assert.ok(!JSON.stringify(w).includes("One account") && !JSON.stringify(w).includes("one account"));
  });

  test("with marks known, restoreMarked takes the same order: the name is the org's span and the nouns are ours", () => {
    const span = (text: string): OrgSpan[] => [{ start: text.indexOf(adminToken), end: text.indexOf(adminToken) + adminToken.length }];
    const namedFindings = report.namedFindings.map((f): Finding =>
      f.id === admin.id ? { ...f, title: both, summary: alone, orgWords: { title: { spans: span(both), textSha256: textSha256(both) }, summary: { spans: span(alone), textSha256: textSha256(alone) } } } : f,
    );
    const out = buildNamedWording({ ...base, pseudonyms: withAccounts, report: { namedFindings, teamFindings: report.teamFindings } });
    const w = out.wording!.findings[admin.id]!;
    assert.equal(out.leftOut.restore, 0);
    assert.equal(w.title!.text, `Account A and account B by ${adminName}.`);
    assert.equal(w.summary!.text, `Account B alone, said by ${adminName}.`);
    for (const field of [w.title!, w.summary!]) assert.deepEqual(field.orgWords!.map((x) => field.text.slice(x.start, x.end)), [adminName]);
  });

  test("a finding naming one account alone says one account; another finding's order is its own", () => {
    const w = make({ [admin.id]: { title: both, summary: alone }, [other.id]: { summary: alone } });
    assert.equal(w.findings[admin.id]!.summary!.text, `Account B alone, said by ${adminName}.`);
    assert.equal(w.findings[other.id]!.summary!.text, `One account alone, said by ${adminName}.`);
  });
});

describe("the digest and the release decision, with and without the wording (DECISIONS.md 840)", async () => {
  const recorded = await runFromRecording({ answers: loadAnswers(), modules: ALL_MODULES });
  for (const [label, run] of [["the automatic run", loaded], ["the recorded run", loadRun(recorded.dir)]] as const) {
    test(`${label}: byte for byte the same digest and decision`, () => {
      const one = checkedDigest({ input: run.input, pseudonyms: run.pseudonyms, inventory: null, madeAt: MADE_AT });
      const two = checkedDigest({ input: run.input, pseudonyms: run.pseudonyms, inventory: null, madeAt: MADE_AT, wording: true });
      assert.equal(one.named, undefined);
      assert.ok(two.named?.wording, "a wording was made");
      assert.equal(JSON.stringify(two.digest), JSON.stringify(one.digest));
      const { named: _named, ...rest } = two;
      assert.deepEqual(rest, one);
      const r = buildReport(run.input);
      checkSections(r, run.pseudonyms);
      const sections = Object.values(r.outputs).flatMap((o) => o.sections);
      const decide = (checked: typeof one) => decideRelease({ runId: "hc-2026-10-31-00000001", sections, checked, findings: run.input.findings, overall: { score: 60, grade: "C" }, previousScore: null, readsLost: null, now: MADE_AT });
      // Each release row's id is a fresh random one, the one thing apart.
      const bytes = (checked: typeof one) => JSON.stringify(decide(checked), (k, v) => (k === "id" && typeof v === "string" && /^[0-9a-f-]{36}$/.test(v) ? "(random)" : v));
      assert.equal(bytes(two), bytes(one));
      assert.ok(bytes(one).includes("(random)") || decide(one).kind === "hold");
    });
  }
});
