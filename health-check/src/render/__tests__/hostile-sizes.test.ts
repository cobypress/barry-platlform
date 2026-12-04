import { test } from "node:test";
import assert from "node:assert/strict";
import { unzipSync } from "fflate";
import { XMLValidator } from "fast-xml-parser";
import { buildReport } from "../../narrative/sections.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import { moneySaid } from "../../engine/said-forms.ts";
import { compactMoney, money, plainWords } from "../format.ts";
import { renderRawNotesDocx } from "../raw-notes-docx.ts";
import { renderReadoutKitDocx } from "../readout-kit.ts";
import { loadRun } from "../render-run.ts";
import { printed } from "../html.ts";

// DECISIONS.md 916: what an org admin typed can be long, and a pattern that
// tries every start against the rest of the text costs its square.

const timed = (fn: () => unknown): number => {
  const start = performance.now();
  fn();
  return performance.now() - start;
};

test("plainWords takes 400 KB of '0 0 0' in a line's time", () => {
  const text = "0 ".repeat(200_000);
  assert.ok(timed(() => plainWords(text)) < 200);
  // The sentence it is there for says the same as before.
  assert.equal(plainWords("0 won deals is below the calibrated minimum of 30."), "There are no won deals yet, and we need at least 30 for a reliable figure.");
});

test("printed takes 400 KB of unclosed tags in a line's time", () => {
  const html = "<a".repeat(200_000);
  assert.ok(timed(() => printed(html)) < 200);
  assert.equal(printed("<p class=\"x\">A &amp; B</p>"), " A & B ");
});

/** Characters XML 1.0 can't hold. One in a part makes Word call the file corrupt. */
const NOT_XML = /[\u0000-\u0008\u000B\u000C\u000E-\u001F\uFFFE\uFFFF]|[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;
const BAD = "A\u0001B\u000BC\u001FD\uFFFEE\uFFFFF\uD800G\uDC00H";

test("the raw notes and the readout kit open, whatever characters a label holds", async () => {
  const { input, pseudonyms } = loadRun((await runFromRecording({ answers: loadAnswers() })).dir);
  // In a title and a summary, and in a query, which the raw notes print as code, exactly as it ran.
  const hostile = {
    ...input,
    findings: input.findings.map((f) =>
      f.status === "issue" ? { ...f, title: `Title ${BAD}`, summary: `Summary ${BAD}.`, evidence: f.evidence.map((e) => (e.kind === "soql" ? { ...e, query: `${e.query} /*Q${BAD}*/` } : e)) } : f,
    ),
  };
  const report = buildReport(hostile);
  for (const [name, bytes] of [["raw notes", await renderRawNotesDocx(report, pseudonyms)], ["readout kit", await renderReadoutKitDocx(report, pseudonyms)]] as const) {
    let seen = false;
    let code = false;
    for (const [part, data] of Object.entries(unzipSync(new Uint8Array(bytes)))) {
      if (!part.endsWith(".xml") && !part.endsWith(".rels")) continue;
      // Strict: bytes that aren't UTF-8 throw, and so does a character XML can't hold.
      const xml = new TextDecoder("utf-8", { fatal: true }).decode(data);
      assert.doesNotMatch(xml, NOT_XML, `${name} ${part}`);
      assert.equal(XMLValidator.validate(xml), true, `${name} ${part}`);
      seen ||= xml.includes("A\uFFFDB\uFFFDC\uFFFDD\uFFFDE\uFFFDF\uFFFDG\uFFFDH");
      code ||= xml.includes("/*QA\uFFFDB\uFFFDC\uFFFDD\uFFFDE\uFFFDF\uFFFDG\uFFFDH*/");
    }
    assert.ok(seen, `${name}: each bad character shows as a replacement, none dropped`);
    if (name === "raw notes") assert.ok(code, "the raw notes' query, printed as code, shows each bad character as a replacement");
  }
});

test("an amount past 1e15, or no number at all, is never printed as a figure", () => {
  for (const amount of [1e300, -1e300, 1.000001e15, -2e15, Infinity, Number.NaN]) {
    for (const c of ["GBP", "USD", "AUD", "XXX"]) {
      assert.equal(money(amount, c), "not measured");
      assert.equal(compactMoney(amount, c), "not measured");
      assert.equal(String(moneySaid(amount, c)), "not measured");
    }
  }
  // Up to the limit, every whole unit is a figure as before.
  assert.equal(money(1e15, "GBP"), "£1,000,000,000,000,000");
  assert.equal(money(-1e15, "GBP"), "£-1,000,000,000,000,000");
  assert.equal(compactMoney(1e15, "GBP"), "£1000000000m");
  assert.equal(String(moneySaid(999_999_999_999_999, "GBP")), "£999,999,999,999,999");
});
