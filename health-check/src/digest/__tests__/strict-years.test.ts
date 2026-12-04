import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { RUN_DATES, strictDataset, strictUntraced } from "../strict.ts";
import { scopeDataset } from "../../numbercheck/index.ts";
import { extractFigures } from "../../numbercheck/extract.ts";
import type { BuiltReport } from "../../narrative/sections.ts";
import type { NamedValues } from "../../engine/named.ts";
import type { Finding } from "../../schemas/index.ts";

// A count from 1900 to 2099 written bare after "of" is read as a year ("793 of
// 1961" gives the date 1961), so the strict trace holds the number a second way:
// as a year of the same owner's, and nowhere else (DECISIONS.md 909).

const EMPTY = { figures: [], dates: [], identifiers: [], tokens: [], labels: [] };
const finding = (id: string, facts: Record<string, number> = {}): Finding =>
  ({ id, ruleId: `dq.${id}`, ruleVersion: 1, domain: "data_quality", status: "issue", severity: "low", title: "", summary: "", recommendation: "", notMeasurableReason: null, effort: { size: "S" }, dependencies: [], guards: [], value: { kind: "not_sized", reason: "" }, evidence: [], facts, subjects: [], segmentsChecked: [] }) as unknown as Finding;
const reportOf = (findings: Finding[]): BuiltReport => ({ teamFindings: findings, metrics: [], input: { findings, metrics: [], manualSteps: [], calibration: { currency: "GBP" } } }) as unknown as BuiltReport;
const untraced = (text: string, findings: Finding[], named: NamedValues, owner: string): string[] =>
  strictUntraced(text, [], scopeDataset(strictDataset(reportOf(findings), EMPTY, named), [owner, RUN_DATES])).unmatched;
const sentence = (n: number) => `Open deals with an empty next step: 793 of ${n} (40.4%).`;

describe("a count the reader takes for a year traces as its owner's own (DECISIONS.md 909)", () => {
  test("the reader does read it as a year: the shape the fix is for", () => {
    const year = extractFigures(sentence(1961)).figures.find((f) => f.raw === "1961");
    assert.equal(year?.kind, "date");
  });

  for (const n of [1899, 1900, 1961, 2099, 2100]) {
    test(`793 of ${n}, named: traces`, () => {
      assert.deepEqual(untraced(sentence(n), [finding("f1")], { f1: { hits: 793, n, "rate@percent": 40.4 } }, "f1"), []);
    });
    test(`793 of ${n}, in the finding's facts: traces`, () => {
      assert.deepEqual(untraced(sentence(n), [finding("f1", { hits: 793, n, sharePct: 40.4 })], {}, "f1"), []);
    });
  }

  test("a year no value of the owner's equals still doesn't trace", () => {
    assert.deepEqual(untraced(sentence(1962), [finding("f1")], { f1: { hits: 793, n: 1961, "rate@percent": 40.4 } }, "f1"), ["1962"]);
  });

  test("another finding's count doesn't trace as this one's year", () => {
    const named = { f1: { hits: 793, "rate@percent": 40.4 }, f2: { n: 1961 } };
    assert.deepEqual(untraced(sentence(1961), [finding("f1"), finding("f2")], named, "f1"), ["1961"]);
  });
});
