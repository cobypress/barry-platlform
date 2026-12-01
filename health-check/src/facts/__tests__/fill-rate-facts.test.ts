import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { FACTS_FILE, type Fact } from "../../extract/facts.ts";
import type { Transport, TransportRequest, TransportResponse } from "../../salesforce/transport.ts";
import { tempDir } from "../../testing/harness.ts";
import { syntheticProvider } from "../../testing/replay.ts";
import { Simulator, type SimulatorOptions } from "../../testing/simulator.ts";
import { AS_OF } from "../../testing/synthetic-org.ts";
import { ASSUMPTIONS } from "../assumptions.ts";
import { FIELD_LIST_MAX_CALLS, FILL_RATE_FACTS_MAX_CALLS, isStandardName } from "../fill-rate-facts.ts";
import { factsLines, runFacts } from "../run-facts.ts";
import { FactsFile } from "../summary.ts";

// `hc facts`' four fill-rate readings (DECISIONS.md 802, QUESTIONS.md "Cheaper fill rates").

type Json = Record<string, unknown>;

async function facts(options: SimulatorOptions = {}, wrap?: (sim: Simulator) => Transport) {
  const sim = new Simulator(options);
  const { dir, facts } = await runFacts({ provider: syntheticProvider, outDir: tempDir(), transport: wrap ? wrap(sim) : sim, now: new Date(AS_OF) });
  const text = readFileSync(join(dir, FACTS_FILE), "utf8");
  FactsFile.parse(JSON.parse(text));
  const reading = (q: string): Fact => facts.facts.find((f) => f.question === `fill-cost.${q}`)!;
  return { sim, facts, text, lines: factsLines(facts, dir), reading };
}

/** A request as the test holds it: method, path and the decoded query or each subrequest's query. */
function shown(r: TransportRequest): string {
  const url = new URL(r.url);
  const q = url.searchParams.get("q");
  if (r.body) return `${r.method} ${url.pathname} [${(JSON.parse(r.body) as { batchRequests: Array<{ url: string }> }).batchRequests.map((s) => new URLSearchParams(s.url.split("?")[1]).get("q")!.replace(/COUNT\(([A-Za-z0-9_]+)\) f(\d+)/g, "C").replace(/(, C)+/, (m) => `, ${m.split("C").length - 1} counts`)).join(" | ")}]`;
  return `${r.method} ${url.pathname}${q ? ` ${q}` : ""}`;
}

const clean = await facts();
/** The requests `hc facts` sends after the facts step's own: the four core describes on are the readings'. */
const added = (sim: Simulator): string[] => {
  const all = sim.requests.map(shown);
  const from = all.findIndex((r, i) => r.endsWith("/sobjects/Account/describe") && i > all.findIndex((x) => x.includes("PackageLicense")));
  return all.slice(from);
};

describe("hc facts on the synthetic org", () => {
  test("reports the four readings, each with an outcome and a detail, after every existing fact", () => {
    assert.equal(clean.facts.facts.length, ASSUMPTIONS.length + 4);
    assert.deepEqual(clean.facts.facts.slice(0, ASSUMPTIONS.length).map((f) => f.id), ASSUMPTIONS.map((a) => a.id));
    assert.deepEqual(clean.facts.facts.slice(ASSUMPTIONS.length).map((f) => [f.question, f.outcome]), [
      ["fill-cost.a", "contradicted"],
      ["fill-cost.b", "confirmed"],
      ["fill-cost.c", "confirmed"],
      ["fill-cost.d", "open"],
    ]);
    for (const q of ["a", "b", "c", "d"]) assert.ok(clean.lines.some((l) => l.startsWith(`  fill-cost.`) && l.includes(`(fill-cost.${q})`) && l.includes(clean.reading(q).detail)), q);
    assert.match(clean.lines[0]!, /^25 facts in 32 calls \(22 of them for the fill-rate readings\)/);
  });

  test("sends only counts and the Tooling field list, and this exact list of requests", () => {
    const fiveCounts = "POST /services/data/v66.0/composite/batch [SELECT COUNT(Id) n FROM Account | SELECT COUNT(Id) n FROM Contact | SELECT COUNT(Id) n FROM Lead | SELECT COUNT(Id) n FROM Opportunity | SELECT COUNT(Id) n FROM Account]";
    const fields = "GET /services/data/v66.0/tooling/query SELECT EntityDefinition.QualifiedApiName, QualifiedApiName, DataType, IsCalculated FROM EntityParticle WHERE EntityDefinition.QualifiedApiName IN ('Account', 'Contact', 'Lead', 'Opportunity')";
    assert.deepEqual(added(clean.sim), [
      ...["Account", "Contact", "Lead", "Opportunity"].map((o) => `GET /services/data/v66.0/sobjects/${o}/describe`),
      "GET /services/data/v66.0/limits",
      fiveCounts,
      "GET /services/data/v66.0/limits",
      fiveCounts,
      "GET /services/data/v66.0/limits",
      fiveCounts,
      "POST /services/data/v66.0/composite/batch [SELECT COUNT(Id) n, 100 counts FROM Account]",
      "POST /services/data/v66.0/composite/batch [SELECT COUNT(Id) n, 158 counts FROM Account]",
      fields,
    ]);
  });

  test("the calls are charged as the engine charges them, and stay within the bound", async () => {
    // Four describes, three batches of five, two sizes, one field list.
    assert.equal(clean.facts.fillRateCalls, 22);
    // (c)'s three refusals at one call each and two pages: four describes, fifteen counts, three sizes, five, four.
    assert.equal(FIELD_LIST_MAX_CALLS, 5);
    assert.equal(FILL_RATE_FACTS_MAX_CALLS, 31);
    // With a required field on every core object, (d) adds its four counts.
    const most = await facts({ requiredFields: { Account: ["Name"], Contact: ["Email"], Lead: ["LeadSource"], Opportunity: ["Type"] } });
    assert.equal(most.facts.fillRateCalls, 26);
    assert.ok(most.facts.fillRateCalls! <= FILL_RATE_FACTS_MAX_CALLS);
    // A refused type column costs the retry, within the bound.
    const retried = await facts({ dropFields: { EntityParticle: ["IsCalculated"] }, requiredFields: { Account: ["Name"], Contact: ["Email"], Lead: ["LeadSource"], Opportunity: ["Type"] } });
    assert.equal(retried.facts.fillRateCalls, 27);
  });

  const allRequired = { Account: ["Name"], Contact: ["Email"], Lead: ["LeadSource"], Opportunity: ["Type"] };
  const refusals: Array<[string, string[]]> = [["nothing refused", []], ["IsCalculated refused", ["IsCalculated"]], ["DataType refused", ["DataType"]], ["both refused", ["DataType", "IsCalculated"]]];
  for (const pageSize of [10, 20, 2000]) {
    for (const [how, dropped] of refusals) {
      test(`within the bound at ${pageSize} rows a page, ${how}, with required fields on all four`, async () => {
        const out = await facts({ pageSize, requiredFields: allRequired, dropFields: { EntityParticle: dropped } });
        assert.ok(out.facts.fillRateCalls! <= FILL_RATE_FACTS_MAX_CALLS, `${out.facts.fillRateCalls} calls`);
        const fieldListCalls = out.sim.requests.filter((r) => r.url.includes("/tooling/query")).length;
        assert.ok(fieldListCalls <= FIELD_LIST_MAX_CALLS, `${fieldListCalls} field list calls`);
        const c = out.reading("c");
        // 177 rows: more than two pages of 10 or 20, so not compared on a part.
        if (pageSize < 177 / 2) {
          assert.equal(c.outcome, "open");
          assert.match(c.detail, /^The field list for Account, Contact, Lead and Opportunity was longer than we read \(\d+ rows\), so it wasn't compared\./);
        } else assert.match(c.detail, /^Of 177 fields/);
      });
    }
  }

  test("a run never makes the readings", () => {
    // The fill-rate step's run is held by the recording; here, only that runFacts appends them.
    assert.equal(clean.facts.facts.filter((f) => f.question.startsWith("fill-cost.")).length, 4);
  });
});

describe("(a) how a composite batch is charged", () => {
  test("one, when every batch moved the figure by one", () => {
    assert.match(clean.reading("a").detail, /moved Salesforce's usage figure by 1, not 5: one call a batch/);
    assert.deepEqual(clean.reading("a").observed, { round1: 1, round2: 1, round3: 1 });
  });

  test("five, when every batch moved it by five", async () => {
    const r = (await facts({ compositeCharge: (n) => n })).reading("a");
    assert.equal(r.outcome, "confirmed");
    assert.match(r.detail, /by 5: five calls a batch/);
  });

  for (const each of [0, 2, 6]) {
    test(`not settled when all three moved it by ${each}, neither one nor five, with the three numbers`, async () => {
      const r = (await facts({ compositeCharge: () => each })).reading("a");
      assert.equal(r.outcome, "open");
      assert.equal(r.detail, `Not settled: each of three batches of 5 counts moved Salesforce's usage figure by ${each}, ${each} and ${each}, neither 1 nor 5.${each === 0 ? " Salesforce's usage figure did not move." : ""}`);
      assert.deepEqual(r.observed, { round1: each, round2: each, round3: each });
    });
  }

  test("not settled when the three differ, with the three numbers", async () => {
    const r = (await facts({ compositeCharge: (n, call) => (call === 2 ? n : 1) })).reading("a");
    assert.equal(r.outcome, "open");
    assert.match(r.detail, /^Not settled: .* by 1, 5 and 1\./);
  });

  test("not settled when a batch's answer wasn't the next figure, as when it was sent twice", async () => {
    let calls = 0;
    const r = (
      await facts({}, (sim) => ({
        send: async (req) => {
          // The second batch's first send gets a 503, and the client sends it again.
          if (req.url.endsWith("/composite/batch") && ++calls === 2) return { status: 503, header: () => "api-usage=1/100000", text: "[]" };
          return sim.send(req);
        },
      }))
    ).reading("a");
    assert.equal(r.outcome, "open");
    assert.match(r.detail, /by 1, unread and 1/);
  });
});

describe("(b) how many counts a query takes", () => {
  test("accepted, with the numbers tried where the object has fewer fields than asked", () => {
    const r = clean.reading("b");
    assert.equal(r.detail, "Account, each query with the record count as well: 100 field counts accepted; 158 field counts accepted. Account has 158 countable fields, so 100 and 158 were tried.");
    assert.deepEqual(r.observed, { object: "Account", countable: 158, withRecordCount: true, fieldCounts100: "accepted", fieldCounts158: "accepted" });
  });

  test("refused with Salesforce's code, never its words", async () => {
    const r = (await facts({ maxCountsPerQuery: { limit: 120, errorCode: "QUERY_TOO_COMPLICATED" } })).reading("b");
    assert.equal(r.outcome, "contradicted");
    assert.equal(r.detail, "Account, each query with the record count as well: 100 field counts accepted; 158 field counts refused with QUERY_TOO_COMPLICATED. Account has 158 countable fields, so 100 and 158 were tried.");
    assert.doesNotMatch(r.detail, /Synthetic Co/);
  });
});

/** EntityParticle's rows, with one changed or removed. */
const editRow = (object: string, field: string, change: Json | null) => (rows: Json[]) =>
  rows.flatMap((row) => ((row.EntityDefinition as Json).QualifiedApiName === object && row.QualifiedApiName === field ? (change ? [{ ...row, ...change }] : []) : [row]));

describe("(c) whether Tooling's field list can stand in for the describe", () => {
  test("the same on every field, and aggregatable said to have no column", () => {
    const r = clean.reading("c");
    assert.match(r.detail, /^Of 177 fields the describe lists on Account, Contact, Lead and Opportunity: 0 only in the describe, 0 only in EntityParticle, 0 of another type, 0 with another formula flag/);
    assert.match(r.detail, /no column we read for whether a field can be aggregated/);
  });

  test("the Tooling read refused: not checked, with the code", async () => {
    const r = (await facts({ failQuery: (q) => (/FROM EntityParticle/.test(q) ? { errorCode: "INSUFFICIENT_ACCESS", message: "secret words" } : null) })).reading("c");
    assert.equal(r.outcome, "not_checked");
    assert.equal(r.detail, "Salesforce wouldn't give the field list: Salesforce answered INSUFFICIENT_ACCESS.");
  });

  test("IsCalculated refused is the answer, named alone, and the types are still compared", async () => {
    const r = (await facts({ dropFields: { EntityParticle: ["IsCalculated"] }, fieldList: editRow("Account", "Industry", { DataType: "Number(18, 0)" }) })).reading("c");
    assert.equal(r.outcome, "contradicted");
    assert.match(r.detail, /0 only in the describe, 0 only in EntityParticle, 1 of another type, 0 whose type we couldn't compare; .*Account\.Industry\. IsCalculated was refused \(INVALID_FIELD\), so formula flags weren't compared\.$/);
    assert.doesNotMatch(r.detail, /DataType|another formula flag/);
    assert.equal(r.observed.columnsRefused, "IsCalculated");
    assert.equal(r.observed.otherFormulaFlag, null);
  });

  test("DataType refused is the answer, named alone, and the formula flags are still compared", async () => {
    const r = (await facts({ dropFields: { EntityParticle: ["DataType"] }, fieldList: editRow("Opportunity", "Type", { IsCalculated: true }) })).reading("c");
    assert.equal(r.outcome, "contradicted");
    assert.match(r.detail, /0 only in the describe, 0 only in EntityParticle, 1 with another formula flag; .*Opportunity\.Type\. DataType was refused \(INVALID_FIELD\), so types weren't compared\.$/);
    assert.doesNotMatch(r.detail, /IsCalculated|another type|whose type/);
    assert.equal(r.observed.columnsRefused, "DataType");
    assert.equal(r.observed.otherType, null);
  });

  test("both refused: the names alone are compared, and both are named", async () => {
    const r = (await facts({ dropFields: { EntityParticle: ["DataType", "IsCalculated"] } })).reading("c");
    assert.equal(r.outcome, "open");
    assert.match(r.detail, /0 only in the describe, 0 only in EntityParticle; .*DataType and IsCalculated were refused \(INVALID_FIELD\), so types and formula flags weren't compared\.$/);
    assert.equal(r.observed.columnsRefused, "DataType, IsCalculated");
  });

  test("a standard field on one side only is named", async () => {
    const r = (await facts({ fieldList: editRow("Contact", "Email", null) })).reading("c");
    assert.equal(r.outcome, "contradicted");
    assert.match(r.detail, /1 only in the describe, 0 only in EntityParticle/);
    assert.match(r.detail, /Standard fields differing: Contact\.Email\./);
  });

  test("a type difference is counted", async () => {
    const r = (await facts({ fieldList: editRow("Account", "Industry", { DataType: "Number(18, 0)" }) })).reading("c");
    assert.equal(r.outcome, "contradicted");
    assert.match(r.detail, /1 of another type, 0 with another formula flag/);
    assert.match(r.detail, /Account\.Industry/);
  });

  test("a formula flag difference is counted", async () => {
    const r = (await facts({ fieldList: editRow("Opportunity", "Type", { IsCalculated: true }) })).reading("c");
    assert.match(r.detail, /0 of another type, 1 with another formula flag/);
  });

  test("a custom field that differs is counted, never named", async () => {
    const r = (await facts({ fieldList: editRow("Account", "Old_Sic_Code__c", { DataType: "Checkbox" }) })).reading("c");
    assert.equal(r.outcome, "contradicted");
    assert.match(r.detail, /1 of another type.*; 1 of those differing are the org's own or a package's, counted and not named\./);
    assert.doesNotMatch(r.detail, /Old_Sic_Code|Standard fields differing/);
  });

  test("a type name we don't know is not compared, never a difference", async () => {
    const r = (await facts({ fieldList: editRow("Account", "Name", { DataType: "Something New(12)" }) })).reading("c");
    assert.equal(r.outcome, "open");
    assert.match(r.detail, /0 of another type, 0 with another formula flag, 1 whose type we couldn't compare/);
  });
});

describe("(d) required fields", () => {
  test("none to compare on the synthetic org as it stands", () => {
    assert.equal(clean.reading("d").outcome, "open");
  });

  test("a required field counted on every record", async () => {
    const r = (await facts({ requiredFields: { Account: ["Name"] } })).reading("d");
    assert.equal(r.outcome, "confirmed");
    assert.equal(r.detail, "All 1 fields the describe marks not nillable were counted on every record.");
  });

  test("one field differing", async () => {
    const r = (await facts({ requiredFields: { Account: ["Name", "Industry"] } })).reading("d");
    assert.equal(r.outcome, "contradicted");
    assert.equal(r.detail, "1 of 2 fields the describe marks not nillable were counted on fewer records than the object has.");
    assert.deepEqual(r.observed, { compared: 2, differ: 1, notCompared: 0 });
  });

  test("a refused count is not compared, with the code", async () => {
    const r = (await facts({ requiredFields: { Account: ["Name"], Contact: ["Email"] }, failQuery: (q) => (/COUNT\(Email\)/.test(q) ? { errorCode: "INVALID_FIELD", message: "x" } : null) })).reading("d");
    assert.equal(r.outcome, "confirmed");
    assert.match(r.detail, /1 not compared \(Contact: Salesforce answered INVALID_FIELD\)/);
  });
});

describe("what the output may name", () => {
  test("a planted custom field and custom object appear nowhere in the file or the lines", async () => {
    const planted = (rows: Json[]): Json[] => [
      ...editRow("Account", "Old_Sic_Code__c", { DataType: "Checkbox" })(rows),
      { EntityDefinition: { QualifiedApiName: "Account" }, QualifiedApiName: "Secret_Margin__c", DataType: "Currency(16, 2)", IsCalculated: false },
      { EntityDefinition: { QualifiedApiName: "Hidden_Venture__c" }, QualifiedApiName: "Hidden_Venture_Field__c", DataType: "Text(255)", IsCalculated: false },
    ];
    const out = await facts({ fieldList: planted, requiredFields: { Account: ["Old_Sic_Code__c", "Account_Attr_001__c"] } });
    const all = `${out.text}\n${out.lines.join("\n")}`;
    for (const name of ["Old_Sic_Code", "Secret_Margin", "Hidden_Venture", "Account_Attr_001"]) assert.doesNotMatch(all, new RegExp(name), name);
    const readings = out.facts.facts.filter((f) => f.question.startsWith("fill-cost."));
    for (const f of readings) assert.doesNotMatch(JSON.stringify(f), /__c\b/, f.id);
    assert.match(out.reading("c").detail, /1 only in EntityParticle.*2 of those differing are the org's own.* 1 rows named another object\./);
  });

  test("a standard name is letters and digits only", () => {
    assert.ok(isStandardName("AccountId"));
    for (const name of ["Old_Code__c", "ns__Field__c", "Location__Latitude__s", "Some_Field", "__c"]) assert.equal(isStandardName(name), false, name);
  });
});

describe("an error on one reading", () => {
  const timeout = (): never => {
    const err = new Error("timed out");
    err.name = "TimeoutError";
    throw err;
  };
  const body = (req: TransportRequest): string => decodeURIComponent(req.body ?? "");
  const cases: Array<{ q: string; how: string; hit: (req: TransportRequest) => boolean; answer: () => TransportResponse | never }> = [
    { q: "a", how: "times out", hit: (r) => /COUNT\(Id\) n FROM Contact/.test(body(r)), answer: timeout },
    { q: "b", how: "is malformed", hit: (r) => (body(r).match(/COUNT\(/g)?.length ?? 0) > 60, answer: () => ({ status: 200, header: () => null, text: "<html>" }) },
    { q: "c", how: "times out", hit: (r) => r.url.includes("EntityParticle"), answer: timeout },
    { q: "d", how: "is refused", hit: (r) => /COUNT\(Email\)/.test(body(r)), answer: () => ({ status: 403, header: () => null, text: JSON.stringify([{ errorCode: "INSUFFICIENT_ACCESS", message: "x" }]) }) },
  ];
  for (const c of cases) {
    test(`(${c.q}) ${c.how}: it alone is not checked, and every other fact is reported`, async () => {
      const out = await facts({ requiredFields: { Contact: ["Email"] } }, (sim) => ({ send: async (req) => (c.hit(req) ? c.answer() : sim.send(req)) }));
      assert.equal(out.facts.facts.length, ASSUMPTIONS.length + 4);
      assert.deepEqual(out.facts.facts.slice(0, ASSUMPTIONS.length), clean.facts.facts.slice(0, ASSUMPTIONS.length));
      for (const q of ["a", "b", "c", "d"]) assert.equal(out.reading(q).outcome === "not_checked", q === c.q, `${q}: ${out.reading(q).outcome} ${out.reading(q).detail}`);
      assert.doesNotMatch(out.reading(c.q).detail, /<html>|"x"/);
    });
  }
});

test("npm run questions answers the four items from an hc facts folder", async () => {
  const { answerQuestions, parseQuestions } = await import("../questions.ts");
  const QUESTIONS = readFileSync(join(import.meta.dirname, "..", "..", "..", "docs", "QUESTIONS.md"), "utf8");
  const answers = answerQuestions(parseQuestions(QUESTIONS), [{ name: "synthetic", facts: FactsFile.parse(JSON.parse(clean.text)) }]);
  const status = (id: string) => answers.find((a) => a.item.id === id)!.status;
  assert.deepEqual(["a", "b", "c", "d"].map((q) => status(`fill-cost.${q}`)), ["contradicted", "settled", "settled", "open"]);
});
