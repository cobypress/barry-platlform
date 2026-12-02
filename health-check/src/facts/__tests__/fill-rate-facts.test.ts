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
import { CHARGE_ROUNDS, FIELD_LIST_MAX_CALLS, FILL_RATE_FACTS_MAX_CALLS, GAP_MAX_FIELDS, isStandardName, QUERY_SIZES, UNKNOWN_TYPES_KEPT } from "../fill-rate-facts.ts";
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

/** Fifty more countable fields on Account's describe, taking it to 208. */
const widen = (sim: Simulator): Transport => {
  const extra = Array.from({ length: 50 }, (_, i) => ({ name: `Extra_${String(i).padStart(3, "0")}__c`, type: "string", calculated: false, aggregatable: true, nillable: true, custom: true }));
  return {
    send: async (req) => {
      const res = await sim.send(req);
      if (!req.url.endsWith("/sobjects/Account/describe")) return res;
      const body = JSON.parse(res.text) as { fields: Json[] };
      return { ...res, text: JSON.stringify({ ...body, fields: [...body.fields, ...extra] }) };
    },
  };
};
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
    assert.match(clean.lines[0]!, /^25 facts in 59 calls \(49 of them for the fill-rate readings\)/);
  });

  test("sends only counts and the Tooling field list, and this exact list of requests", () => {
    const fiveCounts = "POST /services/data/v66.0/composite/batch [SELECT COUNT(Id) n FROM Account | SELECT COUNT(Id) n FROM Contact | SELECT COUNT(Id) n FROM Lead | SELECT COUNT(Id) n FROM Opportunity | SELECT COUNT(Id) n FROM Account]";
    const fields = "GET /services/data/v66.0/tooling/query SELECT EntityDefinition.QualifiedApiName, QualifiedApiName, DataType, IsCalculated FROM EntityParticle WHERE EntityDefinition.QualifiedApiName IN ('Account', 'Contact', 'Lead', 'Opportunity')";
    assert.deepEqual(added(clean.sim), [
      ...["Account", "Contact", "Lead", "Opportunity"].map((o) => `GET /services/data/v66.0/sobjects/${o}/describe`),
      ...Array.from({ length: 8 }, () => ["GET /services/data/v66.0/limits", fiveCounts]).flat(),
      ...[50, 75, 100, 158].map((n) => `POST /services/data/v66.0/composite/batch [SELECT COUNT(Id) n, ${n} counts FROM Account]`),
      fields,
    ]);
  });

  test("the calls are charged as the engine charges them, and stay within the bound", async () => {
    // Four describes, eight batches of five, four sizes, one field list.
    assert.equal(clean.facts.fillRateCalls, 49);
    // Four describes, forty counts, five sizes and the gap, (c)'s three refusals at one call each and two pages, four.
    assert.equal(CHARGE_ROUNDS, 8);
    assert.deepEqual(QUERY_SIZES, [50, 75, 100, 200]);
    assert.equal(FIELD_LIST_MAX_CALLS, 5);
    assert.equal(FILL_RATE_FACTS_MAX_CALLS, 59);
    // With a required field on every core object, (d) adds its four counts.
    const most = await facts({ requiredFields: { Account: ["Name"], Contact: ["Email"], Lead: ["LeadSource"], Opportunity: ["Type"] } });
    assert.equal(most.facts.fillRateCalls, 53);
    assert.ok(most.facts.fillRateCalls! <= FILL_RATE_FACTS_MAX_CALLS);
    // A refused type column costs the retry, within the bound.
    const retried = await facts({ dropFields: { EntityParticle: ["IsCalculated"] }, requiredFields: { Account: ["Name"], Contact: ["Email"], Lead: ["LeadSource"], Opportunity: ["Type"] } });
    assert.equal(retried.facts.fillRateCalls, 54);
  });

  test("the bound is reached, never passed, with every call the readings can make", async () => {
    // Fifty more countable fields on Account's describe take it past 200, so (b) sends all five sizes;
    // 75 refused sends the gap; both type columns refused, with two pages of field list, are (c)'s five.
    const out = await facts({ pageSize: 120, maxCountsPerQuery: { limit: 60, errorCode: "MALFORMED_QUERY" }, requiredFields: allRequired, dropFields: { EntityParticle: ["DataType", "IsCalculated"] } }, widen);
    const b = out.reading("b");
    assert.deepEqual([b.observed.countable, b.observed.fieldCounts200, b.observed.fieldCounts208, b.observed.gapFields], [208, "MALFORMED_QUERY", "MALFORMED_QUERY", 25]);
    // Three refusals, then the names alone in two pages (the second page's address is the cursor's).
    const after = out.sim.requests.slice(out.sim.requests.findIndex((r) => r.url.includes("FROM+EntityParticle") || r.url.includes("FROM%20EntityParticle")));
    assert.equal(after.filter((r) => r.url.includes("/tooling/query") || /\/query\/[A-Za-z0-9]+-\d+$/.test(new URL(r.url).pathname)).length, FIELD_LIST_MAX_CALLS);
    assert.equal(out.reading("d").observed.compared, 4);
    assert.equal(out.facts.fillRateCalls, FILL_RATE_FACTS_MAX_CALLS);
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
  /** Each round's charge, in order: (a)'s batches are the org's first composite calls. */
  const rounds = (charges: number[]) => ({ compositeCharge: (n: number, call: number) => (call <= charges.length ? charges[call - 1]! : 1) });

  test("one, when all eight batches moved the figure by one", () => {
    const r = clean.reading("a");
    assert.equal(r.outcome, "contradicted");
    assert.equal(r.detail, "8 of the 8 batches of 5 counts read moved Salesforce's usage figure by 1, not 5: one call a batch.");
    assert.deepEqual(r.observed, { round1: 1, round2: 1, round3: 1, round4: 1, round5: 1, round6: 1, round7: 1, round8: 1 });
  });

  test("still one when six of eight moved it by one, naming the others", async () => {
    const r = (await facts(rounds([1, 2, 1, 1, 0, 1, 1, 1]))).reading("a");
    assert.equal(r.outcome, "contradicted");
    assert.equal(r.detail, "6 of the 8 batches of 5 counts read moved Salesforce's usage figure by 1, not 5: one call a batch. The other 2 read moved it by 2 and 0.");
  });

  test("not settled when only five of eight moved it by one, with every round", async () => {
    const r = (await facts(rounds([1, 2, 1, 3, 1, 0, 1, 1]))).reading("a");
    assert.equal(r.outcome, "open");
    assert.equal(r.detail, "Not settled: the eight batches of 5 counts moved Salesforce's usage figure by 1, 2, 1, 3, 1, 0, 1 and 1, and no three in four of those read agreed on 1 or 5. Other traffic in the org moves it too.");
  });

  test("five, when all eight moved it by five", async () => {
    const r = (await facts({ compositeCharge: (n) => n })).reading("a");
    assert.equal(r.outcome, "confirmed");
    assert.equal(r.detail, "8 of the 8 batches of 5 counts read moved Salesforce's usage figure by 5, five calls a batch.");
  });

  for (const each of [0, 2, 6]) {
    test(`not settled when all eight moved it by ${each}, neither one nor five, with every number`, async () => {
      const r = (await facts({ compositeCharge: () => each })).reading("a");
      assert.equal(r.outcome, "open");
      assert.equal(r.detail, `Not settled: the eight batches of 5 counts moved Salesforce's usage figure by ${Array(7).fill(each).join(", ")} and ${each}, and no three in four of those read agreed on 1 or 5.${each === 0 ? " Salesforce's usage figure did not move." : " Other traffic in the org moves it too."}`);
      assert.equal(Object.keys(r.observed).length, 8);
    });
  }

  /** The first `n` of (a)'s batches answered 503 once, so the client sends each again and its round gives no figure. */
  const busy = (n: number) => (sim: Simulator): Transport => {
    let failed = 0;
    let last = false;
    return {
      send: async (req) => {
        if (req.url.endsWith("/composite/batch") && /COUNT\(Id\) n FROM Lead/.test(decodeURIComponent(req.body ?? "")) && !last && failed < n) {
          failed++;
          last = true;
          return { status: 503, header: () => "api-usage=1/100000", text: "[]" };
        }
        last = false;
        return sim.send(req);
      },
    };
  };

  test("a batch's answer that wasn't the next figure gives no figure, and the rest still settle it", async () => {
    const r = (await facts({}, busy(1))).reading("a");
    assert.equal(r.outcome, "contradicted");
    assert.match(r.detail, /^7 of the 7 batches of 5 counts read moved .* by 1, not 5: one call a batch\. 1 of the eight batches of 5 counts gave no figure\.$/);
    assert.equal(r.observed.round1, null);
  });

  test("not settled when only three rounds were read, however they agree", async () => {
    const r = (await facts({}, busy(5))).reading("a");
    assert.equal(r.outcome, "open");
    assert.equal(r.detail, "Not settled: only 3 of the eight batches of 5 counts gave Salesforce's usage figure before and after, fewer than four; those 3 moved it by 1, 1 and 1, and five gave no figure.");
    assert.doesNotMatch(r.detail, /unread/);
  });
});

describe("(b) how many counts a query takes", () => {
  test("accepted, with the numbers tried where the object has fewer fields than asked", () => {
    const r = clean.reading("b");
    assert.equal(r.outcome, "confirmed");
    assert.equal(r.detail, "Account, each query with the record count as well: 50 field counts accepted; 75 field counts accepted; 100 field counts accepted; 158 field counts accepted. Account has 158 countable fields, so 50, 75, 100 and 158 were tried.");
    assert.deepEqual(r.observed, { object: "Account", countable: 158, withRecordCount: true, fieldCounts50: "accepted", fieldCounts75: "accepted", fieldCounts100: "accepted", fieldCounts158: "accepted" });
  });

  /** Account's countable fields in the order (b) sends them, from the clean run's 100-count query. */
  const sent = (() => {
    const body = clean.sim.requests.map((q) => decodeURIComponent(q.body ?? "")).find((q) => (q.match(/COUNT\(/g)?.length ?? 0) === 101)!;
    return [...body.matchAll(/COUNT\(([A-Za-z0-9_]+)\) f\d+/g)].map((m) => m[1]!);
  })();
  const gapNames = sent.slice(75, 100);
  const namesIn = (f: Fact): string[] => gapNames.filter((n) => new RegExp(`\\b${n}\\b`).test(`${f.detail} ${JSON.stringify(f.observed)}`));

  test("100 refused and the fields 76 to 100 accepted alone: the size was refused, no field named", async () => {
    const out = await facts({ maxCountsPerQuery: { limit: 90, errorCode: "MALFORMED_QUERY" } });
    const r = out.reading("b");
    assert.equal(r.outcome, "contradicted");
    assert.equal(
      r.detail,
      "Account, each query with the record count as well: 50 field counts accepted; 75 field counts accepted; 100 field counts refused with MALFORMED_QUERY; 158 field counts refused with MALFORMED_QUERY. Account has 158 countable fields, so 50, 75, 100 and 158 were tried. Then the 25 fields between 75 and 100, sent by themselves with the record count, were accepted, so it was the number of counts that was refused, not a field.",
    );
    assert.deepEqual([r.observed.gapAfter, r.observed.gapFields, r.observed.gapAnswer], [75, 25, "accepted"]);
    // The gap is sent once, with exactly those fields and the record count.
    const gap = out.sim.requests.map((q) => decodeURIComponent(q.body ?? "")).filter((q) => (q.match(/COUNT\(/g)?.length ?? 0) === 26);
    assert.equal(gap.length, 1);
    for (const n of gapNames) assert.ok(gap[0]!.includes(`COUNT(${n})`), n);
    assert.deepEqual(namesIn(r), []);
  });

  test("the fields 76 to 100 refused alone: a field among them is, and none is named", async () => {
    const bad = gapNames[5]!;
    const r = (await facts({ failQuery: (q) => (q.includes(`COUNT(${bad})`) ? { errorCode: "INVALID_FIELD", message: `No such column '${bad}'` } : null) })).reading("b");
    assert.equal(r.outcome, "contradicted");
    assert.match(r.detail, /100 field counts refused with INVALID_FIELD; 158 field counts refused with INVALID_FIELD\..* Then the 25 fields between 75 and 100, sent by themselves with the record count, were refused with INVALID_FIELD too, so a field among them is refused, whatever the number\.$/);
    assert.equal(r.observed.gapAnswer, "INVALID_FIELD");
    assert.deepEqual(namesIn(r), []);
  });

  test("50 itself refused: nothing more is sent, and nothing is concluded", async () => {
    const out = await facts({ maxCountsPerQuery: { limit: 20, errorCode: "MALFORMED_QUERY" } });
    const r = out.reading("b");
    assert.equal(r.outcome, "contradicted");
    // The four sizes and nothing after them: the same calls as the clean run.
    assert.equal(out.facts.fillRateCalls, clean.facts.fillRateCalls);
    assert.deepEqual(added(out.sim).filter((q) => /counts FROM Account\]$/.test(q)).length, 4);
    assert.equal(
      r.detail,
      "Account, each query with the record count as well: 50 field counts refused with MALFORMED_QUERY; 75 field counts refused with MALFORMED_QUERY; 100 field counts refused with MALFORMED_QUERY; 158 field counts refused with MALFORMED_QUERY. Account has 158 countable fields, so 50, 75, 100 and 158 were tried. Nothing more was sent: no smaller size was accepted, and the same fields again would be the refused query itself.",
    );
    assert.doesNotMatch(r.detail.split(" were tried.")[1]!, /\bso\b|not a field|whatever the number/);
    assert.deepEqual(Object.keys(r.observed).filter((k) => k.startsWith("gap")), []);
  });

  // Two hundred and eight countable fields on Account, so 200 is sent, and the gap below it is more than fifty.
  const wider = (fail: SimulatorOptions) => facts({ maxCountsPerQuery: { limit: 150, errorCode: "MALFORMED_QUERY" }, ...fail }, widen);

  test("100 accepted, 200 refused, and the first 50 between accepted alone: not settled, the rest not sent", async () => {
    const out = await wider({});
    const r = out.reading("b");
    assert.equal(GAP_MAX_FIELDS, 50);
    assert.equal(r.outcome, "contradicted");
    assert.match(r.detail, /; 100 field counts accepted; 200 field counts refused with MALFORMED_QUERY; 208 field counts refused with MALFORMED_QUERY\. Then the first 50 of the 100 fields between 100 and 200, sent by themselves with the record count, were accepted and the other 50 were not sent, so whether the number of counts or a field was refused is not settled\.$/);
    assert.doesNotMatch(r.detail, /not a field/);
    assert.deepEqual([r.observed.gapAfter, r.observed.gapFields, r.observed.gapAnswer], [100, 50, "accepted"]);
  });

  test("100 accepted, 200 refused, and the first 50 between refused alone: a field among those sent is", async () => {
    // The 200-count query's 111th field: in the gap sent, not in 100.
    const all200 = (await wider({})).sim.requests.map((q) => decodeURIComponent(q.body ?? "")).find((q) => (q.match(/COUNT\(/g)?.length ?? 0) === 201)!;
    const bad = [...all200.matchAll(/COUNT\(([A-Za-z0-9_]+)\) f\d+/g)].map((m) => m[1]!)[110]!;
    const r = (await wider({ failQuery: (q) => (q.includes(`COUNT(${bad})`) ? { errorCode: "INVALID_FIELD", message: "x" } : null) })).reading("b");
    assert.match(r.detail, /; 100 field counts accepted; 200 field counts refused with INVALID_FIELD;/);
    assert.match(r.detail, / Then the first 50 of the 100 fields between 100 and 200, sent by themselves with the record count, were refused with INVALID_FIELD too, so a field among those sent is refused, whatever the number\.$/);
    assert.equal(r.observed.gapAnswer, "INVALID_FIELD");
  });

  test("refused with Salesforce's code, never its words", async () => {
    const r = (await facts({ maxCountsPerQuery: { limit: 120, errorCode: "QUERY_TOO_COMPLICATED" } })).reading("b");
    assert.equal(r.outcome, "contradicted");
    assert.match(r.detail, /^Account, each query with the record count as well: 50 field counts accepted; 75 field counts accepted; 100 field counts accepted; 158 field counts refused with QUERY_TOO_COMPLICATED\./);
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
    assert.equal(r.observed["unknownType Something New"], 1);
  });

  const edits = (...changes: Array<[string, string, Json]>) => (rows: Json[]) => changes.reduce((acc, [o, f, c]) => editRow(o, f, c)(acc), rows);

  test("a DataType that is the describe's own type name, in any case, is compared directly", async () => {
    const same = (await facts({ fieldList: edits(["Account", "Name", { DataType: "string" }], ["Account", "Industry", { DataType: "Picklist" }], ["Account", "OwnerId", { DataType: "REFERENCE" }]) })).reading("c");
    assert.equal(same.outcome, "confirmed");
    assert.match(same.detail, /0 of another type, 0 with another formula flag, 0 whose type we couldn't compare/);
    const other = (await facts({ fieldList: edits(["Account", "Name", { DataType: "REFERENCE" }], ["Account", "Industry", { DataType: "string" }]) })).reading("c");
    assert.equal(other.outcome, "contradicted");
    assert.match(other.detail, /2 of another type, 0 with another formula flag, 0 whose type we couldn't compare.*Standard fields differing: Account\.Industry, Account\.Name\./);
  });

  test("an unknown type is kept by its name before the bracket, and the bracket's object name appears nowhere", async () => {
    const r = (await facts({ fieldList: edits(["Account", "Name", { DataType: "Weird Type(Custom_Object__c)" }], ["Account", "Industry", { DataType: "Weird Type(Other_Thing__c)" }]) })).reading("c");
    assert.equal(r.observed["unknownType Weird Type"], 2);
    assert.equal(r.observed.unknownTypeOther, 0);
    assert.doesNotMatch(JSON.stringify(r), /Custom_Object|Other_Thing|__c/);
  });

  test("an unknown type whose name fails the pattern is counted as other, never kept", async () => {
    const r = (await facts({ fieldList: edits(["Account", "Name", { DataType: "Weird_Type2" }], ["Account", "Industry", { DataType: "Ok Name" }]) })).reading("c");
    assert.equal(r.observed.unknownTypeOther, 1);
    assert.equal(r.observed["unknownType Ok Name"], 1);
    assert.doesNotMatch(JSON.stringify(r.observed), /Weird_Type2/);
  });

  test("thirty unknown names are kept at most, the rest counted as other", async () => {
    const letters = (i: number): string => `Kind ${String.fromCharCode(65 + Math.floor(i / 26))}${String.fromCharCode(65 + (i % 26))}`;
    let i = 0;
    const r = (await facts({ fieldList: (rows) => rows.map((row) => ((row.EntityDefinition as Json).QualifiedApiName === "Account" && i < 31 ? { ...row, DataType: `${letters(i++)}(x)` } : row)) })).reading("c");
    assert.equal(UNKNOWN_TYPES_KEPT, 30);
    assert.equal(Object.keys(r.observed).filter((k) => k.startsWith("unknownType ")).length, 30);
    assert.equal(r.observed.unknownTypeOther, 1);
    assert.equal(r.observed.typeNotCompared, 31);
  });

  test("a reading whose only gap is types not compared is open and names no field as differing", async () => {
    const r = (await facts({ fieldList: edits(["Account", "Name", { DataType: "Weird Type(Custom_Object__c)" }], ["Contact", "Email", { DataType: "Mystery" }]) })).reading("c");
    assert.equal(r.outcome, "open");
    assert.match(r.detail, /0 only in the describe, 0 only in EntityParticle, 0 of another type, 0 with another formula flag, 2 whose type we couldn't compare; 0 of those differing/);
    assert.doesNotMatch(r.detail, /Standard fields differing|Account\.Name|Contact\.Email/);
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
    { q: "b", how: "is malformed", hit: (r) => (body(r).match(/COUNT\(/g)?.length ?? 0) > 40, answer: () => ({ status: 200, header: () => null, text: "<html>" }) },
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
