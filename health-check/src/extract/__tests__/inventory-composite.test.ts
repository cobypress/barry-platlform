import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { DomainModule } from "../../domains/types.ts";
import { SF_DEFAULTS } from "../../config.ts";
import { readCheckpoint } from "../../engine/checkpoint.ts";
import { withStepLog } from "../types.ts";
import { runHealthCheck, type RunOptions } from "../../engine/run.ts";
import { authorise, COMPOSITE_MAX_QUERIES, COMPOSITE_MAX_SUBREQUESTS } from "../../salesforce/allowlist.ts";
import { ApiBudget, BudgetStopError } from "../../salesforce/budget.ts";
import { SalesforceError, type CompositeAnswer, type CompositeRead } from "../../salesforce/client.ts";
import type { Transport, TransportRequest, TransportResponse } from "../../salesforce/transport.ts";
import { Run } from "../../schemas/run.ts";
import { tempDir } from "../../testing/harness.ts";
import { loadCalibration, syntheticProvider } from "../../testing/replay.ts";
import { Simulator, SYNTHETIC_RECORDS, type SimulatorOptions } from "../../testing/simulator.ts";
import { AS_OF, CONNECTED_USER, RECORD_COUNTS } from "../../testing/synthetic-org.ts";
import { COUNT_TOO_SLOW, FILL_RATE_BIG_OBJECT, FILL_RATE_LOOP, FILL_RATE_DESCRIBES, fillRatesExtractor, INVENTORY_FILE } from "../inventory.ts";

// DECISIONS.md 908: the fill-rate step reads through Salesforce's Composite call,
// up to five counts and the describes it needs next in one call, charged once.
// Its rows are byte for byte what the route before 908 gives for the same
// answers; a whole call Salesforce refuses sends the step back to that route.

const BARE: DomainModule = { id: "configuration", cloud: "sales", label: "Nothing else", extractors: [], rules: [] };
const run = (transport: Transport, extra: Partial<RunOptions> = {}) =>
  runHealthCheck({ provider: syntheticProvider, calibration: loadCalibration(), modules: [BARE], outDir: tempDir(), now: new Date(AS_OF), transport, connectedUser: CONNECTED_USER, inventory: true, log: () => {}, ...extra });
const inventoryText = (dir: string): string => readFileSync(join(dir, INVENTORY_FILE), "utf8");
/** The step's checkpoint, its rows checked to be there: two runs with no rows would otherwise look the same. */
const fillOutput = (dir: string): string => {
  const kept = readCheckpoint<{ status: string; data?: { objects?: unknown[] } }>(join(dir, "checkpoints", `${fillRatesExtractor.id}.json`));
  assert.equal(kept.status, "ok");
  assert.ok(Array.isArray(kept.data?.objects) && kept.data.objects.length > 0, "the step's checkpoint holds no rows");
  return JSON.stringify(kept);
};
/** The step's own lines in our log, and every read run.json says was refused. */
const STEP = fillRatesExtractor.id;
const refusedLine = (code: string, status: number) => `  ${STEP}: Salesforce refused its Composite call (${code}, HTTP ${status}), so the fill rates were read the older way.`;
const unreadLine = (status: number) => `  ${STEP}: Salesforce's Composite call answered in a shape we don't read (HTTP ${status}), so the fill rates were read the older way.`;
/** What the synthetic org refuses by either route (Project_Line__c's describe), and nothing more. */
const refusedOnACleanRun = async () => (await run(new Org())).run.readsRefused ?? [];
const logged = () => {
  const lines: string[] = [];
  return { lines, log: (line: string) => void lines.push(line), route: () => lines.filter((l) => l.includes("Composite call")) };
};
const isComposite = (r: TransportRequest): boolean => r.method === "POST" && new URL(r.url).pathname.endsWith("/composite");
const subrequestsOf = (r: TransportRequest): Array<{ method: string; url: string; referenceId: string }> => (isComposite(r) ? (JSON.parse(r.body!) as { compositeRequest: Array<{ method: string; url: string; referenceId: string }> }).compositeRequest : []);
const countsIn = (r: TransportRequest): string[] => subrequestsOf(r).filter((s) => s.url.includes("/query?")).map((s) => new URLSearchParams(s.url.split("?")[1]).get("q") ?? "");
const errorResponse = (status: number, errorCode: string): TransportResponse => ({ status, header: () => null, text: JSON.stringify([{ errorCode, message: "Made up for a test." }]) });

/**
 * The simulator with a hook before it: `refuse` answers a Composite call whole (its nth, from 1), and `change`
 * edits each count's answer, whichever route it came by, so both routes see the same org.
 */
class Org extends Simulator {
  composites = 0;
  readonly #refuse: ((nth: number, request: TransportRequest) => TransportResponse | Error | null) | undefined;
  readonly #change: ((soql: string, record: Record<string, unknown>) => void) | undefined;
  constructor(options: SimulatorOptions & { refuse?: (nth: number, request: TransportRequest) => TransportResponse | Error | null; change?: (soql: string, record: Record<string, unknown>) => void } = {}) {
    super(options);
    this.#refuse = options.refuse;
    this.#change = options.change;
  }
  override async send(request: TransportRequest): Promise<TransportResponse> {
    if (isComposite(request)) {
      const refused = this.#refuse?.(++this.composites, request);
      if (refused instanceof Error) {
        this.requests.push(request);
        throw refused;
      }
      if (refused) {
        this.requests.push(request);
        return refused;
      }
    }
    const res = await super.send(request);
    if (!this.#change) return res;
    const path = new URL(request.url).pathname;
    if (path.endsWith("/composite/batch")) {
      const sent = (JSON.parse(request.body!) as { batchRequests: Array<{ url: string }> }).batchRequests;
      const body = JSON.parse(res.text) as { results: Array<{ statusCode: number; result: { records?: Array<Record<string, unknown>> } }> };
      body.results.forEach((r, i) => r.statusCode === 200 && r.result.records?.[0] && this.#change!(new URLSearchParams(sent[i]!.url.split("?")[1]).get("q") ?? "", r.result.records[0]));
      return { ...res, text: JSON.stringify(body) };
    }
    if (path.endsWith("/composite")) {
      const sent = subrequestsOf(request);
      const body = JSON.parse(res.text) as { compositeResponse: Array<{ httpStatusCode: number; body: { records?: Array<Record<string, unknown>> } }> };
      body.compositeResponse.forEach((r, i) => r.httpStatusCode === 200 && r.body.records?.[0] && this.#change!(new URLSearchParams(sent[i]!.url.split("?")[1] ?? "").get("q") ?? "", r.body.records[0]));
      return { ...res, text: JSON.stringify(body) };
    }
    return res;
  }
}

/** The route before 908 from the first call: every Composite call refused as an org without it would. */
const oldRoute = (options: SimulatorOptions & { change?: (soql: string, record: Record<string, unknown>) => void } = {}) => new Org({ ...options, refuse: () => errorResponse(404, "NOT_FOUND") });

const attrs = (from: number, to: number): string[] => Array.from({ length: to - from + 1 }, (_, i) => `Account_Attr_${String(from + i).padStart(3, "0")}__c`);
const ORGS: Array<[string, SimulatorOptions & { change?: (soql: string, record: Record<string, unknown>) => void }]> = [
  ["the synthetic org (one describe refused: Project_Line__c)", {}],
  ["a describe that fails", { missingObjects: ["Project__c"] }],
  ["a count that fails", { failQuery: (q) => (/^SELECT COUNT\(Id\) n.* FROM Lead$/.test(q) ? { errorCode: "INVALID_FIELD", message: "Made up for a test." } : null) }],
  ["a count that isn't a whole number", { change: (q, record) => void (/ FROM Opportunity$/.test(q) && (record.f1 = 1.5)) }],
  ["a record count that isn't a whole number", { change: (q, record) => void (/ FROM Contact$/.test(q) && (record.n = "PLANTED")) }],
  ["objects over 1,000,000 records", { records: { ...SYNTHETIC_RECORDS, recordCounts: [...RECORD_COUNTS.filter((c) => c.name !== "Invoice__c" && c.name !== "Project__c"), { name: "Invoice__c", count: FILL_RATE_BIG_OBJECT + 1 }, { name: "Project__c", count: 2 * FILL_RATE_BIG_OBJECT }] } }],
  ["an object with no field to count", { dropFields: { Project__c: ["Name", "Stage__c"] } }],
  ["51 countable fields", { dropFields: { Account: attrs(49, 155) } }],
  ["101 countable fields", { dropFields: { Account: attrs(99, 155) } }],
];

describe("the same rows by either route (DECISIONS.md 908)", () => {
  for (const [name, options] of ORGS) {
    test(name, async () => {
      const composite = new Org(options);
      const before = oldRoute(options);
      const a = await run(composite);
      const b = await run(before);
      // The old route really was the old route, and the new one the new.
      assert.equal(composite.requests.filter((r) => r.url.endsWith("/composite/batch")).length, 0);
      assert.ok(composite.requests.some(isComposite));
      assert.equal(before.composites, 1);
      assert.ok(before.requests.some((r) => r.url.endsWith("/composite/batch")));
      assert.equal(fillOutput(a.dir), fillOutput(b.dir));
      assert.equal(inventoryText(a.dir), inventoryText(b.dir));
    });
  }

  test("the cases above are what they say", async () => {
    const rows = async (options: SimulatorOptions) => (JSON.parse(inventoryText((await run(new Org(options))).dir)) as { fillRates: { rows: Array<{ object: string; unavailable?: string; fields?: unknown[]; skipped?: Array<{ field: string }> }> } }).fillRates.rows;
    const row = (all: Awaited<ReturnType<typeof rows>>, object: string) => all.find((r) => r.object === object)!;
    assert.ok(row(await rows(ORGS[1]![1]), "Project__c").unavailable);
    assert.ok(row(await rows(ORGS[2]![1]), "Lead").unavailable);
    assert.ok(row(await rows(ORGS[3]![1]), "Opportunity").skipped!.some((s) => s.field === "LeadSource"));
    assert.ok(row(await rows(ORGS[4]![1]), "Contact").unavailable);
    assert.deepEqual(row(await rows(ORGS[6]![1]), "Project__c").fields, []);
    assert.equal(row(await rows(ORGS[7]![1]), "Account").fields!.length, 51);
    assert.equal(row(await rows(ORGS[8]![1]), "Account").fields!.length, 101);
  });
});

/** A made-up org for the step alone: each object one countable field (or `fields`), described by the step itself. */
function fakeStep(objects: Array<{ name: string; count: number; fields?: number }>, options: { refuse?: (nth: number) => boolean; budget?: ApiBudget; fail?: (nth: number, reads: CompositeRead[]) => Error | null; failBatch?: (qs: string[]) => Error | null } = {}) {
  const budget = options.budget ?? new ApiBudget({ stopAtShare: 1 });
  if (!options.budget) budget.observe(0, 10_000_000);
  const log = { composite: [] as CompositeRead[][], refused: 0, describes: [] as string[], batches: [] as string[][], tries: 0 };
  const fieldsOf = (name: string) => Array.from({ length: objects.find((o) => o.name === name)!.fields ?? 1 }, (_, i) => ({ name: `F${i}__c`, type: "string", calculated: false, aggregatable: true }));
  const answer = (soql: string): Record<string, number> => {
    const object = / FROM (\w+)$/.exec(soql)![1]!;
    const n = objects.find((o) => o.name === object)!.count;
    const record: Record<string, number> = { n };
    for (const [, , alias] of soql.matchAll(/COUNT\(([A-Za-z0-9_]+)\) (f\d+)/g)) record[alias!] = Math.floor(n / 2);
    return record;
  };
  // As the client's #send does: the budget asked, then charged, once a call.
  const send = (): void => {
    budget.assertCanSpend();
    budget.recordCall();
  };
  const client = {
    budget,
    recordCounts: async () => objects.map(({ name, count }) => ({ name, count })),
    describe: async (name: string) => {
      send();
      log.describes.push(name);
      return { fields: fieldsOf(name) };
    },
    queryBatch: async (qs: string[]) => {
      send();
      log.batches.push(qs);
      const failed = options.failBatch?.(qs);
      if (failed) throw failed;
      return qs.map((q) => ({ ok: true, result: { records: [answer(q)], totalSize: 1, truncated: false } }));
    },
    compositeRead: async (reads: CompositeRead[]): Promise<Map<string, CompositeAnswer>> => {
      log.tries++;
      if (options.refuse?.(log.tries)) {
        send();
        log.refused++;
        throw new SalesforceError(405, "METHOD_NOT_ALLOWED", "Made up for a test.");
      }
      send();
      const failed = options.fail?.(log.tries, reads);
      log.composite.push(reads);
      if (failed) throw failed;
      // What the allowlist would refuse never reaches here: checked against the real one.
      authorise({ method: "POST", path: "/services/data/v66.0/composite", body: JSON.stringify({ allOrNone: false, compositeRequest: reads.map((r) => ({ method: "GET", url: r.query !== undefined ? `/services/data/v66.0/query?q=${encodeURIComponent(r.query)}` : `/services/data/v66.0/sobjects/${r.describe}/describe`, referenceId: r.referenceId })) }) });
      return new Map(reads.map((r) => [r.referenceId, { ok: true, body: r.query !== undefined ? { records: [answer(r.query)], totalSize: 1 } : { fields: fieldsOf(r.describe!) } }]));
    },
  };
  const kept = new Map<string, unknown[]>();
  const ctx = {
    client,
    connectedUser: CONNECTED_USER,
    get: (e: { id: string }) => {
      if (e.id === "record-type-use") return { access: { status: "ok", viewAllData: true, viewAllRecords: [] } };
      throw new Error("not run");
    },
    partial: { read: (k: string) => kept.get(k) ?? [], append: (k: string, r: unknown[]) => void kept.set(k, [...(kept.get(k) ?? []), ...r]), clear: () => {} },
  };
  return { ctx, log, budget, kept, go: () => fillRatesExtractor.run(ctx as never) };
}

/** N objects: the core four, then made-up ones, most records first. */
const objectsOf = (n: number, fields: (i: number) => number = () => 1) =>
  Array.from({ length: n }, (_, i) => ({ name: i < 4 ? ["Account", "Contact", "Lead", "Opportunity"][i]! : `Made_Up_${String(i).padStart(3, "0")}__c`, count: 10_000 - i, fields: fields(i) }));

describe("what N objects cost (DECISIONS.md 908)", () => {
  // Each object one count and its own describe: the old route paid a call a describe and a call a count, in
  // N describes and ceil(N/5) batches; the new pays one call to start the describes, then one a five counts.
  const table: Array<[number, number, number, number]> = [
    // objects, new calls, old calls charged, old HTTP calls
    [4, 2, 8, 5],
    [5, 2, 10, 6],
    [6, 3, 12, 8],
    [25, 6, 50, 30],
    [90, 19, 180, 108],
    [300, 61, 600, 360],
  ];
  for (const [n, calls, oldCharged, oldHttp] of table) {
    test(`${n} objects: ${calls} calls, from ${oldCharged} charged (${oldHttp} sent)`, async () => {
      const now = fakeStep(objectsOf(n));
      const out = await now.go();
      assert.ok(out.status === "ok" && out.data.objects.every((o) => "fields" in o));
      assert.equal(now.budget.callsMade, calls);
      assert.equal(now.log.composite.length, calls);
      assert.equal(calls, Math.ceil(n / 5) + 1, "the formula");
      const before = fakeStep(objectsOf(n), { refuse: () => true });
      const old = await before.go();
      assert.equal(JSON.stringify(old), JSON.stringify(out));
      // The one refused call is charged too, as any call that went out is.
      assert.equal(before.budget.callsMade - before.log.refused, oldCharged);
      assert.equal(before.log.describes.length + before.log.batches.length, oldHttp);
    });
  }

  test("never more than 5 counts or 25 reads in a call, at any size or shape", async () => {
    // Field counts from 1 to 260 (1 to 6 queries an object), some objects big.
    for (let n = 4; n <= 64; n += 3) {
      const objects = objectsOf(n, (i) => 1 + ((i * 37 + n) % 260)).map((o, i) => (i % 11 === 5 ? { ...o, count: FILL_RATE_BIG_OBJECT + 1 + n - i } : o));
      const step = fakeStep(objects);
      const out = await step.go();
      assert.ok(out.status === "ok" && out.data.objects.every((o) => "fields" in o), String(n));
      for (const reads of step.log.composite) {
        assert.ok(reads.length <= COMPOSITE_MAX_SUBREQUESTS && reads.filter((r) => r.query !== undefined).length <= COMPOSITE_MAX_QUERIES, `${n}: ${reads.length}`);
        assert.ok(reads.filter((r) => r.describe !== undefined).length <= FILL_RATE_DESCRIBES);
        // A big object's counts go alone: no other object's count and no describe beside them.
        const counted = new Set(reads.filter((r) => r.query !== undefined).map((r) => / FROM (\w+)$/.exec(r.query!)![1]!));
        if ([...counted].some((o) => objects.find((x) => x.name === o)!.count > FILL_RATE_BIG_OBJECT)) assert.ok(counted.size === 1 && reads.every((r) => r.query !== undefined), `${n}: a big object shared its call`);
      }
      // Every object counted exactly once, each count asked once.
      const asked = step.log.composite.flat().filter((r) => r.query !== undefined).map((r) => r.query);
      assert.equal(new Set(asked).size, asked.length);
    }
  });

  test("a big object's counts share a call with nothing, not even a describe still needed", async () => {
    // Sixty objects: their describes are still coming in when the two big objects' counts go.
    const objects = objectsOf(60).map((o, i) => (i === 6 || i === 7 ? { ...o, count: FILL_RATE_BIG_OBJECT + 10 - i } : o));
    const step = fakeStep(objects);
    await step.go();
    assert.ok(step.log.composite.length > 3 && step.log.composite.slice(3).some((reads) => reads.some((r) => r.describe !== undefined)), "every describe came before the big objects' counts");
    for (const name of [objects[6]!.name, objects[7]!.name]) {
      const call = step.log.composite.find((reads) => reads.some((r) => r.query?.endsWith(` FROM ${name}`)))!;
      assert.ok(call.every((r) => r.query?.endsWith(` FROM ${name}`)), name);
    }
  });
});

describe("the budget (DECISIONS.md 908)", () => {
  test("a stop part way keeps each finished object, and the next try moves past them, asking no count twice", async () => {
    const budget = new ApiBudget({ stopAtShare: 1, maxCallsPerRun: 4 });
    budget.observe(0, 10_000_000);
    const first = fakeStep(objectsOf(30), { budget });
    await assert.rejects(first.go(), BudgetStopError);
    assert.equal(first.log.composite.length, 4);
    const kept = first.kept.get("inventory-fill-rates") as Array<{ object: string }>;
    // Three calls of counts after the first call's describes: fifteen objects finished and kept.
    assert.equal(kept.length, 15);
    const asked = (log: typeof first.log) => log.composite.flat().filter((r) => r.query !== undefined).map((r) => r.query!);
    const again = fakeStep(objectsOf(30));
    again.kept.set("inventory-fill-rates", kept);
    const out = await again.go();
    assert.ok(!asked(again.log).some((q) => asked(first.log).includes(q)), "a count asked twice");
    assert.equal(asked(first.log).length + asked(again.log).length, 30);
    const whole = await fakeStep(objectsOf(30)).go();
    assert.equal(JSON.stringify(out), JSON.stringify(whole));
  });

  test("a stop between describes coming back and their counts reads those describes again, and gives the same rows", async () => {
    const budget = new ApiBudget({ stopAtShare: 1, maxCallsPerRun: 1 });
    budget.observe(0, 10_000_000);
    const first = fakeStep(objectsOf(8), { budget });
    await assert.rejects(first.go(), BudgetStopError);
    assert.equal(first.log.composite.length, 1);
    assert.equal(first.kept.get("inventory-fill-rates"), undefined);
    const again = fakeStep(objectsOf(8));
    const out = await again.go();
    assert.deepEqual(again.log.composite[0]!.map((r) => r.describe), objectsOf(8).map((o) => o.name));
    assert.equal(JSON.stringify(out), JSON.stringify(await fakeStep(objectsOf(8)).go()));
  });

  test("a whole run, resumed from a part-done step the route before 908 left, gives the same rows as a whole run", async () => {
    const whole = await run(new Org());
    const before = whole.run.steps.slice(0, whole.run.steps.findIndex((s) => s.id === fillRatesExtractor.id)).reduce((n, s) => n + s.calls, 0);
    // On the old route the step makes seven describes and nine counts; an automatic run stops at a tenth of the
    // limit, here part way, with Account and Contact counted and kept.
    const outDir = tempDir();
    const old = oldRoute({ dailyLimit: (before + 1 + 12) * 10, used: 0 });
    const first = await run(old, { outDir, reviewMode: "automatic" });
    assert.equal(first.run.steps.find((s) => s.id === fillRatesExtractor.id)!.status, "pending");
    const partial = readFileSync(join(first.dir, "checkpoints", `${fillRatesExtractor.id}.partial.jsonl`), "utf8").trim().split("\n");
    assert.deepEqual(partial.map((l) => (JSON.parse(l) as { object: string }).object), ["Account", "Contact"]);
    const again = new Org();
    const resumed = await run(again, { outDir, reviewMode: "automatic", resume: first.run.id });
    assert.ok(again.requests.some(isComposite), "the resumed step used the Composite call");
    const done = new Set(partial.map((l) => (JSON.parse(l) as { object: string }).object));
    assert.ok(!again.requests.flatMap(countsIn).some((q) => done.has(/ FROM (\w+)$/.exec(q)![1]!)), "an object the old route finished was counted again");
    assert.equal(resumed.run.steps.find((s) => s.id === fillRatesExtractor.id)!.version, 3);
    assert.equal(fillOutput(resumed.dir), fillOutput(whole.dir));
  });
});

describe("when Salesforce refuses the Composite call (DECISIONS.md 908)", () => {
  for (const status of [400, 403, 404, 405]) {
    test(`refused with ${status} on the first call: the old route for all of it, every fill rate there, noted once`, async () => {
      const code = status === 403 ? "INSUFFICIENT_ACCESS" : status === 405 ? "METHOD_NOT_ALLOWED" : status === 404 ? "NOT_FOUND" : "INVALID_OPERATION";
      const org = new Org({ refuse: () => errorResponse(status, code) });
      const out = logged();
      const result = await run(org, { log: out.log });
      assert.equal(org.composites, 1, "the Composite call was tried again after a refusal");
      assert.equal(fillOutput(result.dir), fillOutput((await run(new Org())).dir));
      // Our log alone, once, in these words: no refused read, nothing lost, nothing a customer reads.
      assert.deepEqual(out.route(), [refusedLine(code, status)]);
      assert.deepEqual(result.run.readsRefused ?? [], await refusedOnACleanRun());
      assert.doesNotMatch(inventoryText(result.dir), /Composite/);
    });
  }

  test("refused part way: the chunk refused and the rest by the old route, every fill rate there, noted once", async () => {
    // Call 1 brings back the seven describes, call 2 (Account's and Contact's counts) is answered, call 3 refused.
    const org = new Org({ refuse: (nth) => (nth >= 3 ? errorResponse(405, "METHOD_NOT_ALLOWED") : null) });
    const out = logged();
    const result = await run(org, { log: out.log });
    assert.equal(org.composites, 3);
    assert.ok(countsIn(org.requests.filter(isComposite)[1]!).length > 0, "the second call held counts");
    assert.ok(org.requests.some((r) => r.url.endsWith("/composite/batch")));
    assert.equal(fillOutput(result.dir), fillOutput((await run(new Org())).dir));
    assert.deepEqual(out.route(), [refusedLine("METHOD_NOT_ALLOWED", 405)]);
    const kept = Run.parse(JSON.parse(readFileSync(join(result.dir, "run.json"), "utf8")));
    assert.deepEqual(kept.readsRefused ?? [], await refusedOnACleanRun());
  });

  test("the old route's counts are charged as before: one a count", async () => {
    const step = fakeStep(objectsOf(7), { refuse: () => true });
    await step.go();
    assert.equal(step.budget.callsMade, 1 + 7 + 7);
  });
});

describe("a whole call that fails (DECISIONS.md 908)", () => {
  const timeout = () => new DOMException("The operation was aborted due to timeout", "TimeoutError");

  const queriesOf = (reads: CompositeRead[]) => reads.filter((r) => r.query !== undefined).map((r) => r.query);
  const describesOf = (reads: CompositeRead[]) => reads.filter((r) => r.describe !== undefined).map((r) => r.describe);

  test("a call of counts and describes timing out costs nothing: the describes are asked again with no counts, then the counts alone", async () => {
    // Call 1 has only describes and comes back; call 2 holds Account to Made_Up_004's counts and the next describes, and
    // times out. Sixty objects, so describes are still wanted when the counts go again.
    const step = fakeStep(objectsOf(60), { fail: (nth) => (nth === 2 ? timeout() : null) });
    const out = await step.go();
    assert.equal(JSON.stringify(out), JSON.stringify(await fakeStep(objectsOf(60)).go()));
    assert.ok(describesOf(step.log.composite[4]!).length > 0, "no describe was still wanted after the counts went again");
    const [, second, third, fourth] = step.log.composite;
    assert.ok(queriesOf(second!).length > 0 && describesOf(second!).length > 0);
    assert.deepEqual([queriesOf(third!), describesOf(third!)], [[], describesOf(second!)], "the describes weren't asked again on their own");
    assert.deepEqual([queriesOf(fourth!), describesOf(fourth!)], [queriesOf(second!), []], "the counts weren't asked again on their own");
  });

  test("a call of counts alone timing out sends those counts by the older route's batch, charged as it charges", async () => {
    const lead = (qs: Array<string | undefined>) => qs.some((q) => q?.endsWith(" FROM Lead"));
    const step = fakeStep(objectsOf(30), { fail: (_nth, reads) => (lead(reads.map((r) => r.query)) ? timeout() : null) });
    const out = await step.go();
    assert.equal(JSON.stringify(out), JSON.stringify(await fakeStep(objectsOf(30)).go()));
    assert.equal(step.log.batches.length, 1);
    assert.ok(lead(step.log.batches[0]!));
    // Every Composite call once, and the batch a call a count.
    assert.equal(step.budget.callsMade, step.log.composite.length + step.log.batches[0]!.length);
    assert.equal(step.log.describes.length, 0, "a describe was read alone");
  });

  test("and if that batch times out too, only its objects are too slow, as on the older route", async () => {
    const lead = (qs: Array<string | undefined>) => qs.some((q) => q?.endsWith(" FROM Lead"));
    const step = fakeStep(objectsOf(30), { fail: (_nth, reads) => (lead(reads.map((r) => r.query)) ? timeout() : null), failBatch: (qs) => (lead(qs) ? timeout() : null) });
    const out = await step.go();
    assert.ok(out.status === "ok");
    const slow = out.data.objects.filter((o) => "unavailable" in o).map((o) => [o.object, (o as { unavailable: string }).unavailable]);
    assert.deepEqual(slow, objectsOf(5).map((o) => [o.name, COUNT_TOO_SLOW]));
  });

  test("timeouts with answers between them are never three in a row: the route is kept", async () => {
    const lines: string[] = [];
    const step = fakeStep(objectsOf(60), { fail: (nth) => (nth % 2 === 0 && nth <= 12 ? timeout() : null) });
    const out = await withStepLog((l) => void lines.push(l), () => step.go());
    assert.equal(JSON.stringify(out), JSON.stringify(await fakeStep(objectsOf(60)).go()));
    assert.deepEqual(lines, [], "the route was given up");
  });

  test("three calls timing out in a row: the route is no use, the rest goes the older way, noted once", async () => {
    const lines: string[] = [];
    const step = fakeStep(objectsOf(30), { fail: (nth) => (nth >= 2 ? timeout() : null) });
    const out = await withStepLog((l) => void lines.push(l), () => step.go());
    assert.equal(JSON.stringify(out), JSON.stringify(await fakeStep(objectsOf(30)).go()));
    assert.equal(step.log.composite.length, 4);
    assert.deepEqual(lines, ["Salesforce's Composite call failed (TimeoutError), so the fill rates were read the older way."]);
  });

  test("a describe in two calls that fail is read by a direct GET, and the rows are whole", async () => {
    const step = fakeStep(objectsOf(8), { fail: (nth) => (nth <= 2 ? timeout() : null) });
    const out = await step.go();
    assert.equal(JSON.stringify(out), JSON.stringify(await fakeStep(objectsOf(8)).go()));
    assert.deepEqual(describesOf(step.log.composite[1]!), describesOf(step.log.composite[0]!));
    assert.deepEqual(step.log.describes, objectsOf(8).map((o) => o.name));
  });

  test("on a whole run: the first call timing out has its describes asked again, the first counts (alone) timing out go by the older route's batch, and every row is there", async () => {
    let counted = false;
    const org = new Org({ refuse: (nth, r) => (nth === 1 || (!counted && countsIn(r).length > 0 && (counted = true)) ? timeout() : null) });
    const result = await run(org);
    const rows = (JSON.parse(inventoryText(result.dir)) as { fillRates: { rows: Array<{ object: string; unavailable?: string }> } }).fillRates.rows;
    assert.ok(!rows.some((r) => r.unavailable === COUNT_TOO_SLOW));
    assert.equal(fillOutput(result.dir), fillOutput((await run(new Org())).dir));
    assert.ok(org.requests.some((r) => r.url.endsWith("/composite/batch") && /FROM%20Account/.test(r.body ?? "")), "Account's counts didn't go by the older route's batch");
    const [first, second] = org.requests.filter(isComposite).map(subrequestsOf);
    assert.deepEqual(second!.map((s) => s.url), first!.map((s) => s.url), "the describes weren't asked again");
    assert.ok(!("unavailable" in rows.find((r) => r.object === "Invoice__c")!));
    assert.equal(result.run.steps.find((s) => s.id === fillRatesExtractor.id)!.status, "done");
  });
});

describe("an answer Salesforce gave wrongly (DECISIONS.md 908)", () => {
  /** The first Composite call's answer, made wrong. */
  const mangled = (wrong: (items: Array<Record<string, unknown>>) => unknown) =>
    new (class extends Org {
      done = false;
      override async send(request: TransportRequest): Promise<TransportResponse> {
        const res = await super.send(request);
        if (!isComposite(request) || this.done || countsIn(request).length === 0) return res;
        this.done = true;
        return { ...res, text: JSON.stringify(wrong((JSON.parse(res.text) as { compositeResponse: Array<Record<string, unknown>> }).compositeResponse)) };
      }
    })();
  const shapes: Array<[string, (items: Array<Record<string, unknown>>) => unknown]> = [
    ["missing", () => ({})],
    ["short", (items) => ({ compositeResponse: items.slice(1) })],
    ["an unknown referenceId", (items) => ({ compositeResponse: items.map((it, i) => (i === 0 ? { ...it, referenceId: "made_up" } : it)) })],
    ["a duplicated referenceId", (items) => ({ compositeResponse: items.map((it) => ({ ...it, referenceId: items[0]!.referenceId })) })],
  ];
  for (const [name, wrong] of shapes) {
    for (const last of [false, true]) {
      test(`${name}${last ? ", on the last delivery" : ""}: the route is no use, so that call's reads and the rest go the old way, every fill rate there, noted once`, async () => {
        const out = logged();
        const result = await run(mangled(wrong), { log: out.log, lastDelivery: last });
        assert.equal(result.run.steps.find((s) => s.id === STEP)!.status, "done");
        assert.equal(fillOutput(result.dir), fillOutput((await run(new Org())).dir));
        assert.deepEqual(out.route(), [unreadLine(200)]);
        assert.deepEqual(result.run.readsRefused ?? [], await refusedOnACleanRun());
      });
    }
  }

  test("a call of describes alone answered wrongly: the old route from there, the rows whole, noted once", async () => {
    const describesOnly = () =>
      new (class extends Org {
        done = false;
        override async send(request: TransportRequest): Promise<TransportResponse> {
          const res = await super.send(request);
          if (!isComposite(request) || this.done) return res;
          this.done = true;
          assert.equal(countsIn(request).length, 0);
          return { ...res, text: "{}" };
        }
      })();
    for (const last of [false, true]) {
      const out = logged();
      const result = await run(describesOnly(), { log: out.log, lastDelivery: last });
      assert.equal(fillOutput(result.dir), fillOutput((await run(new Org())).dir));
      assert.deepEqual(out.route(), [unreadLine(200)]);
      assert.deepEqual(result.run.readsRefused ?? [], await refusedOnACleanRun());
    }
  });

  test("the daily limit inside a subrequest stops the run where it can be resumed", async () => {
    const org = new (class extends Org {
      override async send(request: TransportRequest): Promise<TransportResponse> {
        const res = await super.send(request);
        if (!isComposite(request)) return res;
        const body = JSON.parse(res.text) as { compositeResponse: Array<Record<string, unknown>> };
        body.compositeResponse[0] = { ...body.compositeResponse[0], httpStatusCode: 403, body: [{ errorCode: "REQUEST_LIMIT_EXCEEDED", message: "TotalRequests Limit exceeded." }] };
        return { ...res, text: JSON.stringify(body) };
      }
    })();
    const result = await run(org);
    assert.equal(result.run.status, "stopped_budget");
    assert.equal(result.run.steps.find((s) => s.id === fillRatesExtractor.id)!.status, "pending");
  });
});

describe("the read-only boundary on the new route (DECISIONS.md 908)", () => {
  test("every request the step sends passes the allowlist, every Composite subrequest is a GET to a query or a describe, and none is Tooling", async () => {
    const org = new Org();
    await run(org);
    const calls = org.requests.filter(isComposite);
    assert.ok(calls.length > 0);
    for (const r of org.requests) {
      const url = new URL(r.url);
      authorise({ method: r.method, path: `${url.pathname}${url.search}`, headers: r.headers, ...(r.body === undefined ? {} : { body: r.body }) });
    }
    for (const sub of calls.flatMap(subrequestsOf)) {
      assert.equal(sub.method, "GET");
      assert.match(sub.url, /^\/services\/data\/v\d+\.\d\/(query\?q=|sobjects\/[A-Za-z0-9_]+\/describe$)/);
    }
    assert.ok(calls.every((r) => (JSON.parse(r.body!) as { allOrNone: unknown }).allOrNone === false));
  });

  test("the simulator refuses a Composite subrequest that isn't a GET", async () => {
    const sim = new Simulator();
    const res = await sim.send({ method: "POST", url: "https://synthetic.example.com/services/data/v66.0/composite", headers: {}, body: JSON.stringify({ compositeRequest: [{ method: "PATCH", url: "/services/data/v66.0/sobjects/Account/001000000000001AAA", referenceId: "r0" }] }) });
    assert.equal(res.status, 400);
  });
});

/**
 * An org of made-up objects Bulk_000__c onwards, each described for real, whose answers either route gets alike:
 * `slow` objects' counts time out whatever call holds them, a call holding more than `maxDescribes` describes
 * times out, a `flaky` object's describe answers 503 once, the `malformed` nth Composite call answers in a shape
 * we don't read, and `oldRoute` refuses every Composite call as an org without it would.
 */
type BulkOptions = { k: number; slow?: (i: number) => boolean; maxDescribes?: number; flaky?: number[]; flakyAs?: [number, string]; malformed?: number; oldRoute?: boolean; failing?: Failing };
/** Every Composite call from the `from`th answering `status` whole, with Salesforce's `code` or no body at all. */
type Failing = { from: number; status: number; code?: string };
const failingAnswer = (f: Failing): TransportResponse => (f.code ? errorResponse(f.status, f.code) : { status: f.status, header: () => null, text: "" });
class Bulk extends Simulator {
  readonly o: BulkOptions;
  composites = 0;
  readonly direct: string[] = [];
  readonly #flakySeen = new Set<number>();
  constructor(o: BulkOptions) {
    super({ records: { ...SYNTHETIC_RECORDS, recordCounts: [...Array.from({ length: o.k }, (_, i) => ({ name: Bulk.name_(i), count: 1000 + i })), { name: "Account", count: 500 }] } });
    this.o = o;
  }
  static name_(i: number): string {
    return `Bulk_${String(i).padStart(3, "0")}__c`;
  }
  #json(status: number, body: unknown): TransportResponse {
    return { status, header: () => null, text: JSON.stringify(body) };
  }
  #answer(url: URL): TransportResponse | null {
    const described = /\/sobjects\/Bulk_(\d+)__c\/describe$/.exec(url.pathname);
    if (described) {
      const i = Number(described[1]);
      if (this.o.flaky?.includes(i) && !this.#flakySeen.has(i)) {
        this.#flakySeen.add(i);
        const [status, errorCode] = this.o.flakyAs ?? [503, "SERVER_UNAVAILABLE"];
        return this.#json(status, [{ errorCode, message: "Made up for a test." }]);
      }
      const fields = Array.from({ length: 1 + ((i * 37) % 130) }, (_, f) => ({ name: `F${f}__c`, type: "string", calculated: f % 9 === 8, aggregatable: f % 11 !== 10 }));
      return this.#json(200, { name: Bulk.name_(i), fields: [{ name: "Id", type: "id", calculated: false, aggregatable: true }, ...fields] });
    }
    const q = url.searchParams.get("q");
    const counted = q && url.pathname.endsWith("/query") ? / FROM Bulk_(\d+)__c$/.exec(q) : null;
    if (!counted) return null;
    const i = Number(counted[1]);
    const record: Record<string, number> = {};
    for (const [, field, alias] of q!.matchAll(/COUNT\((\w+)\) (\w+)/g)) record[alias!] = field === "Id" ? 1000 + i : (i * 13 + Number(/\d+/.exec(field!)?.[0] ?? 0) * 7) % (1001 + i);
    return this.#json(200, { totalSize: 1, done: true, records: [record] });
  }
  #slow(queries: string[]): boolean {
    return queries.some((q) => {
      const m = / FROM Bulk_(\d+)__c$/.exec(q);
      return m !== null && this.o.slow?.(Number(m[1])) === true;
    });
  }
  override async send(request: TransportRequest): Promise<TransportResponse> {
    const url = new URL(request.url);
    if (isComposite(request)) {
      this.requests.push(request);
      const nth = ++this.composites;
      if (this.o.oldRoute) return errorResponse(404, "NOT_FOUND");
      if (this.o.failing && nth >= this.o.failing.from) return failingAnswer(this.o.failing);
      const subs = subrequestsOf(request);
      if (this.#slow(countsIn(request))) throw new DOMException("The operation was aborted due to timeout", "TimeoutError");
      if (this.o.maxDescribes !== undefined && subs.filter((s) => s.url.endsWith("/describe")).length > this.o.maxDescribes) throw new DOMException("The operation was aborted due to timeout", "TimeoutError");
      if (this.o.malformed === nth) return this.#json(200, { compositeResponse: [] });
      const answers = [];
      for (const s of subs) {
        const at = new URL(url.origin + s.url);
        const r = this.#answer(at) ?? (await super.send({ method: "GET", url: at.toString(), headers: request.headers }));
        answers.push({ body: JSON.parse(r.text) as unknown, httpHeaders: {}, httpStatusCode: r.status, referenceId: s.referenceId });
      }
      return this.#json(200, { compositeResponse: answers });
    }
    if (request.method === "POST" && url.pathname.endsWith("/composite/batch")) {
      const subs = (JSON.parse(request.body!) as { batchRequests: Array<{ url: string }> }).batchRequests;
      const queries = subs.map((s) => new URLSearchParams(s.url.split("?")[1]).get("q") ?? "");
      if (!queries.some((q) => / FROM Bulk_\d+__c$/.test(q))) return super.send(request);
      this.requests.push(request);
      if (this.#slow(queries)) throw new DOMException("The operation was aborted due to timeout", "TimeoutError");
      const results = [];
      for (const s of subs) {
        const at = new URL(`${url.origin}/services/data/${s.url}`);
        const r = this.#answer(at) ?? (await super.send({ method: "GET", url: at.toString(), headers: request.headers }));
        results.push({ statusCode: r.status, result: JSON.parse(r.text) as unknown });
      }
      return this.#json(200, { hasErrors: false, results });
    }
    if (request.method === "GET") {
      const r = this.#answer(url);
      if (r) {
        this.requests.push(request);
        if (url.pathname.endsWith("/describe")) this.direct.push(url.pathname.split("/").at(-2)!);
        return r;
      }
    }
    return super.send(request);
  }
}

describe("never fewer fill rates than the old route for the same answers (DECISIONS.md 908)", () => {
  /** Both routes over the same org: the rows must be byte for byte the same, and the new route must be what ran. */
  const both = async (o: BulkOptions, extra: Partial<RunOptions> = {}) => {
    const now = new Bulk(o);
    const out = logged();
    const a = await run(now, { log: out.log, ...extra });
    const b = await run(new Bulk({ ...o, oldRoute: true }), extra);
    assert.ok(now.composites > 1, "the new route didn't run");
    assert.equal(fillOutput(a.dir), fillOutput(b.dir));
    return { now, result: a, out };
  };
  const slowSet = (seed: number): Set<number> => {
    const set = new Set<number>();
    let x = seed * 7919;
    for (let j = 0; j < 12; j++) {
      x = (x * 1103515245 + 12345) % 2147483648;
      set.add(x % 60);
    }
    return set;
  };

  test("slow counts, forty sets over sixty objects (seed 18 among them): the same rows as the old route", async () => {
    assert.deepEqual([...slowSet(18)].sort((p, q) => p - q).length > 0, true);
    for (let seed = 1; seed <= 40; seed++) {
      const slow = slowSet(seed);
      const { result } = await both({ k: 60, slow: (i) => slow.has(i) });
      const rows = (JSON.parse(inventoryText(result.dir)) as { fillRates: { rows: Array<{ object: string; unavailable?: string }> } }).fillRates.rows;
      // The slow objects, and only they, are too slow: the set is never empty and never everything.
      assert.deepEqual(rows.filter((r) => r.unavailable === COUNT_TOO_SLOW).length > 0 && rows.some((r) => !r.unavailable), true, String(seed));
    }
  });

  test("any call holding more than 15 describes times out: the same rows as the old route, every one measured", async () => {
    const { result } = await both({ k: 120, maxDescribes: 15 });
    const rows = (JSON.parse(inventoryText(result.dir)) as { fillRates: { rows: Array<{ object: string; unavailable?: string }> } }).fillRates.rows;
    assert.ok(rows.length > 120 && rows.every((r) => !r.unavailable));
  });

  for (const [last, status, code] of [[false, 503, "SERVER_UNAVAILABLE"], [true, 503, "SERVER_UNAVAILABLE"], [false, 500, "UNKNOWN_EXCEPTION"], [true, 500, "UNKNOWN_EXCEPTION"]] as const) {
    test(`a describe subrequest answering ${status} once, then 200${last ? ", on the last delivery" : ""}: read again alone, every fill rate measured, nothing refused`, async () => {
      const { now, result } = await both({ k: 40, flaky: [10], flakyAs: [status, code] }, { lastDelivery: last });
      assert.deepEqual(now.direct, [Bulk.name_(10)], "the describe wasn't read again alone");
      assert.equal(result.run.steps.find((s) => s.id === STEP)!.status, "done");
      assert.deepEqual(result.run.readsRefused ?? [], []);
      const rows = (JSON.parse(inventoryText(result.dir)) as { fillRates: { rows: Array<{ unavailable?: string }> } }).fillRates.rows;
      assert.ok(rows.every((r) => !r.unavailable));
    });
  }

  for (const last of [false, true]) {
    test(`the second call answered in a shape we don't read${last ? ", on the last delivery" : ""}: the old route from there, the same rows, noted once`, async () => {
      const { now, result, out } = await both({ k: 40, malformed: 2 }, { lastDelivery: last });
      assert.equal(now.composites, 2);
      assert.deepEqual(out.route(), [unreadLine(200)]);
      assert.deepEqual(result.run.readsRefused ?? [], []);
    });
  }
});

describe("a Composite call that keeps failing (DECISIONS.md 908)", () => {
  const failedLine = (code: string, status: number) => `  ${STEP}: Salesforce's Composite call failed (${code}, HTTP ${status}), so the fill rates were read the older way.`;
  const cases: Array<[string, number, string | undefined, string]> = [
    ["503 SERVER_UNAVAILABLE", 503, "SERVER_UNAVAILABLE", "SERVER_UNAVAILABLE"],
    ["500 UNKNOWN_EXCEPTION", 500, "UNKNOWN_EXCEPTION", "UNKNOWN_EXCEPTION"],
    ["502 with no code", 502, undefined, "HTTP_502"],
    ["429, after the client's retries", 429, "TOO_MANY_REQUESTS", "TOO_MANY_REQUESTS"],
  ];
  for (const [name, status, code, shown] of cases) {
    for (const from of [1, 3]) {
      for (const last of [false, true]) {
        const when = `${from === 1 ? "from the first call" : "from the third call"}${last ? ", on the last delivery" : ""}`;
        test(`${name} ${when}, the 40-object org: the older route's rows, step done, its refusals, noted once`, async () => {
          const failing = { from, status, ...(code ? { code } : {}) };
          const now = new Bulk({ k: 40, failing });
          const out = logged();
          const a = await run(now, { log: out.log, lastDelivery: last });
          const b = await run(new Bulk({ k: 40, oldRoute: true }), { lastDelivery: last });
          assert.equal(fillOutput(a.dir), fillOutput(b.dir));
          assert.equal(a.run.steps.find((s) => s.id === STEP)!.status, "done");
          assert.deepEqual(a.run.readsRefused ?? [], b.run.readsRefused ?? []);
          assert.deepEqual(out.route(), [failedLine(shown, status)]);
          // The failing call sent once and again by the client's own retries, then never again.
          assert.equal(now.composites, from + SF_DEFAULTS.maxRetries, "the Composite call was tried again after it failed");
        });
        test(`${name} ${when}, the synthetic org: the older route's rows, step done, its refusals, noted once`, async () => {
          const f = { from, status, ...(code ? { code } : {}) };
          const now = new Org({ refuse: (nth) => (nth >= from ? failingAnswer(f) : null) });
          const out = logged();
          const a = await run(now, { log: out.log, lastDelivery: last });
          const b = await run(oldRoute(), { lastDelivery: last });
          assert.equal(fillOutput(a.dir), fillOutput(b.dir));
          assert.equal(a.run.steps.find((s) => s.id === STEP)!.status, "done");
          assert.deepEqual(a.run.readsRefused ?? [], b.run.readsRefused ?? []);
          assert.deepEqual(out.route(), [failedLine(shown, status)]);
        });
      }
    }
  }

  test("a session Salesforce no longer accepts stops the step as any read would: never the older way", async () => {
    const out = logged();
    const a = await run(new Org({ refuse: () => errorResponse(401, "INVALID_SESSION_ID") }), { log: out.log });
    const step = a.run.steps.find((s) => s.id === STEP)!;
    assert.deepEqual([step.status, step.error], ["failed", "Salesforce no longer accepts the connection."]);
    assert.deepEqual(out.route(), []);
  });

  test("a call that never answers at all (no HTTP status): the older way, noted once without a status", async () => {
    const out = logged();
    const a = await run(new Org({ refuse: () => new TypeError("fetch failed") }), { log: out.log });
    assert.equal(fillOutput(a.dir), fillOutput((await run(oldRoute())).dir));
    assert.deepEqual(out.route(), [`  ${STEP}: Salesforce's Composite call failed (TypeError), so the fill rates were read the older way.`]);
  });
});

describe("the loop's bound (DECISIONS.md 908)", () => {
  test("past the bound, what is left goes the older way, the rows whole, noted once", async () => {
    const saved = { ...FILL_RATE_LOOP };
    // Two calls allowed: the describes, then one of counts; the rest by the older route.
    Object.assign(FILL_RATE_LOOP, { perRead: 0, spare: 2 });
    try {
      const lines: string[] = [];
      const step = fakeStep(objectsOf(30));
      const out = await withStepLog((l) => void lines.push(l), () => step.go());
      assert.equal(JSON.stringify(out), JSON.stringify(await fakeStep(objectsOf(30)).go()));
      assert.equal(step.log.composite.length, 2);
      assert.ok(step.log.batches.length > 0);
      assert.deepEqual(lines, ["Salesforce's Composite call failed (LOOP_GUARD), so the fill rates were read the older way."]);
    } finally {
      Object.assign(FILL_RATE_LOOP, saved);
    }
  });

  test("the bound counts the calls of counts, not only the objects: wide objects stay inside one call a read", async () => {
    const saved = { ...FILL_RATE_LOOP };
    Object.assign(FILL_RATE_LOOP, { perRead: 1, spare: 1 });
    try {
      const lines: string[] = [];
      // Four objects of 260 fields: more calls of counts than objects.
      const step = fakeStep(objectsOf(4, () => 260));
      await withStepLog((l) => void lines.push(l), () => step.go());
      assert.ok(step.log.composite.length > 4 + 1, String(step.log.composite.length));
      assert.deepEqual(lines, []);
    } finally {
      Object.assign(FILL_RATE_LOOP, saved);
    }
  });

  test("the bound is never reached on an ordinary run, however the calls go", async () => {
    const lines: string[] = [];
    for (const fail of [() => null, (nth: number) => (nth % 2 === 0 ? new DOMException("The operation was aborted due to timeout", "TimeoutError") : null)]) {
      await withStepLog((l) => void lines.push(l), () => fakeStep(objectsOf(90, (i) => 1 + ((i * 37) % 260))).go());
      await withStepLog((l) => void lines.push(l), () => fakeStep(objectsOf(90, (i) => 1 + ((i * 37) % 260)), { fail }).go());
    }
    assert.ok(!lines.some((l) => l.includes("LOOP_GUARD")), lines.join("\n"));
  });
});
