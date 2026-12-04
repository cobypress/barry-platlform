import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { ALL_MODULES } from "../../domains/index.ts";
import type { DomainModule } from "../../domains/types.ts";
import { runHealthCheck, type RunOptions } from "../../engine/run.ts";
import { ApiBudget } from "../../salesforce/budget.ts";
import type { TransportRequest, TransportResponse } from "../../salesforce/transport.ts";
import { Inventory } from "../../schemas/inventory.ts";
import { fingerprint } from "../../testing/fingerprint.ts";
import { withCompositeRead } from "../../testing/composite-fake.ts";
import { tempDir } from "../../testing/harness.ts";
import { loadCalibration, syntheticProvider } from "../../testing/replay.ts";
import { Simulator, SYNTHETIC_RECORDS, type SimulatorOptions } from "../../testing/simulator.ts";
import { AS_OF, CONNECTED_USER, OAUTH_TOKENS, RECORD_COUNTS, userId } from "../../testing/synthetic-org.ts";
import {
  buildInventory,
  COUNT_TOO_SLOW,
  COUNTS_DISAGREE,
  FILL_RATE_BATCH,
  FILL_RATE_BIG_OBJECT,
  fillRatesExtractor,
  INVENTORY_FILE,
  NOT_SEEN_WHOLE,
  NOT_TOLD_WHO,
  ONLY_OWN_TOKENS,
  packagesExtractor,
} from "../inventory.ts";

// The fix round on the org's inventory (DECISIONS.md 609): it never fails a
// run, counts only what the connected user sees whole, divides each field by
// its own query's records, lists packages by id, says when only the user's own
// tokens are visible, and counts each subrequest against the budget.

const BARE: DomainModule = { id: "configuration", cloud: "sales", label: "Nothing else", extractors: [], rules: [] };
const readInventory = (dir: string): Inventory => Inventory.parse(JSON.parse(readFileSync(join(dir, INVENTORY_FILE), "utf8")));
const run = (transport: Simulator, extra: Partial<RunOptions> = {}) =>
  runHealthCheck({ provider: syntheticProvider, calibration: loadCalibration(), modules: [BARE], outDir: tempDir(), now: new Date(AS_OF), transport, connectedUser: CONNECTED_USER, inventory: true, ...extra });

type Row = { object: string; unavailable?: string; fields?: Array<{ field: string; filled: number; share: number | null }>; records?: number };
const fillRows = (inventory: Inventory): Row[] => {
  assert.ok("rows" in inventory.fillRates, JSON.stringify(inventory.fillRates));
  return inventory.fillRates.rows as Row[];
};
/** The urls a composite batch or a Composite call (DECISIONS.md 908) carries. */
const subrequests = (r: TransportRequest): string[] => {
  const path = new URL(r.url).pathname;
  if (path.endsWith("/composite/batch")) return (JSON.parse(r.body ?? "{}") as { batchRequests: Array<{ url: string }> }).batchRequests.map((b) => b.url);
  if (path.endsWith("/composite")) return (JSON.parse(r.body ?? "{}") as { compositeRequest: Array<{ url: string }> }).compositeRequest.map((c) => c.url);
  return [];
};
const fillCounts = (r: TransportRequest): string[] =>
  subrequests(r)
    .map((u) => new URLSearchParams(u.split("?")[1] ?? "").get("q") ?? "")
    .filter((q) => /^SELECT COUNT\(Id\) n\b/.test(q));
/** Every describe a request makes: the GET itself, or inside a Composite call. */
const describes = (r: TransportRequest): string[] => [new URL(r.url).pathname, ...subrequests(r)].filter((u) => /\/sobjects\/[A-Za-z0-9_]+\/describe$/.test(u));

/**
 * The simulator, with every call holding the first batch's fill-rate counts timing out as fetch's own timeout
 * does: a call of those counts and describes, then the counts alone, then the older route's batch of them
 * (DECISIONS.md 908).
 */
class SlowFirstBatch extends Simulator {
  slowed = 0;
  first: string | undefined;
  override async send(request: TransportRequest): Promise<TransportResponse> {
    const counts = fillCounts(request);
    this.first ??= counts.length ? JSON.stringify(counts) : undefined;
    if (counts.length && JSON.stringify(counts) === this.first) {
      this.slowed++;
      this.requests.push(request);
      throw new DOMException("The operation was aborted due to timeout", "TimeoutError");
    }
    return super.send(request);
  }
}

describe("[1] the inventory never fails a run", () => {
  test("a timeout on the first batch leaves the run's status and every finding as they were, marks those objects unavailable, and a retry doesn't send that batch again", async () => {
    const plain = await runHealthCheck({ provider: syntheticProvider, calibration: loadCalibration(), modules: ALL_MODULES, outDir: tempDir(), now: new Date(AS_OF), transport: new Simulator(), connectedUser: CONNECTED_USER });
    const slow = new SlowFirstBatch();
    const outDir = tempDir();
    const first = await runHealthCheck({ provider: syntheticProvider, calibration: loadCalibration(), modules: ALL_MODULES, outDir, now: new Date(AS_OF), transport: slow, connectedUser: CONNECTED_USER, inventory: true });
    assert.equal(first.run.status, plain.run.status);
    const same = (dir: string) => {
      const { "raw-notes.md": _notes, ...rest } = fingerprint(dir);
      return rest;
    };
    assert.deepEqual(same(first.dir), same(plain.dir));
    const rows = fillRows(readInventory(first.dir));
    // Account's four counts and Contact's one made the first call.
    assert.deepEqual(rows.filter((r) => r.unavailable === COUNT_TOO_SLOW).map((r) => r.object), ["Account", "Contact"]);
    assert.ok(rows.find((r) => r.object === "Lead")?.fields);
    assert.equal(first.run.steps.find((s) => s.id === fillRatesExtractor.id)!.status, "done");

    // Tried with the describes that rode it, then alone, then by the older route's batch, and no more.
    assert.equal(slow.slowed, 3);
    const timedOut = slow.first!;
    const again = new Simulator();
    await runHealthCheck({ provider: syntheticProvider, calibration: loadCalibration(), modules: ALL_MODULES, outDir, now: new Date(AS_OF), transport: again, connectedUser: CONNECTED_USER, inventory: true, resume: first.run.id });
    assert.ok(!again.requests.some((r) => JSON.stringify(fillCounts(r)) === timedOut), "the batch that timed out was sent again");
  });

  test("a step stopped part way keeps the objects whose counts failed, so its next try moves past them", async () => {
    const kept = new Map<string, unknown[]>();
    const sent: string[][] = [];
    const budget = new ApiBudget({ stopAtShare: 1 });
    budget.observe(0, 100_000);
    let calls = 0;
    // Its Composite call answers from these (DECISIONS.md 908): the describes come back, the counts' call times out,
    // and the older route's batch those counts then go by fails too.
    const client = withCompositeRead({
      budget,
      recordCounts: async () => [{ name: "Account", count: 10 }],
      describe: async () => ({ fields: [{ name: "Name", type: "string", calculated: false, aggregatable: true }] }),
      queryBatch: async (qs: string[]) => {
        sent.push(qs);
        if (calls++ === 0) throw new DOMException("The operation was aborted due to timeout", "TimeoutError");
        throw new Error("the network went away");
      },
    });
    const ctx = {
      client,
      get: () => {
        throw new Error("not run");
      },
      connectedUser: CONNECTED_USER,
      partial: { read: (k: string) => kept.get(k) ?? [], append: (k: string, r: unknown[]) => void kept.set(k, [...(kept.get(k) ?? []), ...r]), clear: () => {} },
    };
    // Access is read through the client's query, which this stub doesn't have, so it's given as record-type use's.
    const withAccess = { ...ctx, get: (e: { id: string }) => (e.id === "record-type-use" ? { access: { status: "ok", viewAllData: true, viewAllRecords: [] } } : ctx.get()) };
    const once = await fillRatesExtractor.run(withAccess as never);
    assert.ok(once.status === "ok");
    assert.equal(sent.length, 2);
    await fillRatesExtractor.run(withAccess as never);
    assert.equal(sent.length, 2, "the second try sent the batch again");
    assert.ok((kept.get("inventory-fill-rates") ?? []).length >= 4);
  });

  test("any other error from an inventory step costs only its section on the last delivery: the step is failed with why, and the run goes on", async () => {
    const baseline = await runHealthCheck({ provider: syntheticProvider, calibration: loadCalibration(), modules: [BARE], outDir: tempDir(), now: new Date(AS_OF), transport: new Simulator(), connectedUser: CONNECTED_USER });
    const failing = () => new Simulator({ failQuery: (q) => (/FROM InstalledSubscriberPackage\b/.test(q) && /SubscriberPackageId/.test(q) ? { errorCode: "SERVER_UNAVAILABLE", message: "Something broke" } : null) });
    // Salesforce not answering before the last delivery stops the run, for the queue to read the step again (DECISIONS.md 702).
    await assert.rejects(run(failing()), (err: unknown) => err instanceof Error && /SERVER_UNAVAILABLE/.test(err.message));
    const broken = await run(failing(), { lastDelivery: true });
    assert.equal(broken.run.status, baseline.run.status);
    const step = broken.run.steps.find((s) => s.id === packagesExtractor.id)!;
    assert.equal(step.status, "failed");
    const inventory = readInventory(broken.dir);
    assert.deepEqual(inventory.packages, { unavailable: "This part of the inventory couldn't be read: Salesforce didn't answer as it should, after several tries, so the org may be busy or unavailable." });
    assert.ok("rows" in inventory.connectedApps && "rows" in inventory.fillRates);
  });

  test("an object over the threshold is counted in a call of its own, and no call holds more than five counts", async () => {
    const big = new Simulator({ records: { ...SYNTHETIC_RECORDS, recordCounts: [...RECORD_COUNTS.filter((c) => c.name !== "Invoice__c"), { name: "Invoice__c", count: FILL_RATE_BIG_OBJECT + 1 }] } });
    await run(big, { transport: big });
    const batches = big.requests.map(fillCounts).filter((b) => b.length > 0);
    assert.ok(batches.every((b) => b.length <= FILL_RATE_BATCH));
    const invoice = batches.find((b) => b.some((q) => / FROM Invoice__c$/.test(q)))!;
    assert.ok(invoice.every((q) => / FROM Invoice__c$/.test(q)), "a big object shared its call");
    // Not even a describe rides with a big object's counts (DECISIONS.md 908).
    const call = big.requests.find((r) => fillCounts(r).some((q) => / FROM Invoice__c$/.test(q)))!;
    assert.deepEqual(describes(call), []);
  });
});

describe("[2] only what the connected user sees whole is counted", () => {
  test("a private custom object the user can read but not view all, and Task, are unavailable; what they view all is counted", async () => {
    const sim = new Simulator({
      access: { viewAllData: false, viewAllRecords: ["Account", "Contact", "Lead", "Opportunity", "Project__c"] },
      records: { ...SYNTHETIC_RECORDS, recordCounts: [...RECORD_COUNTS, { name: "Task", count: 30_000 }] },
    });
    const { dir } = await run(sim, { transport: sim });
    const rows = fillRows(readInventory(dir));
    assert.equal(rows.find((r) => r.object === "Invoice__c")!.unavailable, NOT_SEEN_WHOLE);
    assert.equal(rows.find((r) => r.object === "Task")!.unavailable, NOT_SEEN_WHOLE);
    assert.ok(rows.find((r) => r.object === "Project__c")!.fields);
    assert.ok(!sim.requests.flatMap(describes).some((u) => u.includes("/sobjects/Invoice__c/describe") || u.includes("/sobjects/Task/describe")));
    assert.ok(sim.requests.flatMap(describes).some((u) => u.includes("/sobjects/Project__c/describe")));
    assert.ok(!sim.requests.flatMap(fillCounts).some((q) => / FROM (Invoice__c|Task)$/.test(q)));
  });

  test("Task stays unavailable even to a user who views all data", async () => {
    const sim = new Simulator({ records: { ...SYNTHETIC_RECORDS, recordCounts: [...RECORD_COUNTS, { name: "Task", count: 30_000 }] } });
    const { dir } = await run(sim, { transport: sim });
    assert.equal(fillRows(readInventory(dir)).find((r) => r.object === "Task")!.unavailable, NOT_SEEN_WHOLE);
  });

  test("when the record count and the object's own count differ by more than a tenth, neither is printed", async () => {
    // The resource says 20,000 invoices; the user's COUNT(Id) finds 12,000.
    const sim = new Simulator({ records: { ...SYNTHETIC_RECORDS, recordCounts: [...RECORD_COUNTS.filter((c) => c.name !== "Invoice__c"), { name: "Invoice__c", count: 20_000 }] } });
    const { dir } = await run(sim, { transport: sim });
    const invoice = fillRows(readInventory(dir)).find((r) => r.object === "Invoice__c")!;
    assert.deepEqual(invoice, { object: "Invoice__c", unavailable: COUNTS_DISAGREE });
  });

  test("when the user's access can't be read, nothing is counted, and each object says why", async () => {
    const sim = new Simulator({ failQuery: (q) => (/FROM ObjectPermissions\b/.test(q) ? { errorCode: "INSUFFICIENT_ACCESS", message: "No access" } : null) });
    const { dir } = await run(sim, { transport: sim });
    const rows = fillRows(readInventory(dir));
    assert.ok(rows.length > 0 && rows.every((r) => /^We couldn't tell whether the connected user sees every record/.test(r.unavailable ?? "")));
    assert.deepEqual(sim.requests.flatMap(fillCounts), []);
  });
});

/** A stub context for one step, with the access record-type use would give. */
function stubContext(client: Record<string, unknown>) {
  const kept = new Map<string, unknown[]>();
  const budget = new ApiBudget({ stopAtShare: 1 });
  budget.observe(0, 100_000);
  return {
    // The Composite call answered from the fake's own describe and counts (DECISIONS.md 908).
    client: withCompositeRead({ budget, ...client }),
    connectedUser: CONNECTED_USER,
    get: (e: { id: string }) => {
      if (e.id === "record-type-use") return { access: { status: "ok", viewAllData: true, viewAllRecords: [] } };
      throw new Error("not run");
    },
    partial: { read: (k: string) => kept.get(k) ?? [], append: (k: string, r: unknown[]) => void kept.set(k, [...(kept.get(k) ?? []), ...r]), clear: () => {} },
  };
}

describe("[3] each field's share is of its own query's records", () => {
  test("with 60 fields, a field in the second query, which saw 5 more records, is filled in every one of them, and the file parses", async () => {
    const fields = Array.from({ length: 60 }, (_, i) => ({ name: i === 55 ? "Type__c" : `F${i}__c`, type: "string", calculated: false, aggregatable: true }));
    const ctx = stubContext({
      recordCounts: async () => [{ name: "Account", count: 1_000 }],
      describe: async () => ({ fields }),
      queryBatch: async (qs: string[]) =>
        qs.map((q, qi) => {
          const n = 1_000 + qi * 5;
          const record: Record<string, number> = { n };
          for (const [, field, alias] of q.matchAll(/COUNT\(([A-Za-z0-9_]+)\) (f\d+)/g)) record[alias!] = field === "Type__c" ? n : 10;
          return { ok: true, result: { records: [record], totalSize: 1, truncated: false } };
        }),
    });
    const out = await fillRatesExtractor.run(ctx as never);
    const inventory = buildInventory(new Map([[fillRatesExtractor.id, out]]), "complete", new Date(AS_OF));
    assert.ok(Inventory.safeParse(inventory).success);
    const account = fillRows(inventory).find((r) => r.object === "Account")!;
    assert.deepEqual(account.fields!.find((f) => f.field === "Type__c"), { field: "Type__c", filled: 1_005, share: 1 });
    assert.equal(account.fields!.find((f) => f.field === "F0__c")!.share, 0.01);
  });
});

describe("[4] packages are listed by their id", () => {
  test("three packages without a namespace are each listed, and a licence still matches by namespace", async () => {
    const pkg = (id: number, name: string, namespace: string | null) => ({
      SubscriberPackageId: `033${String(id).padStart(12, "0")}AAA`,
      SubscriberPackage: { Name: name, NamespacePrefix: namespace },
      SubscriberPackageVersion: { Name: "v1", MajorVersion: 1, MinorVersion: 0, PatchVersion: 0, BuildNumber: id, IsDeprecated: false, IsManaged: namespace !== null },
    });
    const installed = [pkg(1, "Billing Core", null), pkg(2, "Logging", null), pkg(3, "Trigger Framework", null), pkg(4, "Acme CPQ", "acmecpq")];
    const ctx = stubContext({
      query: async (soql: string) =>
        /InstalledSubscriberPackage/.test(soql)
          ? { records: installed, totalSize: 4, truncated: false }
          : { records: [{ NamespacePrefix: "acmecpq", AllowedLicenses: 20, UsedLicenses: 12, Status: "Active", ExpirationDate: null }], totalSize: 1, truncated: false },
    });
    const out = await packagesExtractor.run(ctx as never);
    const inventory = buildInventory(new Map([[packagesExtractor.id, out]]), "complete", new Date(AS_OF));
    assert.ok("rows" in inventory.packages);
    assert.deepEqual(inventory.packages.rows.map((r) => r.name), ["Billing Core", "Logging", "Trigger Framework", "Acme CPQ"]);
    assert.equal(new Set(inventory.packages.rows.map((r) => r.packageId)).size, 4);
    assert.equal(inventory.packages.rows.find((r) => r.namespace === "acmecpq")!.licence?.used, 12);
    assert.ok(inventory.packages.rows.filter((r) => r.namespace === null).every((r) => r.licence === null));
  });
});

/** The simulator, answering the token read as a user without Manage Users sees it: their own tokens only. */
class OwnTokensOnly extends Simulator {
  readonly own: string;
  constructor(options: SimulatorOptions, own: string) {
    super(options);
    this.own = own;
  }
  override async send(request: TransportRequest): Promise<TransportResponse> {
    if (/FROM OauthToken\b/.test(new URL(request.url).searchParams.get("q") ?? "")) {
      this.requests.push(request);
      const records = OAUTH_TOKENS.map((t) => ({ ...t, UserId: this.own }));
      return { status: 200, header: () => null, text: JSON.stringify({ totalSize: records.length, done: true, records }) };
    }
    return super.send(request);
  }
}

describe("[5] connected apps' use, when the user sees only its own tokens", () => {
  test("is unavailable with why, and the installed apps are still listed", async () => {
    const sim = new OwnTokensOnly({}, CONNECTED_USER.id);
    const { dir } = await run(sim, { transport: sim });
    const apps = readInventory(dir).connectedApps;
    assert.ok("rows" in apps);
    assert.deepEqual(apps.rows.map((a) => [a.name, a.installed, a.users, a.uses, a.lastUsed]), [["Data Loader", true, null, null, null], ["Finance Sync", true, null, null, null]]);
    assert.deepEqual(apps.notes, [`No app's use is shown: ${ONLY_OWN_TOKENS}`]);
  });

  test("tokens of other people are counted as before", async () => {
    const sim = new OwnTokensOnly({}, userId(1));
    const { dir } = await run(sim, { transport: sim });
    const apps = readInventory(dir).connectedApps;
    assert.ok("rows" in apps && apps.rows.some((a) => a.users === 1));
  });

  test("without the connected user's id, the use is unavailable too", async () => {
    const sim = new Simulator();
    const { dir } = await run(sim, { transport: sim, connectedUser: { username: CONNECTED_USER.username } });
    const apps = readInventory(dir).connectedApps;
    assert.ok("notes" in apps);
    assert.deepEqual(apps.notes, [`No app's use is shown: ${NOT_TOLD_WHO}`]);
  });
});

// DECISIONS.md 908 replaces 609 point 6 for this step: Salesforce charges a Composite call once ("The entire
// series of requests counts as a single call toward your API limits"), so the step charges each call one.
describe("[6] each Composite call is one API call in the budget", () => {
  test("the fill-rate step's calls are its Composite calls, one each, whatever they hold", async () => {
    const sim = new Simulator();
    const result = await run(sim, { transport: sim, modules: ALL_MODULES });
    const step = result.run.steps.find((s) => s.id === fillRatesExtractor.id)!;
    const calls = sim.requests.filter((r) => r.method === "POST" && new URL(r.url).pathname.endsWith("/composite"));
    const counts = calls.flatMap(fillCounts).length;
    const described = calls.flatMap(describes).length;
    // The step sends nothing else: no describe alone, no composite batch.
    assert.equal(sim.requests.filter((r) => fillCounts(r).length > 0 || describes(r).some((d) => /(Invoice|Project|Project_Line)__c/.test(d))).length, calls.length);
    // Nine counts and the three custom objects' describes (the core four's are the schema step's, KAN-77), in two calls, charged two.
    assert.deepEqual([counts, described, calls.length], [9, 3, 2]);
    assert.equal(step.calls, calls.length);
  });

  test("the budget is asked for one call before each Composite call, and charged one, never one a read", async () => {
    const asked: number[] = [];
    let charged = 0;
    const budget = new ApiBudget({ stopAtShare: 1 });
    budget.observe(0, 100_000);
    const assertCanSpend = budget.assertCanSpend.bind(budget);
    budget.assertCanSpend = (cost = 1) => {
      asked.push(cost);
      assertCanSpend(cost);
    };
    const recordCall = budget.recordCall.bind(budget);
    budget.recordCall = (n = 1) => {
      charged += n;
      recordCall(n);
    };
    const reads: number[] = [];
    const ctx = {
      ...stubContext({
        recordCounts: async () => Array.from({ length: 12 }, (_, i) => ({ name: `Made_Up_${i}__c`, count: 10 })),
      }),
    };
    // A client that charges each call once, as the real one does in #send.
    ctx.client = {
      ...ctx.client,
      budget,
      compositeRead: async (rs: Array<{ referenceId: string; query?: string; describe?: string }>) => {
        budget.recordCall();
        reads.push(rs.length);
        return new Map(rs.map((r) => [r.referenceId, { ok: true, body: r.query ? { records: [{ n: 10, f0: 5 }], totalSize: 1 } : { fields: [{ name: "Name", type: "string", calculated: false, aggregatable: true }] } }]));
      },
    } as never;
    const out = await fillRatesExtractor.run(ctx as never);
    assert.ok(out.status === "ok");
    // 16 objects (the core four and twelve), each a describe and a count: 32 reads in five calls.
    assert.deepEqual(reads, [16, 5, 5, 5, 1]);
    assert.deepEqual(asked, [1, 1, 1, 1, 1]);
    assert.equal(charged, 5);
  });
});
