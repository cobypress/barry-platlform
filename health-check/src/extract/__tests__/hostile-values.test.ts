import { test } from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { runHealthCheck } from "../../engine/run.ts";
import { SALES_CLOUD_MODULES } from "../../domains/index.ts";
import { refusalSpans } from "../../salesforce/refusal-words.ts";
import { tempDir } from "../../testing/harness.ts";
import { loadCalibration, syntheticProvider } from "../../testing/replay.ts";
import { Simulator } from "../../testing/simulator.ts";
import * as org from "../../testing/synthetic-org.ts";
import { SalesforceClient, UnsentReadError } from "../../salesforce/client.ts";
import { ApiBudget, BudgetStopError } from "../../salesforce/budget.ts";
import { metadataExtractor } from "../automation.ts";
import { AS_OF } from "../../testing/synthetic-org.ts";
import { batchRefused, isWellFormed, readSoql, soqlString, type ExtractContext } from "../types.ts";

// DECISIONS.md 916: odd characters in what an org admin typed can't break a run.
// A lone UTF-16 half (KAN-164's attacker put one in an account name and a stage
// name) made encodeURIComponent throw a URIError, which no read caught.

const LONE = "lone\uD800 low\uDC00 end";

test("a SOQL literal carries no lone UTF-16 half, so a URL can encode it", () => {
  const quoted = soqlString(`Acme ${LONE} it's a\\b`);
  assert.equal(quoted, `'Acme lone\uFFFD low\uFFFD end it\\'s a\\\\b'`);
  assert.doesNotThrow(() => encodeURIComponent(quoted));
  // A whole pair is kept as it is.
  assert.equal(soqlString("😀"), "'😀'");
  assert.equal(isWellFormed(LONE), false);
  assert.equal(isWellFormed("😀 plain"), true);
});

test("every SOQL literal the extractors build goes through soqlString", () => {
  // An inline quoter escaped only the quote (metadata-tooling.ts), or kept a lone half (the other three).
  const dir = fileURLToPath(new URL("..", import.meta.url));
  const own = readdirSync(dir).filter((f) => f.endsWith(".ts") && f !== "types.ts");
  const inline = own.filter((f) => /\.replace\(\/'\/g/.test(readFileSync(join(dir, f), "utf8")));
  assert.deepEqual(inline, []);
});

const ctxThrowing = (err: unknown): ExtractContext => ({ client: { query: async () => Promise.reject(err) } }) as unknown as ExtractContext;

test("a read the client couldn't build costs that read, and says so; any other error of ours still stops the run", async () => {
  // A lone half put straight into a query, past soqlString: the client can't put it in a URL, so it is never sent.
  const client = await SalesforceClient.connect(syntheticProvider, { budget: new ApiBudget({ stopAtShare: 0.5 }), transport: new Simulator(), sleep: async () => {} });
  const read = await readSoql({ client } as unknown as ExtractContext, `SELECT Id FROM Account WHERE Name = '${LONE}'`);
  assert.equal(read.status, "unavailable");
  const reason = read.status === "unavailable" ? read.reason : "";
  // "Couldn't be read", never "none found", and a sentence the engine knows again.
  assert.equal(reason, "Account couldn't be read, because a value in the org couldn't be put into the request to Salesforce.");
  assert.notEqual(refusalSpans(reason), null);
  // A URIError or a stack overflow from our own code, a lost network, our own guards and the daily limit stop the run.
  for (const err of [new URIError("URI malformed"), new RangeError("Maximum call stack size exceeded"), new TypeError("fetch failed"), new Error("The connection has no refresh token"), new BudgetStopError("stop")]) {
    await assert.rejects(readSoql(ctxThrowing(err), "SELECT Id FROM Account"), (e) => e === err);
  }
});

test("a flow too deep for our own parser stops the run, as before: it isn't a value that couldn't be sent", async () => {
  // The reviewer's case: a 10 MB flow element overflows the stack in our own code.
  const flow = `<?xml version="1.0" encoding="UTF-8"?><Flow xmlns="http://soap.sforce.com/2006/04/metadata"><label>x</label><description>a@b${".c".repeat(5_000_000)}</description></Flow>`;
  const ctx = {
    client: { retrieveMetadata: async () => ({ "flows/Long.flow-meta.xml": flow }) },
    get: () => ({ status: "ok", data: [], source: {}, truncated: false }),
    partial: { read: () => [], append: () => {}, clear: () => {} },
    now: new Date(AS_OF),
    calibration: {},
  } as unknown as ExtractContext;
  await assert.rejects(metadataExtractor.run(ctx), RangeError);
});

test("the attacker's account name and stage names: the run completes, and the list says it's a part", async () => {
  const hostile = `Acme ${LONE}`;
  const first = org.DUPLICATE_ACCOUNTS[0]!.Name;
  for (const a of org.DUPLICATE_ACCOUNTS as Array<{ Name: string }>) if (a.Name === first) a.Name = hostile;
  const calibration = loadCalibration();
  for (const category of ["open", "won"]) {
    const stage = calibration.stages.find((s) => s.category === category)!;
    stage.name = `${stage.name} ${LONE}`;
  }
  const transport = new Simulator();
  const res = await runHealthCheck({ provider: syntheticProvider, calibration, modules: SALES_CLOUD_MODULES, outDir: tempDir(), now: new Date(org.AS_OF), transport, connectedUser: org.CONNECTED_USER, log: () => {} });
  const sent = transport.requests.map((r) => decodeURIComponent(r.url)).filter((u) => u.includes("\uFFFD"));
  assert.ok(sent.some((u) => /FROM Account WHERE Name IN/.test(u)), "the account name was sent");
  assert.ok(sent.filter((u) => /StageName IN/.test(u)).length >= 2, "both stage names were sent");
  const findings = JSON.parse(readFileSync(join(res.dir, "findings.json"), "utf8")) as Array<{ ruleId: string; status: string }>;
  assert.equal(findings.find((f) => f.ruleId === "dq.duplicate-accounts")!.status, "issue");
  const lists = (JSON.parse(readFileSync(join(res.dir, "action-lists.json"), "utf8")) as { lists: Array<{ ruleId: string; part?: unknown }> }).lists;
  assert.ok(lists.find((l) => l.ruleId === "dq.duplicate-accounts")?.part, "the accounts listed are said to be a part");
});

test("a composite batch the client couldn't build gives every query the unsent sentence, and throws nothing", () => {
  const soqls = ["SELECT Id FROM Account", "SELECT Id FROM Contact"];
  assert.deepEqual(batchRefused(new UnsentReadError(new URIError("URI malformed")), soqls), [
    "Account couldn't be read, because a value in the org couldn't be put into the request to Salesforce.",
    "Contact couldn't be read, because a value in the org couldn't be put into the request to Salesforce.",
  ]);
});
