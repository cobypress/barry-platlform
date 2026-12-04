import { test } from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { runHealthCheck } from "../../engine/run.ts";
import { SALES_CLOUD_MODULES } from "../../domains/index.ts";
import { BudgetStopError } from "../../salesforce/budget.ts";
import { refusalSpans } from "../../salesforce/refusal-words.ts";
import { tempDir } from "../../testing/harness.ts";
import { loadCalibration, syntheticProvider } from "../../testing/replay.ts";
import { Simulator } from "../../testing/simulator.ts";
import * as org from "../../testing/synthetic-org.ts";
import { isWellFormed, readSoql, soqlString, type ExtractContext } from "../types.ts";

// DECISIONS.md 916: odd characters in what an org admin typed can't break a run.
// A lone UTF-16 half (KAN-164's attacker put one in an account name and a stage
// name) made encodeURIComponent throw a URIError, which no read caught.

const LONE = "lone\uD800 low\uDC00 end";

test("a SOQL literal carries no lone UTF-16 half, so a URL can encode it", () => {
  const quoted = soqlString(`Acme ${LONE} it's a\\b`);
  assert.equal(quoted, `'Acme lone� low� end it\\'s a\\\\b'`);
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

test("a read we couldn't make from the org's values costs that read, never the run", async () => {
  for (const err of [new URIError("URI malformed"), new RangeError("Invalid string length")]) {
    const read = await readSoql(ctxThrowing(err), "SELECT Id FROM Account WHERE Name IN ('x')");
    assert.equal(read.status, "unavailable");
    const reason = read.status === "unavailable" ? read.reason : "";
    // "Couldn't be read", never "none found", and a sentence the engine knows again.
    assert.equal(reason, "Account couldn't be read, because a value in the org couldn't be put into the request to Salesforce.");
    assert.notEqual(refusalSpans(reason), null);
  }
  // A lost network, our own guards and the daily limit still stop the run.
  for (const err of [new TypeError("fetch failed"), new Error("The connection has no refresh token"), new BudgetStopError("stop")]) {
    await assert.rejects(readSoql(ctxThrowing(err), "SELECT Id FROM Account"), (e) => e === err);
  }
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
  const sent = transport.requests.map((r) => decodeURIComponent(r.url)).filter((u) => u.includes("�"));
  assert.ok(sent.some((u) => /FROM Account WHERE Name IN/.test(u)), "the account name was sent");
  assert.ok(sent.filter((u) => /StageName IN/.test(u)).length >= 2, "both stage names were sent");
  const findings = JSON.parse(readFileSync(join(res.dir, "findings.json"), "utf8")) as Array<{ ruleId: string; status: string }>;
  assert.equal(findings.find((f) => f.ruleId === "dq.duplicate-accounts")!.status, "issue");
  const lists = (JSON.parse(readFileSync(join(res.dir, "action-lists.json"), "utf8")) as { lists: Array<{ ruleId: string; part?: unknown }> }).lists;
  assert.ok(lists.find((l) => l.ruleId === "dq.duplicate-accounts")?.part, "the accounts listed are said to be a part");
});
