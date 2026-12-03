import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readdirSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { automaticCalibration } from "../../connect/auto-calibration.ts";
import { readOrgCurrency } from "../../connect/org-currency.ts";
import { readOrgStages, type OrgStage } from "../../connect/org-stages.ts";
import { SALES_CLOUD_MODULES } from "../../domains/index.ts";
import { ApiBudget } from "../../salesforce/budget.ts";
import { SalesforceClient } from "../../salesforce/client.ts";
import type { RunDigest } from "../../schemas/digest.ts";
import type { Calibration } from "../../schemas/index.ts";
import { syntheticProvider } from "../../testing/replay.ts";
import { Simulator } from "../../testing/simulator.ts";
import { AS_OF, CONNECTED_USER } from "../../testing/synthetic-org.ts";
import { createJobHandler } from "../../worker/worker.ts";
import { baseDeps, consoleRun, RUN_ID, runInput, syntheticConnection } from "../../worker/__tests__/helpers.ts";
import { AUTOMATIC_DIGEST_FILE, AUTOMATIC_RESULT_FILE, automaticLines, runAutomatic, type AutomaticOptions } from "../automatic.ts";

// `hc run --org <alias> --automatic` (DECISIONS.md 873) against the worker's own
// path, on the synthetic org through the simulator: the same calibration, the
// same release or hold, the same section checks and the same digest.

const HC = fileURLToPath(new URL("../hc.ts", import.meta.url));
const tempDir = (): string => mkdtempSync(join(tmpdir(), "hc-auto-cli-"));

function cliOptions(transport: Simulator, overrides: Partial<AutomaticOptions> = {}): AutomaticOptions {
  return { provider: syntheticProvider, connectedUser: CONNECTED_USER, modules: SALES_CLOUD_MODULES, outDir: tempDir(), codeLint: { pmd: null }, transport, now: () => new Date(AS_OF), runId: RUN_ID, log: () => {}, ...overrides };
}

/** The calibration the connect job builds for the simulated org, by its own reads and function. */
async function connectJobCalibration(): Promise<Calibration> {
  const client = await SalesforceClient.connect(syntheticProvider, { budget: new ApiBudget({ stopAtShare: 0.5 }), transport: new Simulator(), sleep: async () => {} });
  let stages: OrgStage[] | null = null;
  await readOrgStages(client, async (read) => ((stages = read), true), { log: () => {}, now: () => AS_OF });
  const built = automaticCalibration(stages, { orgId: client.orgId, at: AS_OF, currency: await readOrgCurrency(client, { log: () => {} }) });
  if (!built.ok) throw new Error(built.reason);
  return built.calibration;
}

const withoutTime = (d: RunDigest | null): unknown => (d ? { ...d, madeAt: "-", runId: "-" } : null);

describe("hc run --automatic gives what the worker gives, on the same simulated org (DECISIONS.md 873)", async () => {
  const calibration = await connectJobCalibration();
  const lines: string[] = [];
  const cli = await runAutomatic(cliOptions(new Simulator(), { log: (l) => lines.push(l) }));

  const deps = baseDeps({ dataTransport: new Simulator(), automatic: { on: true } });
  deps.store.addRun(runInput({ run: consoleRun({ reviewMode: "automatic" }), calibration, intake: null, answers: [] }));
  await deps.tokens.save(syntheticConnection());
  const outcome = await createJobHandler(deps)({ kind: "run", runId: RUN_ID }, { final: false });
  const stored = deps.store.runs.get(RUN_ID)!;

  test("the calibration is the connect job's", () => {
    assert.equal(cli.kind, "decided");
    if (cli.kind !== "decided") return;
    assert.deepEqual(cli.calibration, calibration);
  });

  test("the same release or hold, with the same reason and counts", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    const worker = outcome.detail === `Run ${RUN_ID} is released` ? "release" : "hold";
    assert.equal(cli.decision, worker, outcome.detail);
    if (cli.held) {
      assert.equal(deps.store.held.get(RUN_ID), cli.held.reason);
      assert.deepEqual(deps.store.flagsOf(RUN_ID).sort(), [cli.held.reason, ...cli.held.also.map((a) => a.kind)].sort());
    } else {
      assert.equal(deps.store.held.has(RUN_ID), false);
      assert.equal(stored.run.status, "released");
    }
  });

  test("every section's check comes out the same", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    const worker = stored.output!.sections.map((s) => ({ output: s.output, key: s.key, status: s.status }));
    assert.deepEqual(cli.sections.map((s) => ({ output: s.output, key: s.key, status: s.status })), worker);
    assert.ok(cli.sections.length > 10);
  });

  test("the digest is the worker's, apart from when it was made and the run's id", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    const digest = JSON.parse(readFileSync(join(cli.dir, AUTOMATIC_DIGEST_FILE), "utf8")) as RunDigest;
    assert.deepEqual(withoutTime(digest), withoutTime(deps.store.getRunDigest(RUN_ID)));
  });

  test("the score and the findings are the worker's", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    assert.equal(cli.score?.score ?? null, stored.overallScore ?? null);
    const counts: Record<string, number> = {};
    for (const f of stored.output!.findings) counts[f.status] = (counts[f.status] ?? 0) + 1;
    const both: Record<string, number> = { ...cli.findings };
    for (const [k, n] of Object.entries(cli.insights)) both[k] = (both[k] ?? 0) + n;
    assert.deepEqual(both, counts);
  });

  test("the result file holds what was printed, and the strict shadow's counts", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    const file = JSON.parse(readFileSync(join(cli.dir, AUTOMATIC_RESULT_FILE), "utf8")) as { decision: string; strictShadow: unknown; sections: unknown[] };
    assert.equal(file.decision, cli.decision);
    assert.equal(file.sections.length, cli.sections.length);
    assert.ok(cli.strictShadow && "checked" in cli.strictShadow, "the shadow was worked out");
    const printed = automaticLines(cli);
    assert.match(printed[0]!, cli.decision === "release" ? /released/ : /held/);
    assert.ok(printed.some((l) => l.startsWith("Strict shadow: would mask ")));
    assert.ok(cli.calls.calibration > 0 && cli.calls.run > 0);
  });

  test("nothing it prints or writes holds a person's name from the org", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    const names = JSON.parse(readFileSync(join(cli.dir, "pseudonym-map.json"), "utf8")) as Array<{ name: string }>;
    const list = names.map((e) => e.name).filter((n) => n && n.length > 3);
    assert.ok(list.length > 0, "the synthetic org has named users");
    const text = [readFileSync(join(cli.dir, AUTOMATIC_RESULT_FILE), "utf8"), readFileSync(join(cli.dir, AUTOMATIC_DIGEST_FILE), "utf8"), ...automaticLines(cli), ...lines].join("\n");
    for (const n of list) assert.ok(!text.includes(n), "a name was printed");
  });
});

describe("a calibration that can't be built stops the check with the held reason (DECISIONS.md 873)", async () => {
  const out = tempDir();
  const noStages = new Simulator({ failQuery: (soql) => (/FROM OpportunityStage/.test(soql) ? { errorCode: "INSUFFICIENT_ACCESS", message: "No access" } : null) });
  const result = await runAutomatic(cliOptions(noStages, { outDir: out }));

  test("held as the connect job holds it, and nothing run", () => {
    assert.equal(result.kind, "calibration_held");
    if (result.kind !== "calibration_held") return;
    assert.equal(result.heldReason, "calibration_unreadable");
    assert.deepEqual(result.counts, { stages: 0, won: 0 });
    assert.match(automaticLines(result)[0]!, /^Held: calibration_unreadable\. /);
    assert.equal(readdirSync(out).length, 0, "no run folder");
  });
});

describe("hc run --automatic refuses before anything is called", () => {
  // No `sf` can be found on this PATH, so a refusal that came after a call would fail differently.
  const run = (args: string[]) => spawnSync(process.execPath, [HC, ...args], { env: { PATH: tempDir(), HC_APPROVED_ORG_ALIASES: "hc-some-other-alias" }, encoding: "utf8", timeout: 30_000 });

  test("an alias not in HC_APPROVED_ORG_ALIASES", () => {
    const r = run(["run", "--org", "hc-not-approved", "--automatic", "--out", tempDir()]);
    assert.equal(r.status, 2);
    assert.match(r.stderr, /Org alias "hc-not-approved" isn't approved/);
    assert.doesNotMatch(r.stderr + r.stdout, /Salesforce CLI login/);
  });

  test("with --connection, or without --org", () => {
    const a = run(["run", "--connection", "anything", "--automatic"]);
    assert.equal(a.status, 2);
    assert.match(a.stdout, /--automatic runs only with --org <alias>/);
    const b = run(["run", "--org", "hc-not-approved", "--automatic", "--calibration", "x.json"]);
    assert.equal(b.status, 2);
    assert.match(b.stdout, /doesn't take --calibration/);
    assert.ok(!existsSync("x.json"));
  });
});
