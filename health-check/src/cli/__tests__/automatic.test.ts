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
import { ALL_MODULES, SALES_CLOUD_MODULES } from "../../domains/index.ts";
import type { DomainModule } from "../../domains/types.ts";
import { said } from "../../engine/org-words.ts";
import type { Transport, TransportRequest, TransportResponse } from "../../salesforce/transport.ts";
import { ApiBudget } from "../../salesforce/budget.ts";
import { SalesforceClient } from "../../salesforce/client.ts";
import type { RunDigest } from "../../schemas/digest.ts";
import type { Calibration } from "../../schemas/index.ts";
import { syntheticProvider } from "../../testing/replay.ts";
import { Simulator } from "../../testing/simulator.ts";
import { AS_OF, CONNECTED_USER } from "../../testing/synthetic-org.ts";
import { createJobHandler } from "../../worker/worker.ts";
import { baseDeps, consoleRun, RUN_ID, runInput, syntheticConnection } from "../../worker/__tests__/helpers.ts";
import { AUTOMATIC_DIGEST_FILE, AUTOMATIC_RESULT_FILE, automaticLines, automaticModules, runAutomatic, type AutomaticOptions } from "../automatic.ts";

// `hc run --org <alias> --automatic` (DECISIONS.md 873) against the worker's own
// path, on the synthetic org through the simulator: the same calibration, the
// same release or hold, the same section checks and the same digest.

const HC = fileURLToPath(new URL("../hc.ts", import.meta.url));
const tempDir = (): string => mkdtempSync(join(tmpdir(), "hc-auto-cli-"));

/** What the real command gives the engine: the `sf` login's username, never more. */
const SF_LOGIN_USER = { username: CONNECTED_USER.username };

function cliOptions(transport: Transport, overrides: Partial<AutomaticOptions> = {}): AutomaticOptions {
  return { provider: syntheticProvider, connectedUser: SF_LOGIN_USER, modules: automaticModules({}), outDir: tempDir(), codeLint: { pmd: null }, transport, now: () => new Date(AS_OF), runId: RUN_ID, log: () => {}, ...overrides };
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
  const cli = await runAutomatic(cliOptions(new Simulator(), { log: (l) => lines.push(l)}));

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

  test("the result file holds what was printed, and the strict trace's counts", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    const file = JSON.parse(readFileSync(join(cli.dir, AUTOMATIC_RESULT_FILE), "utf8")) as { decision: string; strictShadow: unknown; sections: unknown[] };
    assert.equal(file.decision, cli.decision);
    assert.equal(file.sections.length, cli.sections.length);
    assert.ok(cli.strictShadow && "checked" in cli.strictShadow, "the shadow was worked out");
    const printed = automaticLines(cli);
    assert.match(printed[0]!, cli.decision === "release" ? /released/ : /held/);
    // Before 909: "Strict shadow: would mask N of M figures (...); current check masks N; would hold: yes|no."
    assert.ok(printed.some((l) => /^Strict trace: \d+ of \d+ figures untraced(?: \(.*\))?; held: (?:yes|no)\.$/.test(l)), printed.join("\n"));
    const line = printed.find((l) => l.startsWith("Strict trace: "))!;
    assert.ok(line.startsWith("Strict trace: 0 of " + (cli.strictShadow as { checked: number }).checked + " figures untraced (") && line.endsWith("); held: no."), line);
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

  test("the connected user is looked up, so connected-app use is read as the worker reads it (DECISIONS.md 875)", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    assert.equal(cli.connectedUserTold, true);
    const mine = appUse(cli.dir);
    assert.equal(mine.status, "ok");
    assert.deepEqual(mine, appUse(stored.runDir!));
  });

  test("the user's id and username are never printed or written to the result files", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    assertNoUser([readFileSync(join(cli.dir, AUTOMATIC_RESULT_FILE), "utf8"), readFileSync(join(cli.dir, AUTOMATIC_DIGEST_FILE), "utf8"), ...automaticLines(cli), ...lines].join("\n"));
  });
});

/** The inventory's connected-app use, as the run folder's checkpoint holds it. */
const appUse = (dir: string): { status: string; reason?: string } => {
  const c = JSON.parse(readFileSync(join(dir, "checkpoints", "inventory-connected-apps.json"), "utf8")) as { data?: { use: { status: string } }; use?: { status: string } };
  return (c.data ?? c).use as { status: string; reason?: string };
};

function assertNoUser(text: string): void {
  for (const secret of [CONNECTED_USER.id, CONNECTED_USER.id.slice(0, 15), CONNECTED_USER.username]) assert.ok(!text.includes(secret), "the connected user was printed");
}

describe("a connected user who can't be looked up: the run goes on, and says so (DECISIONS.md 875)", async () => {
  const cases = [
    { name: "no row", transport: () => new Simulator(), username: "nobody.here@example.com", line: /wasn't found by their username/ },
    {
      name: "a failed read",
      transport: () => new Simulator({ failQuery: (soql) => (/FROM User WHERE Username/.test(soql) ? { errorCode: "INSUFFICIENT_ACCESS", message: `No access to ${CONNECTED_USER.username}` } : null) }),
      username: CONNECTED_USER.username,
      line: /couldn't be looked up by their username/,
    },
  ];
  for (const c of cases) {
    const lines: string[] = [];
    const result = await runAutomatic(cliOptions(c.transport(), { connectedUser: { username: c.username }, log: (l) => lines.push(l) }));
    test(`${c.name}: decided all the same, not told who connected, and said in one line`, () => {
      if (result.kind !== "decided") return assert.fail(result.kind);
      assert.equal(result.connectedUserTold, false);
      assert.equal(lines.filter((l) => c.line.test(l)).length, 1);
      assert.equal(appUse(result.dir).status, "unavailable");
      const file = JSON.parse(readFileSync(join(result.dir, AUTOMATIC_RESULT_FILE), "utf8")) as { connectedUserTold: boolean };
      assert.equal(file.connectedUserTold, false);
      const printed = automaticLines(result);
      assert.ok(printed.includes("The run wasn't told who connected, so connected-app use is unavailable."));
      assertNoUser([readFileSync(join(result.dir, AUTOMATIC_RESULT_FILE), "utf8"), ...printed, ...lines.filter((l) => c.line.test(l))].join("\n"));
    });
  }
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

  test("a budget share outside 0 to 1, from the flag or the environment", () => {
    for (const [args, env] of [[["--budget-share", "1.5"], {}], [["--budget-share", "0"], {}], [[], { HC_API_BUDGET_SHARE: "2" }]] as const) {
      const r = spawnSync(process.execPath, [HC, "run", "--org", "hc-not-approved", "--automatic", ...args], { env: { PATH: tempDir(), HC_APPROVED_ORG_ALIASES: "hc-not-approved", ...env }, encoding: "utf8", timeout: 30_000 });
      assert.equal(r.status, 2);
      assert.match(r.stdout, /budget share must be more than 0 and at most 1/);
    }
  });

  test("a scope we don't have", () => {
    const r = run(["run", "--org", "hc-not-approved", "--automatic", "--scope", "partial"]);
    assert.equal(r.status, 2);
    assert.match(r.stdout, /--scope is complete/);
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

// A held run, end to end (DECISIONS.md 874): a section planted to fail its
// number check, and the Metadata API's retrieve answered with a server fault
// so reads are lost, on both paths. Every hold, its counts and the strict
// shadow come out as the worker's.

/** A module whose one rule's title holds a figure the number check can't read, beside a person. */
const FAILING: DomainModule = {
  id: "failing_probe",
  cloud: "sales",
  label: "Failing probe",
  extractors: [],
  rules: [
    {
      id: "cfg.failing-probe",
      version: 1,
      domain: "configuration",
      title: "A probe rule",
      evaluate: (ctx) => ({
        outcome: "issue",
        // In the title, which a section prints: a European figure the check can't read, beside a person.
        title: `${ctx.userLabel("005000000000001AAA")} looked at 1.234.567 probe records`,
        summary: "A probe.",
        recommendation: "Look at the probe.",
        recommendationType: "investigate",
        severity: "high",
        confidence: "high",
        evidence: [ctx.ev({ kind: "metadata", path: "flows/*.flow" })],
        value: { kind: "not_sized", reason: "A probe." },
        effort: { size: "S" },
        owner: "Admin",
        segmentsChecked: [{ dimension: "probe", segments: 1 }],
      }),
    },
  ],
  metrics: [],
};
const SERVER_FAULT: TransportResponse = {
  status: 500,
  header: () => null,
  text: `<?xml version="1.0" encoding="UTF-8"?><soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"><soapenv:Body><soapenv:Fault><faultcode>soapenv:Server</faultcode><faultstring>An unexpected error occurred. ErrorId: 1</faultstring></soapenv:Fault></soapenv:Body></soapenv:Envelope>`,
};
const soapDown = (inner: Transport): Transport => ({ send: async (r: TransportRequest) => (r.headers?.SOAPAction ? SERVER_FAULT : inner.send(r)) });

/** A module whose one rule says a figure it computed nowhere: the loose check masks it, the strict trace can't trace it (909). */
const STRICT_PROBE: DomainModule = {
  id: "strict_probe",
  cloud: "sales",
  label: "Strict probe",
  extractors: [],
  rules: [
    {
      id: "cfg.strict-probe",
      version: 1,
      domain: "configuration",
      title: "A strict probe",
      evaluate: (ctx) => ({
        outcome: "issue",
        title: said`A strict probe`,
        summary: said`We counted 4,321 widgets.`,
        recommendation: said`Look at the probe.`,
        recommendationType: "investigate",
        severity: "high",
        confidence: "high",
        evidence: [ctx.ev({ kind: "metadata", path: "flows/*.flow" })],
        value: { kind: "not_sized", reason: said`A probe.` },
        effort: { size: "S" },
        owner: "Admin",
        segmentsChecked: [{ dimension: "probe", segments: 1 }],
      }),
    },
  ],
  metrics: [],
};

describe("a figure only the strict trace can't trace: the command prints held (DECISIONS.md 909)", async () => {
  const cli = await runAutomatic(cliOptions(new Simulator(), { modules: [...automaticModules({}), STRICT_PROBE] }));
  test("the line counts it under summary and says held: yes; digest_held carries strict 1", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    const printed = automaticLines(cli).join("\n");
    assert.match(printed, /^Strict trace: 1 of \d+ figures untraced \(.*\bsummary 1 of \d+.*\); held: yes\.$/m, printed);
    assert.equal(cli.decision, "hold");
    const held = [{ kind: cli.held!.reason, counts: cli.held!.counts }, ...cli.held!.also].find((f) => f.kind === "digest_held");
    assert.ok(held, printed);
    assert.deepEqual([held.counts.strict, held.counts.strictFailed], [1, 0]);
  });
});

describe("a held run: the command holds it as the worker does (DECISIONS.md 874)", async () => {
  const calibration = await connectJobCalibration();
  const out = tempDir();
  const cli = await runAutomatic(cliOptions(soapDown(new Simulator()), { outDir: out, modules: [...automaticModules({}), FAILING] }));
  const printed = cli.kind === "decided" ? automaticLines(cli).join("\n") : "";

  const deps = baseDeps({ dataTransport: soapDown(new Simulator()), automatic: { on: true }, modules: [...ALL_MODULES, FAILING] });
  const run = consoleRun({ reviewMode: "automatic" });
  deps.store.addRun(runInput({ run: { ...run, modules: [...run.modules, FAILING.id] }, calibration, intake: null, answers: [] }));
  await deps.tokens.save(syntheticConnection());
  const outcome = await createJobHandler(deps)({ kind: "run", runId: RUN_ID }, { final: true });
  const stored = deps.store.runs.get(RUN_ID)!;

  test("held, with the worker's reason, counts and every other flag", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    assert.equal(cli.decision, "hold");
    assert.equal(outcome.detail, `Run ${RUN_ID} is held: ${cli.held!.reason}`);
    assert.equal(cli.held!.reason, "section_failed");
    const kinds = [cli.held!.reason, ...cli.held!.also.map((a) => a.kind)];
    assert.ok(kinds.includes("reads_lost"), kinds.join(", "));
    assert.deepEqual([...kinds].sort(), deps.store.flagsOf(RUN_ID).sort());
    assert.deepEqual(cli.held!.counts, deps.store.flags.get(`${RUN_ID}|${cli.held!.reason}`)!.counts);
    for (const a of cli.held!.also) assert.deepEqual(a.counts, deps.store.flags.get(`${RUN_ID}|${a.kind}`)!.counts, a.kind);
  });

  test("the same sections fail, and the planted figure is printed as unmatched", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    assert.deepEqual(cli.sections.map((s) => [s.output, s.key, s.status]), stored.output!.sections.map((s) => [s.output, s.key, s.status]));
    const failed = cli.sections.filter((s) => s.status !== "checked");
    assert.ok(failed.length > 0);
    assert.ok(failed.some((s) => [...s.unmatched!.stored, ...s.unmatched!.printed.map((u) => u.raw)].some((raw) => raw.includes("1.234.567"))), JSON.stringify(failed));
    assert.match(printed, /unmatched as (stored|printed): 1\.234\.567/);
  });

  test("the planted title's figure is one the check can't read, so the strict trace counts none: the line says the strict trace didn't hold it (909)", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    assert.match(printed, /^Strict trace: 0 of \d+ figures untraced \(.*\); held: no\.$/m);
    // The title is never masked (909): it is in the served digest as written, and the loose check holds it as unmatched.
    assert.ok(readFileSync(join(cli.dir, AUTOMATIC_DIGEST_FILE), "utf8").includes("1.234.567"));
  });

  test("the strict shadow is the worker's, its figures and its record", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    assert.deepEqual(JSON.parse(readFileSync(join(cli.dir, "strict-shadow.json"), "utf8")), JSON.parse(readFileSync(join(stored.runDir!, "strict-shadow.json"), "utf8")));
    const record = deps.store.strictShadowAtRun.get(RUN_ID);
    assert.ok(record, "the worker recorded its shadow");
    assert.deepEqual(cli.strictShadow, record);
  });

  test("no org user's name is printed or written: the person stays a token", () => {
    if (cli.kind !== "decided") return assert.fail(cli.kind);
    const names = (JSON.parse(readFileSync(join(cli.dir, "pseudonym-map.json"), "utf8")) as Array<{ name: string }>).map((e) => e.name).filter((n) => n && n.length > 3);
    assert.ok(names.includes("Alex Morgan"), "the planted person is in the map");
    const text = [printed, readFileSync(join(cli.dir, AUTOMATIC_RESULT_FILE), "utf8")].join("\n");
    for (const n of names) assert.ok(!text.includes(n), "a name was printed");
  });
});

describe("--scope essentials runs the set-up review's rules (DECISIONS.md 874)", async () => {
  const essentials = await runAutomatic(cliOptions(new Simulator(), { scope: "essentials" }));
  const complete = await runAutomatic(cliOptions(new Simulator()));

  test("its run is essentials, and only rules that read no records ran", () => {
    if (essentials.kind !== "decided" || complete.kind !== "decided") return assert.fail("not decided");
    const run = JSON.parse(readFileSync(join(essentials.dir, "run.json"), "utf8")) as { scope: string };
    assert.equal(run.scope, "essentials");
    const ruleIds = (dir: string): Set<string> => new Set((JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Array<{ ruleId: string }>).map((f) => f.ruleId));
    const records = new Set(automaticModules({}).flatMap((m) => m.rules).filter((r) => r.records).map((r) => r.id));
    const ran = ruleIds(essentials.dir);
    assert.ok(ran.size > 0);
    for (const id of ran) assert.ok(!records.has(id), `${id} reads records`);
    assert.ok([...ruleIds(complete.dir)].some((id) => records.has(id)), "the complete check runs record rules");
  });
});
