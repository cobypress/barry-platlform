import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { readWorkerEnv, RETIRED_VARIABLES } from "../env.ts";
import { createJobHandler } from "../worker.ts";
import { automaticSyntheticCalibration, AutomaticReplay } from "../../testing/automatic.ts";
import { Simulator } from "../../testing/simulator.ts";
import { ORG_ID } from "../../testing/synthetic-org.ts";
import { ALL_MODULES } from "../../domains/index.ts";
import { loadCalibration } from "../../testing/replay.ts";
import { baseDeps, consoleRun, RUN_ID, runInput, syntheticConnection } from "./helpers.ts";

// The eight feature variables are retired (DECISIONS.md 781): what each turned on is the engine. Set to "off", or
// anything, on the service or in the process, they turn nothing off again, anywhere: the worker's configuration is the
// same but for naming them, and a run's results are byte for byte those of a run with none set.

const env = (extra: NodeJS.ProcessEnv = {}): NodeJS.ProcessEnv => ({
  REDIS_URL: "redis://localhost:6379",
  HC_WORKER_DATABASE_URL: "postgres://worker@db.example.com/console",
  HC_CONNECT_KEY: Buffer.alloc(32, 1).toString("base64"),
  HC_TOKEN_KEY: Buffer.alloc(32, 2).toString("base64"),
  HC_CONNECTIONS_DIR: "/tmp/hc-retired/connections",
  HC_RUNS_DIR: "/tmp/hc-retired/runs",
  HC_SF_CLIENT_ID: "3MVG9fake.client.id",
  HC_SF_CLIENT_SECRET: "fake-client-secret",
  HC_SF_REDIRECT_URI: "https://console.example.com/connect/callback",
  ...extra,
});
const OFF = Object.fromEntries(RETIRED_VARIABLES.map((name) => [name, "off"]));
const ON = { on: true, orgs: new Set([ORG_ID.slice(0, 15)]) };
const FILES = ["findings.json", "metrics.json", "scores.json", "action-lists.json", "raw-notes.md", "rules.json", "calibration.json"];

/** One worker run of the synthetic org, its result files and run.json's marker, with the process environment as given. */
async function workerRun(mode: "automatic" | "consultant", extra: Record<string, string>): Promise<Record<string, string>> {
  const saved = Object.fromEntries(RETIRED_VARIABLES.map((name) => [name, process.env[name]]));
  Object.assign(process.env, extra);
  try {
    const auto = mode === "automatic";
    const deps = baseDeps({ dataTransport: auto ? new AutomaticReplay() : new Simulator(), automatic: ON });
    deps.store.addRun(runInput({ run: consoleRun({ reviewMode: mode, ...(auto ? {} : { modules: ALL_MODULES.map((m) => m.id) }) }), calibration: auto ? await automaticSyntheticCalibration() : loadCalibration(), ...(auto ? { intake: null, answers: [] } : {}) }));
    await deps.tokens.save(syntheticConnection());
    const outcome = await createJobHandler(deps)({ kind: "run", runId: RUN_ID }, { final: false });
    assert.equal(outcome.outcome, "done");
    const dir = join(deps.runsDir, RUN_ID);
    return { ...Object.fromEntries(FILES.map((f) => [f, readFileSync(join(dir, f), "utf8")])), areaReasons: String(JSON.parse(readFileSync(join(dir, "run.json"), "utf8")).areaReasons) };
  } finally {
    for (const [name, value] of Object.entries(saved)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
}

describe("a retired feature variable set to off turns nothing off (decision 781)", () => {
  test("the worker's configuration: the same as with none set, but for naming them", () => {
    const none = readWorkerEnv(env());
    const off = readWorkerEnv(env(OFF));
    assert.ok(none.ok && off.ok);
    const { retiredSet, ...rest } = off.config;
    const { retiredSet: noneSet, ...restNone } = none.config;
    assert.deepEqual(retiredSet, [...RETIRED_VARIABLES]);
    assert.deepEqual(noneSet, []);
    assert.deepEqual(rest, restNone);
  });

  for (const mode of ["automatic", "consultant"] as const) {
    test(`a ${mode} run with all eight set to off in the process: its results byte for byte a run's with none set`, { timeout: 120_000 }, async () => {
      const none = await workerRun(mode, {});
      const off = await workerRun(mode, OFF);
      assert.equal(none.areaReasons, "true");
      for (const key of Object.keys(none)) assert.equal(off[key], none[key], key);
    });
  }
});
