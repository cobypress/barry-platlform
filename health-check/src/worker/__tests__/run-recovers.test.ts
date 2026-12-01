import { after, describe, test } from "node:test";
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { mkdirSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { keepRuleChanges } from "../../render/render-run.ts";
import { RULE_CHANGES_FILE } from "../../progress/compare.ts";
import { join } from "node:path";
import { loadRecording, ReplayTransport } from "../../testing/replay.ts";
import { createJobHandler } from "../worker.ts";
import { lostRunLetGo, runsInHand, stopLine } from "../../cli/worker.ts";
import { ABANDONED_LOCK_REASON } from "../bullmq.ts";
import { withJobLock } from "../lock.ts";
import { baseDeps, INTAKE, RUN_ID, runInput, syntheticConnection, temp } from "./helpers.ts";

// Decision 792, replaying 1 December 2026: a deploy killed the worker with a
// run in analysis; the new process found the old lock's pid alive (another
// process now) and refused the run on every delivery, so it stayed analysing.

const job = { kind: "run", runId: RUN_ID };
const last = { final: true };
const ELEVEN_MINUTES_AGO = (): string => new Date(Date.now() - 11 * 60_000).toISOString();

const children: ChildProcess[] = [];
after(() => {
  for (const c of children) c.kill("SIGKILL");
});
/** A real process that stays alive: the pid the dead holder's lock names, now someone else's. */
async function livePid(): Promise<number> {
  const child = spawn(process.execPath, ["-e", "setTimeout(() => {}, 120000)"], { stdio: "ignore" });
  children.push(child);
  await new Promise((r) => child.once("spawn", r));
  return child.pid!;
}

/** A run folder left mid-analysis by a delivery that died: extraction checkpointed, the run analysing. */
async function leftMidAnalysis(lock: Parameters<typeof baseDeps>[0] = {}) {
  const transport = new ReplayTransport(loadRecording());
  const deps = baseDeps({ dataTransport: transport, ...lock });
  // A bad intake stops the first delivery after the engine has extracted, as a kill in analysis would.
  deps.store.addRun(runInput({ intake: { ...INTAKE, summary: "" } }));
  await deps.tokens.save(syntheticConnection());
  const handle = createJobHandler(deps);
  await assert.rejects(handle(job, { final: false }));
  assert.equal(deps.store.runs.get(RUN_ID)!.run.status, "analysing");
  deps.store.runs.get(RUN_ID)!.intake = INTAKE;
  return { deps, handle, transport };
}

/** An ordinary run's end, for comparison. */
async function ordinaryEnd(): Promise<string> {
  const deps = baseDeps({ dataTransport: new ReplayTransport(loadRecording()) });
  deps.store.addRun(runInput());
  await deps.tokens.save(syntheticConnection());
  assert.equal((await createJobHandler(deps)(job, last)).outcome, "done");
  return deps.store.runs.get(RUN_ID)!.run.status;
}

const holdLock = (locksDir: string, holder: Record<string, unknown>): void => {
  mkdirSync(locksDir, { recursive: true });
  writeFileSync(join(locksDir, `run-${RUN_ID}.lock`), JSON.stringify(holder));
};

describe("a run whose worker was restarted is picked up again (792)", () => {
  const cases: Array<[string, () => Promise<{ pid: number; lock: Parameters<typeof baseDeps>[0]; start?: string | null }>]> = [
    ["a live pid that started at another time (injected)", async () => ({ pid: await livePid(), lock: { lock: { isAlive: () => true, startOf: (p: number) => `now-${p}` } }, start: "linux:boot-before:12345" })],
    ["a real live child process, read by the real readers", async () => ({ pid: await livePid(), lock: {}, start: "ps:Mon Nov 30 07:00:00 2026" })],
    ["production's own lock, written before 792, with a real live pid", async () => ({ pid: await livePid(), lock: {} })],
  ];
  for (const [name, make] of cases) {
    test(`${name}: the lock is taken over, said once, and the run ends as an ordinary run, reading no data again`, async () => {
      const { pid, lock, start } = await make();
      const { deps, handle, transport } = await leftMidAnalysis(lock);
      holdLock(deps.locksDir, { pid, token: "the-process-before-the-deploy", at: ELEVEN_MINUTES_AGO(), ...(start === undefined ? {} : { start }) });
      const before = transport.requests.length;
      const outcome = await handle(job, last);
      assert.equal(outcome.outcome, "done", outcome.detail);
      assert.equal(deps.store.runs.get(RUN_ID)!.run.status, await ordinaryEnd());
      const reads = transport.requests.slice(before).filter((r) => new URL(r.url).searchParams.has("q"));
      assert.equal(reads.length, 0, `data read again: ${reads.length}`);
      assert.equal(deps.lines.filter((l) => l.startsWith(`Took over run-${RUN_ID}'s lock from process ${pid}, which has stopped`)).length, 1, deps.lines.join("\n"));
    });
  }
});

describe("the stop line names the runs in hand (792)", () => {
  test("a run job in hand is named until it ends; other jobs never are; none says so", async () => {
    let finish!: () => void;
    const { handler, inHand } = runsInHand(async (data) => {
      if ((data as { kind: string }).kind === "run") await new Promise<void>((r) => (finish = r));
      return { outcome: "done", detail: "" };
    });
    assert.equal(stopLine(inHand()), "Stopping: finishing the jobs in hand (no run).");
    const running = handler({ kind: "run", runId: RUN_ID }, { final: false });
    await handler({ kind: "connect", linkId: "x" }, { final: false });
    assert.deepEqual(inHand(), [RUN_ID]);
    assert.equal(stopLine(inHand()), `Stopping: finishing the jobs in hand (run ${RUN_ID}).`);
    assert.equal(stopLine(["a", "b"]), "Stopping: finishing the jobs in hand (runs a, b).");
    finish();
    await running;
    assert.deepEqual(inHand(), []);
  });

  test("a run job that throws is no longer in hand", async () => {
    const { handler, inHand } = runsInHand(async () => Promise.reject(new Error("boom")));
    await assert.rejects(handler({ kind: "run", runId: RUN_ID }, { final: false }), /boom/);
    assert.deepEqual(inHand(), []);
  });
});

describe("what a redelivery reads back is never left cut by a kill (792)", () => {
  // A file renamed over gets a new inode; one rewritten in place keeps its own and can be cut part-way.
  test("run.json is written beside and renamed over", async () => {
    const { deps, handle } = await leftMidAnalysis();
    const file = join(deps.runsDir, RUN_ID, "run.json");
    const before = statSync(file).ino;
    assert.equal((await handle(job, last)).outcome, "done");
    assert.notEqual(statSync(file).ino, before);
    assert.deepEqual(readdirSync(join(deps.runsDir, RUN_ID)).filter((f) => f.endsWith(".writing")), []);
  });

  test("the rule changes a run carries are written beside and renamed over", () => {
    const dir = temp();
    keepRuleChanges(dir, { "rule-a": 1 });
    const before = statSync(join(dir, RULE_CHANGES_FILE)).ino;
    keepRuleChanges(dir, { "rule-a": 2 });
    assert.notEqual(statSync(join(dir, RULE_CHANGES_FILE)).ino, before);
  });
});

describe("793: what staff read, and a lost run's let-go that meets a held run", () => {
  test("the recorded reason says only what is true", () => {
    assert.equal(ABANDONED_LOCK_REASON, "Every try at this run found an earlier worker still holding it, so it was given up. If that worker has hung, restarting the worker frees the run, and it can then be run again.");
  });

  test("a let-go that finds the run held says so, once, and doesn't throw; one that runs says nothing", async () => {
    const dir = temp();
    const lines: string[] = [];
    let ran = 0;
    const letGo = lostRunLetGo(dir, async () => void ran++, (l) => lines.push(l));
    let release!: () => void;
    const holding = withJobLock(dir, `run-${RUN_ID}`, () => new Promise<void>((r) => (release = r)));
    await letGo(RUN_ID);
    assert.equal(ran, 0);
    assert.deepEqual(lines, [`Run ${RUN_ID} is still held by another job, so whether its connection should be let go wasn't checked after BullMQ gave it up; the scan sweep will.`]);
    release();
    await holding;
    await letGo(RUN_ID);
    assert.equal(ran, 1);
    assert.equal(lines.length, 1);
  });
});
