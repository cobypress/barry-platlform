import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { existsSync, readFileSync, utimesSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { CUT_LOCK_STALE_MS, JobBusyError, linuxStartSignature, psStartSignature, startSignature, startSignatureLine, withJobLock } from "../lock.ts";
import { HEAVY_LOCK_MS } from "../bullmq.ts";
import { BadJobError, parseJob } from "../types.ts";
import { createJobHandler } from "../worker.ts";
import { baseDeps, temp } from "./helpers.ts";

const LINK = "00000000-0000-4000-8000-000000000001";

describe("parseJob", () => {
  test("takes the contract's two payloads, ids only", () => {
    assert.deepEqual(parseJob({ kind: "run", runId: "hc-2026-11-03-00000001" }), { kind: "run", runId: "hc-2026-11-03-00000001" });
    assert.deepEqual(parseJob({ kind: "connect", linkId: LINK }), { kind: "connect", linkId: LINK });
    assert.deepEqual(parseJob({ kind: "run", runId: "r1", correlation_id: "health-check-run-r1" }), { kind: "run", runId: "r1" });
  });

  test("takes a documents job for a released run, by its id only", () => {
    assert.deepEqual(parseJob({ kind: "documents", runId: "hc-2026-11-04-00000001" }), { kind: "documents", runId: "hc-2026-11-04-00000001" });
    assert.throws(() => parseJob({ kind: "documents", runId: "r1", client: "Synthetic Co" }), BadJobError);
  });

  test("reads the console's current step payload as a run job for that run", () => {
    assert.deepEqual(parseJob({ runId: "r1", stepId: "extract", correlation_id: "health-check-step-r1-extract" }), { kind: "run", runId: "r1" });
  });

  test("refuses anything carrying more than ids, or the wrong ids", () => {
    const bad = [
      null,
      "r1",
      { kind: "run" },
      { kind: "run", runId: "r1", orgId: "00D000000000001AAA" },
      { kind: "connect", linkId: "not-a-uuid" },
      { kind: "connect", linkId: LINK, code: "aPrx000" },
      { kind: "delete", runId: "r1" },
      { runId: "r1", stepId: "extract", correlation_id: "x", customer: "Synthetic Co" },
    ];
    for (const data of bad) assert.throws(() => parseJob(data), BadJobError, JSON.stringify(data));
  });

  test("the handler refuses a bad payload before touching anything", async () => {
    const deps = baseDeps();
    await assert.rejects(createJobHandler(deps)({ kind: "run", runId: "r1", extra: 1 }, { final: false }), BadJobError);
    assert.equal(deps.store.writes.length, 0);
  });

  test("the handler refuses folders inside a git work tree (rule 8)", () => {
    assert.throws(() => createJobHandler(baseDeps({ runsDir: join(process.cwd(), "runs") })), /inside the git repository/);
  });
});

describe("withJobLock", () => {
  test("runs the work, and lets go afterwards even if it throws", async () => {
    const dir = temp();
    assert.equal(await withJobLock(dir, "run-a", async () => 1), 1);
    await assert.rejects(withJobLock(dir, "run-a", async () => Promise.reject(new Error("boom"))), /boom/);
    assert.equal(existsSync(join(dir, "run-a.lock")), false);
  });

  test("a held lock makes the second caller wait for a retry", async () => {
    const dir = temp();
    let release!: () => void;
    const first = withJobLock(dir, "run-a", () => new Promise<void>((r) => (release = r)));
    await assert.rejects(withJobLock(dir, "run-a", async () => {}), JobBusyError);
    await assert.rejects(withJobLock(dir, "run-a", async () => {}, { pid: 999_999, isAlive: () => true }), JobBusyError);
    release();
    await first;
  });

  test("a lock left by a process that's gone is taken over", async () => {
    const dir = temp();
    writeFileSync(join(dir, "run-a.lock"), JSON.stringify({ pid: 999_999, at: "2026-11-03T00:00:00.000Z" }));
    assert.equal(await withJobLock(dir, "run-a", async () => "took over", { isAlive: () => false }), "took over");
  });

  test("an unreadable lock is treated as held", async () => {
    const dir = temp();
    writeFileSync(join(dir, "run-a.lock"), "{half");
    await assert.rejects(withJobLock(dir, "run-a", async () => {}, { isAlive: () => false }), JobBusyError);
  });

  test("keys are plain names", async () => {
    await assert.rejects(withJobLock(temp(), "../x", async () => {}), /plain|letters/);
  });
});

describe("withJobLock after review", () => {
  test("a lock left by an earlier process with this pid (a restarted container) is stale, not held", async () => {
    const dir = temp();
    writeFileSync(join(dir, "run-a.lock"), JSON.stringify({ pid: process.pid, token: "an-earlier-process", at: "2026-11-03T00:00:00.000Z" }));
    assert.equal(await withJobLock(dir, "run-a", async () => "took over"), "took over");
    assert.equal(existsSync(join(dir, "run-a.lock")), false);
  });

  test("two processes that both find a lock stale can't both take it", async () => {
    const dir = temp();
    writeFileSync(join(dir, "run-a.lock"), JSON.stringify({ pid: 999_999, token: "dead", at: "2026-11-03T00:00:00.000Z" }));
    const isAlive = (pid: number) => pid !== 999_999;
    let releaseB!: () => void;
    let b: Promise<void> | undefined;
    const a = withJobLock(dir, "run-a", async () => "a", {
      pid: 111,
      token: "process-a",
      isAlive,
      // B finds the same stale lock while A is deciding, and takes it first.
      onStale: () => {
        b = withJobLock(dir, "run-a", () => new Promise<void>((r) => (releaseB = r)), { pid: 222, token: "process-b", isAlive });
      },
    });
    await assert.rejects(a, JobBusyError);
    assert.match(readFileSync(join(dir, "run-a.lock"), "utf8"), /process-b/);
    releaseB();
    await b;
  });

  test("a breaker left by a crash is cleared after a minute, and a fresh one means wait", async () => {
    const dir = temp();
    const stale = () => writeFileSync(join(dir, "run-a.lock"), JSON.stringify({ pid: 999_999, token: "dead" }));
    stale();
    writeFileSync(join(dir, "run-a.lock.breaker"), "{}");
    await assert.rejects(withJobLock(dir, "run-a", async () => {}, { isAlive: () => false }), JobBusyError);
    const old = new Date(Date.now() - 120_000);
    utimesSync(join(dir, "run-a.lock.breaker"), old, old);
    assert.equal(await withJobLock(dir, "run-a", async () => "ok", { isAlive: () => false }), "ok");
  });

  test("finishing never removes a lock someone else now holds", async () => {
    const dir = temp();
    await withJobLock(dir, "run-a", async () => {
      writeFileSync(join(dir, "run-a.lock"), JSON.stringify({ pid: 1, token: "someone-else" }));
    });
    assert.ok(existsSync(join(dir, "run-a.lock")));
  });
});

describe("withJobLock names its holder by start signature (792)", () => {
  const lockAt = (dir: string, holder: Record<string, unknown>) => writeFileSync(join(dir, "run-a.lock"), JSON.stringify(holder));
  const take = (dir: string, options: Parameters<typeof withJobLock>[3]) => withJobLock(dir, "run-a", async () => "took over", options);
  const STARTED = Date.parse("2026-12-01T07:08:30.000Z");
  const alive = { isAlive: () => true, startedAt: STARTED };

  test("a dead pid: stale, whatever its signature", async () => {
    const dir = temp();
    lockAt(dir, { pid: 999_999, token: "old", at: "2026-12-01T07:00:00.000Z", start: "s1" });
    assert.equal(await take(dir, { isAlive: () => false, startOf: () => "s1", startedAt: STARTED }), "took over");
  });

  test("a live pid with the same signature: held", async () => {
    const dir = temp();
    lockAt(dir, { pid: 59, token: "old", at: "2026-12-01T07:00:00.000Z", start: "s1" });
    await assert.rejects(take(dir, { ...alive, startOf: () => "s1" }), JobBusyError);
  });

  test("a live pid with another signature is another process: stale, and taking it over is said once", async () => {
    const dir = temp();
    lockAt(dir, { pid: 59, token: "old", at: "2026-12-01T07:00:00.000Z", start: "s1" });
    const lines: string[] = [];
    assert.equal(await take(dir, { ...alive, startOf: (p) => (p === 59 ? "s2" : "me"), log: (l) => lines.push(l) }), "took over");
    assert.deepEqual(lines, ["Took over run-a's lock from process 59, which has stopped (its lock dates from 2026-12-01T07:00:00.000Z)."]);
  });

  test("a signature that can't be read now, or wasn't when written: held", async () => {
    const dir = temp();
    lockAt(dir, { pid: 59, token: "old", at: "2026-12-01T07:00:00.000Z", start: "s1" });
    await assert.rejects(take(dir, { ...alive, startOf: () => null }), JobBusyError);
    lockAt(dir, { pid: 59, token: "old", at: "2026-12-01T07:00:00.000Z", start: null });
    await assert.rejects(take(dir, { ...alive, startOf: () => "s2" }), JobBusyError);
  });

  test("a lock written before 792 is stale if older than this process, held if newer or undated", async () => {
    const dir = temp();
    lockAt(dir, { pid: 59, token: "old", at: "2026-12-01T07:08:29.000Z" });
    assert.equal(await take(dir, { ...alive, startOf: () => "s2" }), "took over");
    lockAt(dir, { pid: 59, token: "old", at: "2026-12-01T07:08:31.000Z" });
    await assert.rejects(take(dir, { ...alive, startOf: () => "s2" }), JobBusyError);
    lockAt(dir, { pid: 59, token: "old" });
    await assert.rejects(take(dir, { ...alive, startOf: () => "s2" }), JobBusyError);
  });

  test("an unreadable or half-written lock is held, whatever the signatures", async () => {
    const dir = temp();
    writeFileSync(join(dir, "run-a.lock"), "{half");
    const err = await take(dir, { isAlive: () => false, startOf: () => "s2", startedAt: Date.now() + 60_000 }).catch((e: unknown) => e);
    assert.ok(err instanceof JobBusyError);
    // Since 793 its age, from the file's time, travels too.
    assert.equal(err.holder.ours, false);
    assert.equal(err.holder.pid, undefined);
    assert.ok(err.holder.ageMs! >= 0 && err.holder.ageMs! < 60_000, String(err.holder.ageMs));
  });

  test("our own token is held, even with another signature, and the refusal says it is ours", async () => {
    const dir = temp();
    let release!: () => void;
    const first = withJobLock(dir, "run-a", () => new Promise<void>((r) => (release = r)));
    const err = await take(dir, { isAlive: () => true, startOf: () => "another", startedAt: Date.now() + 60_000 }).catch((e: unknown) => e);
    assert.ok(err instanceof JobBusyError);
    assert.equal(err.holder.ours, true);
    assert.equal(err.holder.pid, process.pid);
    release();
    await first;
  });

  test("a refusal carries the holder's pid and the lock's age", async () => {
    const dir = temp();
    lockAt(dir, { pid: 59, token: "old", at: new Date(Date.now() - 11 * 60_000).toISOString(), start: "s1" });
    const err = await take(dir, { ...alive, startOf: () => "s1" }).catch((e: unknown) => e);
    assert.ok(err instanceof JobBusyError);
    assert.equal(err.holder.pid, 59);
    assert.equal(err.holder.ours, false);
    assert.ok(err.holder.ageMs! >= 11 * 60_000 && err.holder.ageMs! < 12 * 60_000, String(err.holder.ageMs));
  });

  test("a new lock records this process's signature", async () => {
    const dir = temp();
    await withJobLock(dir, "run-a", async () => {
      assert.equal(JSON.parse(readFileSync(join(dir, "run-a.lock"), "utf8")).start, "mine");
    }, { startOf: () => "mine" });
  });

  test("two processes racing to take over a lock whose pid is someone else now: exactly one wins", async () => {
    const dir = temp();
    lockAt(dir, { pid: 59, token: "dead", at: "2026-12-01T07:00:00.000Z", start: "s1" });
    const startOf = (p: number) => (p === 59 ? "s2" : `p${p}`);
    let releaseB!: () => void;
    let b: Promise<void> | undefined;
    const a = withJobLock(dir, "run-a", async () => "a", {
      pid: 111,
      token: "process-a",
      isAlive: () => true,
      startOf,
      onStale: () => {
        b = withJobLock(dir, "run-a", () => new Promise<void>((r) => (releaseB = r)), { pid: 222, token: "process-b", isAlive: () => true, startOf });
      },
    });
    await assert.rejects(a, JobBusyError);
    assert.match(readFileSync(join(dir, "run-a.lock"), "utf8"), /process-b/);
    releaseB();
    await b;
  });
});

describe("startSignature reads this machine's processes", () => {
  test("a live process has one, the same each time; a pid nobody has, none", () => {
    const own = startSignature(process.pid);
    assert.ok(own, "this platform's reader found nothing");
    assert.equal(startSignature(process.pid), own);
    assert.equal(startSignature(0), null);
  });
});

describe("793: the Linux reading, ps's zone, and a lock file left cut", () => {
  const BOOT = "6f1c2b9e-0000-4000-8000-000000000001\n";
  // proc(5): field 21 itrealvalue is 0 here and field 22 starttime is 98765, so reading one field early is seen.
  const ORDINARY = "1234 (node) S 1 1234 1234 0 -1 4194560 1453 0 0 0 12 3 0 0 20 0 11 0 98765 1092616192 12345 18446744073709551615 1 1 0 0 0 0 0 4096 0 0 0 17 3 0 0 0 0 0\n";

  test("an ordinary stat line: field 22 with the boot id", () => {
    assert.equal(linuxStartSignature(ORDINARY, BOOT), "linux:6f1c2b9e-0000-4000-8000-000000000001:98765");
  });

  test("a command name holding \") \", spaces and nested brackets is counted from the last \")\"", () => {
    const odd = ORDINARY.replace("(node)", "(a) b (c) ) d)");
    assert.equal(linuxStartSignature(odd, BOOT), "linux:6f1c2b9e-0000-4000-8000-000000000001:98765");
  });

  test("a short line, a field 22 that isn't a number, no bracket or no boot id: none", () => {
    assert.equal(linuxStartSignature("1234 (node) S 1 1234 1234 0", BOOT), null);
    assert.equal(linuxStartSignature(ORDINARY.replace(" 98765 ", " 98x65 "), BOOT), null);
    assert.equal(linuxStartSignature("1234 node S", BOOT), null);
    assert.equal(linuxStartSignature(ORDINARY, "  \n"), null);
  });

  test("the same process after a reboot has another signature", () => {
    assert.notEqual(linuxStartSignature(ORDINARY, BOOT), linuxStartSignature(ORDINARY, "6f1c2b9e-0000-4000-8000-000000000002"));
  });

  test("ps is asked in UTC and the C locale, whatever this process's", () => {
    const seen: Array<NodeJS.ProcessEnv | undefined> = [];
    const spawn = ((_cmd: string, _args: string[], opts: { env?: NodeJS.ProcessEnv }) => (seen.push(opts.env), { status: 0, stdout: "Tue Dec  1 07:08:02 2026\n" })) as never;
    assert.equal(psStartSignature(42, spawn), "ps:Tue Dec  1 07:08:02 2026");
    assert.equal(seen[0]?.TZ, "UTC");
    assert.equal(seen[0]?.LC_ALL, "C");
  });

  test("the start line names the signature's kind only, or warns", () => {
    assert.equal(startSignatureLine("linux:6f1c2b9e:98765"), "This worker reads when a process started (by linux), so a lock left by a restart is taken over even when its pid now belongs to another process.");
    assert.equal(startSignatureLine("ps:Tue Dec  1 07:08:02 2026"), "This worker reads when a process started (by ps), so a lock left by a restart is taken over even when its pid now belongs to another process.");
    assert.doesNotMatch(startSignatureLine("linux:6f1c2b9e:98765"), /6f1c2b9e|98765/);
    assert.equal(startSignatureLine(null), "This worker can't read when a process started, so a lock left by a restart is held for as long as another process has the pid it names.");
  });

  test("an unparseable lock's limit is the heavy job's lock time", () => {
    assert.equal(CUT_LOCK_STALE_MS, HEAVY_LOCK_MS);
  });

  test("a write that fails after the file was made leaves no lock behind", async () => {
    const dir = temp();
    const full = () => {
      throw Object.assign(new Error("ENOSPC: no space left on device, write"), { code: "ENOSPC" });
    };
    await assert.rejects(withJobLock(dir, "run-a", async () => "ran", { write: full }), /ENOSPC/);
    assert.equal(existsSync(join(dir, "run-a.lock")), false);
    assert.equal(await withJobLock(dir, "run-a", async () => "ran"), "ran");
  });

  test("a cut lock is held while young, with its age from the file's time, and taken over once old, said once", async () => {
    const dir = temp();
    writeFileSync(join(dir, "run-a.lock"), "");
    const young = new Date(Date.now() - 5 * 60_000);
    utimesSync(join(dir, "run-a.lock"), young, young);
    const err = await withJobLock(dir, "run-a", async () => "took over").catch((e: unknown) => e);
    assert.ok(err instanceof JobBusyError);
    assert.ok(err.holder.ageMs! >= 5 * 60_000 && err.holder.ageMs! < 6 * 60_000, String(err.holder.ageMs));
    const old = new Date(Date.now() - 11 * 60_000);
    utimesSync(join(dir, "run-a.lock"), old, old);
    const lines: string[] = [];
    assert.equal(await withJobLock(dir, "run-a", async () => "took over", { log: (l) => lines.push(l) }), "took over");
    assert.equal(lines.length, 1);
    assert.match(lines[0]!, /^Took over run-a's lock, which couldn't be read and was last written /);
  });

  test("a cut lock rewritten while another takes it over is not taken: the re-check under the breaker uses the same rule", async () => {
    const dir = temp();
    writeFileSync(join(dir, "run-a.lock"), "{half");
    const old = new Date(Date.now() - 11 * 60_000);
    utimesSync(join(dir, "run-a.lock"), old, old);
    await assert.rejects(
      withJobLock(dir, "run-a", async () => "took over", { onStale: () => writeFileSync(join(dir, "run-a.lock"), "{half again") }),
      JobBusyError,
    );
    assert.equal(readFileSync(join(dir, "run-a.lock"), "utf8"), "{half again");
  });
});
