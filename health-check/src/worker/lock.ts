import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { closeSync, mkdirSync, openSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";

// One job at a time per run or link. The console gives every enqueue its own
// job id, so BullMQ will happily hand two jobs for the same run to two workers
// at once. Two engines on one run folder would interleave checkpoints, and two
// exchanges of one code would race to settle the link, so the second waits.
//
// The lock is a file made with O_EXCL, holding the owner's pid and a random
// token for this process. The token, not the pid, says a lock is ours: after a
// container restart the new process often has the same pid (1) as the one that
// died, and its locks must read as stale, not as held. A lock whose process is
// gone is taken over, but only while holding a second file, the breaker, so
// two processes that both find it stale can't both take it. This assumes one
// worker host, which is also what the token store's files assume.
//
// A live pid isn't enough to call a holder alive (DECISIONS.md 792): in a new
// container the dead holder's pid is some other process. So the lock also
// records when its holder started, as the platform says it, and a holder is
// alive only while its pid is alive with that same start. Unsure is held.

/** What a refused caller knows of the lock that turned it away, so the queue can tell a lock nobody is coming back for (DECISIONS.md 792). */
export type BusyHolder = { pid?: number; ageMs?: number; ours: boolean };

export class JobBusyError extends Error {
  /** The holder's pid, the lock's age when refused, and whether this process holds it. Unknown when the lock couldn't be read. */
  readonly holder: BusyHolder;
  constructor(key: string, holder: BusyHolder = { ours: false }) {
    super(`Another job is already working on ${key}. This one will be retried`);
    this.name = "JobBusyError";
    this.holder = holder;
  }
}

const KEY = /^[A-Za-z0-9][A-Za-z0-9_-]{0,120}$/;
const PROCESS_TOKEN = randomUUID();
/** Breaking a lock takes milliseconds, so a breaker this old was left by a crash. */
const BREAKER_STALE_MS = 60_000;

/**
 * How old a lock file that can't be parsed must be before it's taken over (DECISIONS.md 793): younger, another
 * process may be writing it this instant. The heavy job's lock time, HEAVY_LOCK_MS in bullmq.ts, which imports this file.
 */
export const CUT_LOCK_STALE_MS = 10 * 60_000;

/**
 * `start` is the holder's start signature: a string, null when it couldn't be read, and absent in a lock written
 * before decision 792. `cutAt` marks a lock file that couldn't be parsed, with its file's time (793).
 */
type Holder = { pid?: number; token?: string; at?: string; start?: string | null; cutAt?: number };

/**
 * When a pid started, as the platform says it, or null when it can't be read.
 * On Linux, /proc/<pid>/stat's start time (field 22, counted after the last
 * ")" since the command name may hold spaces and brackets) with the boot id,
 * which no process is spawned for. Elsewhere `ps`, which Linux never relies on.
 */
export function startSignature(pid: number): string | null {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  if (process.platform === "linux") {
    try {
      return linuxStartSignature(readFileSync(`/proc/${pid}/stat`, "utf8"), readFileSync("/proc/sys/kernel/random/boot_id", "utf8"));
    } catch {
      return null;
    }
  }
  return psStartSignature(pid);
}

/**
 * The signature from a /proc/<pid>/stat line and the boot id, or null (DECISIONS.md 793). proc(5) numbers the
 * fields from 1: (1) pid, (2) comm in brackets, (3) state, ... (21) itrealvalue, (22) starttime, in clock ticks
 * since boot. comm may hold spaces and brackets, so counting starts after the LAST ")": there, field 3 is the
 * 1st, and field 22 the 20th, fields[19]. The boot id makes ticks since boot mean one moment.
 */
export function linuxStartSignature(stat: string, bootId: string): string | null {
  const close = stat.lastIndexOf(")");
  const boot = bootId.trim();
  if (close < 0 || !boot) return null;
  const started = stat.slice(close + 1).trim().split(/\s+/)[19];
  return started && /^\d+$/.test(started) ? `linux:${boot}:${started}` : null;
}

/**
 * `ps`'s start time, asked in one time zone and one locale (DECISIONS.md 793): lstart is printed in the asking
 * process's, so two processes that differ in either would read different starts for the same live holder.
 */
export function psStartSignature(pid: number, spawn: typeof spawnSync = spawnSync): string | null {
  try {
    const ps = spawn("ps", ["-o", "lstart=", "-p", String(pid)], { encoding: "utf8", timeout: 5_000, env: { ...process.env, TZ: "UTC", LC_ALL: "C" } });
    const started = ps.status === 0 ? String(ps.stdout).trim() : "";
    return started ? `ps:${started}` : null;
  } catch {
    return null;
  }
}

/** The worker's start line on whether it can tell its own process from another with its pid (DECISIONS.md 793). Only the kind, never the value. */
export function startSignatureLine(signature: string | null): string {
  if (signature === null) return "This worker can't read when a process started, so a lock left by a restart is held for as long as another process has the pid it names.";
  return `This worker reads when a process started (by ${signature.startsWith("linux:") ? "linux" : "ps"}), so a lock left by a restart is taken over even when its pid now belongs to another process.`;
}

/** This process's own signature never changes, so it's read once. */
let ownStart: string | null | undefined;
const startOf = (pid: number): string | null => {
  if (pid !== process.pid) return startSignature(pid);
  if (ownStart === undefined) ownStart = startSignature(pid);
  return ownStart;
};

function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    // EPERM: it exists, but belongs to someone else.
    return (err as NodeJS.ErrnoException).code === "EPERM";
  }
}

export type LockOptions = {
  /** Tests only: stand in for another process. */
  pid?: number;
  token?: string;
  isAlive?: (pid: number) => boolean;
  /** Tests only: stands in for reading a pid's start signature. */
  startOf?: (pid: number) => string | null;
  /** Tests only: when this process started, in ms; a lock written before 792 is stale only if it is older. */
  startedAt?: number;
  /** Tests only: called after a lock is found stale and before it's taken over. */
  onStale?: () => void;
  /** Where the one line saying a lock was taken over from a process that is gone goes. */
  log?: (line: string) => void;
  /** Tests only: how old an unparseable lock file must be to be stale; CUT_LOCK_STALE_MS otherwise. */
  cutStaleMs?: number;
  /** Tests only: stands in for writing the lock into the file just made, so a failed write can be seen. */
  write?: (fd: number, text: string) => void;
};

export async function withJobLock<T>(dir: string, key: string, work: () => Promise<T>, options: LockOptions = {}): Promise<T> {
  if (!KEY.test(key)) throw new Error("A lock key is letters, digits, hyphens and underscores only");
  const pid = options.pid ?? process.pid;
  const token = options.token ?? PROCESS_TOKEN;
  const isAlive = options.isAlive ?? alive;
  const readStart = options.startOf ?? startOf;
  const startedAt = options.startedAt ?? Date.now() - process.uptime() * 1000;
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const path = join(dir, `${key}.lock`);
  const breaker = join(dir, `${key}.lock.breaker`);
  const mine = JSON.stringify({ pid, token, at: new Date().toISOString(), start: readStart(pid) });
  const cutStaleMs = options.cutStaleMs ?? CUT_LOCK_STALE_MS;
  const write = options.write ?? ((fd: number, text: string) => writeFileSync(fd, text));

  const create = (file: string): boolean => {
    let fd: number;
    try {
      fd = openSync(file, "wx", 0o600);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== "EEXIST") throw err;
      return false;
    }
    try {
      write(fd, mine);
    } catch (err) {
      // A write that fails (a full disk) mustn't leave an empty lock behind (DECISIONS.md 793).
      closeSync(fd);
      rmSync(file, { force: true });
      throw err;
    }
    closeSync(fd);
    return true;
  };
  const read = (file: string): Holder | null => {
    let text: string;
    let mtimeMs: number;
    try {
      text = readFileSync(file, "utf8");
      mtimeMs = statSync(file).mtimeMs;
    } catch {
      // Gone, or unreadable: treat as held, and let the retry look again.
      return null;
    }
    try {
      const parsed: unknown = JSON.parse(text);
      if (typeof parsed === "object" && parsed !== null) return parsed as Holder;
    } catch {
      // Half-written: below.
    }
    return { cutAt: mtimeMs };
  };
  // Held by this process, or by another one that's still running. A lock of
  // this pid with someone else's token is an earlier process's, and is stale.
  // A live pid is the holder only if it started when the lock says (792).
  const stale = (holder: Holder | null): boolean => {
    // A lock that can't be parsed is held while young, since it may be being written, and stale once old (793).
    if (holder?.cutAt !== undefined) return Date.now() - holder.cutAt > cutStaleMs;
    if (holder === null || typeof holder.pid !== "number" || holder.token === token) return false;
    if (holder.pid === pid || !isAlive(holder.pid)) return true;
    if (!("start" in holder)) {
      // Written before 792: only an earlier process could have, if it's older than this one.
      const at = typeof holder.at === "string" ? Date.parse(holder.at) : NaN;
      return Number.isFinite(at) && at < startedAt;
    }
    // Unread when written, or unreadable now: unsure, so held.
    if (typeof holder.start !== "string") return false;
    const now = readStart(holder.pid);
    return now !== null && now !== holder.start;
  };
  const busy = (holder: Holder | null): JobBusyError => {
    const at = typeof holder?.at === "string" ? Date.parse(holder.at) : (holder?.cutAt ?? NaN);
    return new JobBusyError(key, {
      ...(typeof holder?.pid === "number" ? { pid: holder.pid } : {}),
      // A file's time can run a hair ahead of the clock read after it.
      ...(Number.isFinite(at) ? { ageMs: Math.max(0, Date.now() - at) } : {}),
      ours: holder?.token === token,
    });
  };

  if (!create(path)) {
    const seen = read(path);
    if (!stale(seen)) throw busy(seen);
    options.onStale?.();
    try {
      if (statSync(breaker).mtimeMs < Date.now() - BREAKER_STALE_MS) rmSync(breaker, { force: true });
    } catch {
      // No breaker: the usual case.
    }
    // Another process is taking it over now, so the old lock's age says nothing of who holds it next.
    if (!create(breaker)) throw new JobBusyError(key);
    try {
      // Only the stale lock we saw is removed. If someone took it over meanwhile, it's theirs.
      const now = read(path);
      if (now?.token !== seen!.token || now?.pid !== seen!.pid || now?.cutAt !== seen!.cutAt || !stale(now)) throw busy(now);
      rmSync(path, { force: true });
      if (!create(path)) throw busy(read(path));
    } finally {
      rmSync(breaker, { force: true });
    }
    options.log?.(
      seen!.cutAt !== undefined
        ? `Took over ${key}'s lock, which couldn't be read and was last written ${new Date(seen!.cutAt).toISOString()}.`
        : `Took over ${key}'s lock from process ${seen!.pid}, which has stopped (its lock dates from ${seen!.at ?? "an unknown time"}).`,
    );
  }
  try {
    return await work();
  } finally {
    // Only our own lock is removed, never one another process took over from us.
    if (read(path)?.token === token) rmSync(path, { force: true });
  }
}
