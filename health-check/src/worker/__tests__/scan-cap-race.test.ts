import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { beginAuthorisation, createConnectLink } from "../../connect/link.ts";
import type { Transport, TransportRequest, TransportResponse } from "../../salesforce/transport.ts";
import { FAKE, FakeTokenEndpoint } from "../../testing/fake-oauth.ts";
import { sealConnectSecret } from "../connect-crypto.ts";
import { PostgresWorkerStore, SCAN_LOCK_SQL, type SqlClient, type SqlPool, type SqlResult } from "../postgres-store.ts";
import { ORG_AWAITING_CONNECT, ScanLockBusy } from "../types.ts";
import { createJobHandler } from "../worker.ts";
import { baseDeps, consoleRun, oauthClient, runInput } from "./helpers.ts";

// One free scan per org every 30 days (DECISIONS.md 610) under connects of one
// org at once (KAN-158). The cap's check and the scan's mark are one step under
// the org's lock, so of N at once exactly one connects, and every other is
// refused in the cap's own words, its tokens revoked and nothing read.

const NOW = new Date("2026-11-20T12:00:00.000Z");
const ORG15 = FAKE.orgId.slice(0, 15);
const once = { final: false };
const REFUSED = "This Salesforce org had a free Barometer Scan in the last 30 days. You can run another after 20 Dec 2026, or talk to us about a plan that scans every month.";

/** The prospect's org: answers the read-only check, and can be taken down to stop a connect part-way. */
class Org implements Transport {
  readonly requests: TransportRequest[] = [];
  down = false;
  /** Run once, part-way through a connect's reads: what happens elsewhere meanwhile. */
  during: (() => Promise<void>) | undefined;
  async send(request: TransportRequest): Promise<TransportResponse> {
    if (this.down) throw new Error("socket hang up");
    if (this.during) await this.during();
    this.requests.push(request);
    const url = new URL(request.url);
    const ok = (json: unknown): TransportResponse => ({ status: 200, header: () => null, text: JSON.stringify(json) });
    if (url.pathname === "/services/data/") return ok([{ version: "68.0" }]);
    if (url.pathname.endsWith("/limits")) return ok({ DailyApiRequests: { Max: 15000, Remaining: 14000 } });
    // A read that takes a moment, so connects of one org overlap as they would on a busy worker.
    await new Promise((resolve) => setTimeout(resolve, 5));
    return ok({ records: [], totalSize: 0, done: true });
  }
  /** The access tokens the org was read with. */
  readers(): Set<string> {
    return new Set(this.requests.map((r) => r.headers.Authorization ?? r.headers.authorization ?? ""));
  }
}

type Deps = ReturnType<typeof baseDeps>;

function world(store?: (deps: Deps) => void) {
  const fake = new FakeTokenEndpoint();
  const org = new Org();
  const deps = baseDeps({ oauthTransport: fake, dataTransport: org, now: () => NOW });
  store?.(deps);
  return { fake, org, deps, handle: createJobHandler(deps) };
}

/** A free scan awaiting its org, and its link signed in at the fake and sealed as the console seals it. */
function scan(w: ReturnType<typeof world>, i: number): { runId: string; linkId: string; name: string } {
  const runId = `hc-2026-11-20-${String(i + 1).padStart(8, "0")}`;
  w.deps.store.addRun(runInput({ run: consoleRun({ id: runId, orgId: ORG_AWAITING_CONNECT, product: "scan", startedAt: new Date(NOW.getTime() - 3_600_000).toISOString() }) }));
  const name = `scan-${i}`;
  const { link } = createConnectLink({ baseUrl: "https://console.example.com", customerRef: `SCAN-${i}`, connectionName: name, createdBy: "self-serve (no approval)" });
  const begun = beginAuthorisation(link, oauthClient);
  const code = w.fake.issueCode(begun.authorisationUrl);
  w.deps.store.addLink(link, "pending", { pending: sealConnectSecret(JSON.stringify(begun.pending), w.deps.connectKey, link.id), code: sealConnectSecret(code, w.deps.connectKey, link.id) }, runId);
  return { runId, linkId: link.id, name };
}

const revocations = (fake: FakeTokenEndpoint): number => fake.requests.filter((r) => new URL(r.url).pathname === "/services/oauth2/revoke").length;

/** Eight connects of one org delivered at once, as a worker with HC_WORKER_CONCURRENCY=8 would. */
async function eightAtOnce(w: ReturnType<typeof world>) {
  const scans = Array.from({ length: 8 }, (_, i) => scan(w, i));
  const outcomes = await Promise.all(scans.map((s) => w.handle({ kind: "connect", linkId: s.linkId }, once)));
  const winners = scans.filter((_, i) => outcomes[i]!.outcome === "connected");
  const losers = scans.filter((_, i) => outcomes[i]!.outcome !== "connected");
  assert.equal(winners.length, 1, `exactly one connects: ${outcomes.map((o) => o.outcome).join(", ")}`);
  assert.equal(losers.length, 7);
  for (const l of losers) {
    const held = w.deps.store.links.get(l.linkId)!;
    assert.equal(held.state, "refused");
    assert.equal(held.reason, REFUSED, "refused in the cap's own words");
    assert.equal(w.deps.tokens.has(l.name), false, "a loser keeps no tokens");
    assert.equal(w.deps.store.runs.get(l.runId)!.run.orgId, ORG_AWAITING_CONNECT, "a loser's scan doesn't take the org");
  }
  assert.equal(revocations(w.fake), 7, "each loser revoked what it was given");
  assert.equal(w.fake.liveRefreshTokens(), 1, "only the scan's grant is live at Salesforce");
  const winner = await w.deps.tokens.load(winners[0]!.name);
  assert.deepEqual([...w.org.readers()], [`Bearer ${winner.accessToken}`], "the org was read by the scan alone");
}

describe("one free scan per org when connects of it arrive at once (KAN-158)", () => {
  test("eight at once: exactly one connects; seven are refused with the cap's words, revoked, and read nothing", async () => {
    await eightAtOnce(world());
  });

  test("a stop between the check and the mark, another connect of the org meanwhile, then the redelivery: one scan, the redelivery refused and revoked", async () => {
    const w = world();
    const a = scan(w, 0);
    const b = scan(w, 1);
    // A's first delivery checks the cap, stores its tokens, and stops before its link is marked.
    w.org.down = true;
    await assert.rejects(w.handle({ kind: "connect", linkId: a.linkId }, once), /socket hang up/);
    w.org.down = false;
    assert.equal(w.deps.tokens.has(a.name), true, "the stopped delivery's tokens wait for its retry");
    assert.equal(w.deps.store.links.get(a.linkId)!.state, "pending", "and the org isn't marked");
    // Unmarked, the org may be scanned by another link, which connects.
    assert.equal((await w.handle({ kind: "connect", linkId: b.linkId }, once)).outcome, "connected");
    const readsBefore = w.org.requests.length;
    const revokedBefore = revocations(w.fake);
    // BullMQ redelivers A: it finds its own tokens, checks again under the lock, and loses.
    const again = await w.handle({ kind: "connect", linkId: a.linkId }, once);
    assert.equal(again.outcome, "refused");
    assert.equal(w.deps.store.links.get(a.linkId)!.reason, REFUSED);
    assert.equal(w.deps.tokens.has(a.name), false);
    assert.equal(revocations(w.fake), revokedBefore + 1, "the tokens it had stored are revoked");
    assert.equal(w.org.requests.length, readsBefore, "and nothing more is read");
    assert.equal(w.fake.liveRefreshTokens(), 1);
    const used = [...w.deps.store.links.values()].filter((l) => l.state === "used");
    assert.deepEqual(used.map((l) => l.link.id), [b.linkId], "one scan of the org");
  });

  test("a stop between the check and the mark, then the redelivery alone: the scan connects, never refused as its own duplicate", async () => {
    const w = world();
    const a = scan(w, 0);
    w.org.down = true;
    await assert.rejects(w.handle({ kind: "connect", linkId: a.linkId }, once));
    w.org.down = false;
    const again = await w.handle({ kind: "connect", linkId: a.linkId }, once);
    assert.equal(again.outcome, "connected", again.detail);
    assert.equal(w.deps.store.links.get(a.linkId)!.state, "used");
    assert.equal(revocations(w.fake), 0);
    // And a scan after it is refused.
    const c = scan(w, 2);
    assert.equal((await w.handle({ kind: "connect", linkId: c.linkId }, once)).outcome, "refused");
  });

  test("a connect that can't have the lock in time is refused as a cap it couldn't check, revoked, and reads nothing", async () => {
    const w = world((deps) => (deps.store.scanLockWaitMs = 20));
    const a = scan(w, 0);
    let free!: () => void;
    const held = w.deps.store.withScanLock(ORG15, () => new Promise<void>((resolve) => (free = resolve)));
    const outcome = await w.handle({ kind: "connect", linkId: a.linkId }, once);
    free();
    await held;
    assert.equal(outcome.outcome, "refused");
    assert.match(w.deps.store.links.get(a.linkId)!.reason!, /^We couldn't check whether this Salesforce org has had a free scan recently, so we disconnected it and read nothing\./);
    assert.equal(revocations(w.fake), 1);
    assert.equal(w.org.requests.length, 0);
    assert.ok(w.deps.lines.includes("The free-scan cap couldn't be checked: another connect of the org held it too long"));
  });

  test("the lock lost mid-work (memory store, as a dropped connection): the mark fails, the connect is refused and revoked, and the one that got in meanwhile is the only scan", async () => {
    const w = world();
    const a = scan(w, 0);
    const b = scan(w, 1);
    let bOutcome: string | undefined;
    w.org.during = async () => {
      w.org.during = undefined;
      assert.equal(w.deps.store.loseScanLock(ORG15), true);
      bOutcome = (await w.handle({ kind: "connect", linkId: b.linkId }, once)).outcome;
    };
    const outcome = await w.handle({ kind: "connect", linkId: a.linkId }, once);
    assert.equal(bOutcome, "connected");
    assert.equal(outcome.outcome, "refused");
    assert.equal(w.deps.store.links.get(a.linkId)!.reason, "We connected, but couldn't record it, so we disconnected to be safe. Start again from the link.");
    assert.equal(w.deps.tokens.has(a.name), false);
    assert.equal(w.fake.liveRefreshTokens(), 1);
    assert.deepEqual([...w.deps.store.links.values()].filter((l) => l.state === "used").map((l) => l.link.id), [b.linkId]);
  });

  test("a paid run's connect takes no lock", async () => {
    const w = world();
    const s = scan(w, 0);
    w.deps.store.runs.get(s.runId)!.run.product = "barometer";
    assert.equal((await w.handle({ kind: "connect", linkId: s.linkId }, once)).outcome, "connected");
    assert.equal(w.deps.store.writes.filter((x) => x.method === "withScanLock").length, 0);
  });
});

/**
 * Postgres's transaction-scoped advisory locks, as far as the store uses them:
 * pg_try_advisory_xact_lock takes the key if no other connection's open
 * transaction holds it, and the key goes when that transaction ends or its
 * connection is closed.
 */
class LockingPool implements SqlPool {
  readonly held = new Map<string, number>();
  readonly statements: Array<{ conn: number; text: string; values?: unknown[] }> = [];
  open = 0;
  most = 0;
  failRollback = false;
  destroyed = 0;
  /** Connections Postgres has ended: their locks are gone and every query on them throws. */
  readonly dead = new Set<number>();
  #next = 0;
  /** As the pooler or Postgres ending an idle transaction: the holder of `key` loses it and its connection. */
  kill(key: string): number | undefined {
    const conn = this.held.get(key);
    if (conn === undefined) return undefined;
    this.dead.add(conn);
    for (const [k, by] of this.held) if (by === conn) this.held.delete(k);
    return conn;
  }
  async query(): Promise<SqlResult> {
    throw new Error("the lock is only taken on a connection of its own");
  }
  async connect(): Promise<SqlClient & { release(destroy?: boolean): void }> {
    const conn = ++this.#next;
    this.open++;
    this.most = Math.max(this.most, this.open);
    const end = () => {
      for (const [key, by] of this.held) if (by === conn) this.held.delete(key);
    };
    return {
      query: async (text: string, values?: unknown[]) => {
        if (this.dead.has(conn)) throw Object.assign(new Error("Connection terminated unexpectedly"), { code: "57P01" });
        this.statements.push({ conn, text, values });
        if (text === SCAN_LOCK_SQL) {
          const key = String(values![0]);
          const by = this.held.get(key);
          if (by !== undefined && by !== conn) return { rows: [{ got: false }], rowCount: 1 };
          this.held.set(key, conn);
          return { rows: [{ got: true }], rowCount: 1 };
        }
        if (text === "ROLLBACK" || text === "COMMIT") {
          if (this.failRollback) throw new Error("connection lost");
          end();
        }
        return { rows: [], rowCount: text.startsWith("UPDATE") ? 1 : 0 };
      },
      release: (destroy?: boolean) => {
        this.open--;
        if (destroy) {
          this.destroyed++;
          end();
        }
      },
    };
  }
}

const tick = () => new Promise<void>((resolve) => setTimeout(resolve, 1));

/**
 * The memory store with Postgres's lock: the lock, and the mark's statements in
 * its transaction, go to the fake pool; the memory store keeps the link's state,
 * written only once the mark's COMMIT on the lock's connection has gone through.
 */
function throughPostgresLock(deps: Deps, pg: PostgresWorkerStore): void {
  const memory = deps.store;
  const markInMemory = memory.markLinkUsed.bind(memory);
  memory.withScanLock = (org, work) =>
    pg.withScanLock(org, (scope) =>
      work({
        markLinkUsed: async (linkId, connected, host) => {
          await scope.markLinkUsed(linkId, connected, host);
          await markInMemory(linkId, connected, host);
        },
      }),
    );
  // Outside the lock nothing marks a scan's link: every mark must come through the scope above.
  memory.markLinkUsed = async () => assert.fail("a free scan's link was marked outside its lock");
}

describe("the Postgres store's free-scan lock (KAN-158)", () => {
  test("eight connects of one org at once through the advisory lock: exactly one connects", async () => {
    const pool = new LockingPool();
    const pg = new PostgresWorkerStore(pool, { sleep: tick });
    // Every other table as the memory store keeps it; the lock is Postgres's.
    await eightAtOnce(world((deps) => throughPostgresLock(deps, pg)));
    assert.equal(pool.held.size, 0, "nothing is left holding the lock");
    assert.equal(pool.open, 0, "and every connection is back");
    assert.deepEqual(new Set(pool.statements.filter((s) => s.text === SCAN_LOCK_SQL).map((s) => s.values![0])), new Set([ORG15]), "keyed by the 15-character org id");
  });

  test("takes the lock in a transaction, runs the work holding it, and ends the transaction", async () => {
    const pool = new LockingPool();
    const store = new PostgresWorkerStore(pool, { sleep: tick });
    const result = await store.withScanLock(ORG15, async () => {
      assert.equal(pool.held.get(ORG15), 1);
      return "done";
    });
    assert.equal(result, "done");
    assert.deepEqual(pool.statements.map((s) => s.text), ["BEGIN", SCAN_LOCK_SQL, "ROLLBACK"]);
    assert.equal(pool.held.size, 0);
  });

  test("a waiter holds no connection while it waits, and goes on once the holder lets go", async () => {
    const pool = new LockingPool();
    const store = new PostgresWorkerStore(pool, { sleep: tick });
    let free!: () => void;
    const order: string[] = [];
    const first = store.withScanLock(ORG15, () => new Promise<void>((resolve) => (free = () => (order.push("first"), resolve()))));
    const second = store.withScanLock(ORG15, async () => void order.push("second"));
    for (let i = 0; i < 5; i++) await tick();
    assert.equal(pool.open, 1, "only the holder's connection is out");
    free();
    await Promise.all([first, second]);
    assert.deepEqual(order, ["first", "second"]);
    assert.equal(pool.held.size, 0);
  });

  test("work that throws still lets go; a transaction that can't be ended closes its connection, which takes the lock with it", async () => {
    const pool = new LockingPool();
    const store = new PostgresWorkerStore(pool, { sleep: tick });
    await assert.rejects(store.withScanLock(ORG15, async () => Promise.reject(new Error("stopped part-way"))), /stopped part-way/);
    assert.equal(pool.held.size, 0);
    pool.failRollback = true;
    await store.withScanLock(ORG15, async () => {});
    assert.equal(pool.destroyed, 1);
    assert.equal(pool.held.size, 0);
  });

  test("the happy path writes the mark in the lock's transaction and commits it exactly once", async () => {
    const pool = new LockingPool();
    const pg = new PostgresWorkerStore(pool, { sleep: tick });
    const w = world((deps) => throughPostgresLock(deps, pg));
    const s = scan(w, 0);
    assert.equal((await w.handle({ kind: "connect", linkId: s.linkId }, once)).outcome, "connected");
    const lockConn = pool.statements.find((x) => x.text === SCAN_LOCK_SQL)!.conn;
    const onLock = pool.statements.filter((x) => x.conn === lockConn).map((x) => x.text.split(" ").slice(0, 2).join(" "));
    assert.deepEqual(onLock, ["BEGIN", "SELECT pg_try_advisory_xact_lock(hashtext('hc-free-scan'),", 'UPDATE "HealthCheckConnectLink"', 'UPDATE "HealthCheckRun"', "SAVEPOINT link_instance_host", 'UPDATE "HealthCheckConnectLink"', "RELEASE SAVEPOINT", "COMMIT"]);
    assert.equal(pool.statements.filter((x) => x.text === "COMMIT").length, 1);
    assert.equal(w.deps.store.writes.filter((x) => x.method === "markLinkUsed").length, 1);
    assert.equal(pool.held.size, 0);
    assert.equal(pool.open, 0);
  });

  test("the lock's connection dies mid-work: the mark fails, the connect is refused and revoked, and a connect that got in meanwhile is the only scan", async () => {
    const pool = new LockingPool();
    const pg = new PostgresWorkerStore(pool, { sleep: tick });
    const w = world((deps) => throughPostgresLock(deps, pg));
    const a = scan(w, 0);
    const b = scan(w, 1);
    let bOutcome: string | undefined;
    // During A's read-only check, Postgres ends A's idle transaction; B then connects in full.
    w.org.during = async () => {
      w.org.during = undefined;
      assert.notEqual(pool.kill(ORG15), undefined, "A held the lock");
      bOutcome = (await w.handle({ kind: "connect", linkId: b.linkId }, once)).outcome;
    };
    const outcome = await w.handle({ kind: "connect", linkId: a.linkId }, once);
    assert.equal(bOutcome, "connected");
    assert.equal(outcome.outcome, "refused");
    assert.equal(w.deps.store.links.get(a.linkId)!.reason, "We connected, but couldn't record it, so we disconnected to be safe. Start again from the link.");
    assert.equal(w.deps.tokens.has(a.name), false);
    assert.equal(w.deps.store.runs.get(a.runId)!.run.orgId, ORG_AWAITING_CONNECT, "A's scan doesn't take the org");
    assert.deepEqual([...w.deps.store.links.values()].filter((l) => l.state === "used").map((l) => l.link.id), [b.linkId], "one scan of the org");
    assert.equal(w.fake.liveRefreshTokens(), 1, "only B's grant is live");
    assert.equal(pool.held.size, 0);
  });

  test("gives up with ScanLockBusy after its wait, before the work starts", async () => {
    const pool = new LockingPool();
    const store = new PostgresWorkerStore(pool, { sleep: tick, scanLockWaitMs: 10 });
    let free!: () => void;
    const holder = store.withScanLock(ORG15, () => new Promise<void>((resolve) => (free = resolve)));
    let ran = false;
    await assert.rejects(store.withScanLock(ORG15, async () => void (ran = true)), ScanLockBusy);
    assert.equal(ran, false);
    free();
    await holder;
  });
});
