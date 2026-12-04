import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { poolErrorCode, watchPoolErrors, type WatchedPool } from "../postgres-store.ts";

// A connection the database or a pooler ends never stops the worker (KAN-158).
// pg's Pool and Client are EventEmitters: an "error" with no listener throws,
// which in the worker ends the process.

const SECRET = "postgres://worker:hunter2@db.example.com/console";

describe("a database connection that fails under the worker", () => {
  test("an idle client's failure, raised by the pool, is logged by its code and doesn't throw", () => {
    const pool = new EventEmitter();
    assert.throws(() => pool.emit("error", new Error("unwatched")), "unwatched, Node throws: the crash this prevents");
    const lines: string[] = [];
    watchPoolErrors(pool as unknown as WatchedPool, (l) => lines.push(l));
    pool.emit("error", Object.assign(new Error(`terminating connection to ${SECRET}`), { code: "57P01" }));
    assert.deepEqual(lines, ["A database connection in the pool failed (57P01), so it is dropped and the next query opens another."]);
  });

  test("a checked-out client's own failure (a free scan's lock connection between queries) is logged and doesn't throw", () => {
    const pool = new EventEmitter();
    const lines: string[] = [];
    watchPoolErrors(pool as unknown as WatchedPool, (l) => lines.push(l));
    const client = new EventEmitter();
    pool.emit("connect", client);
    client.emit("error", new Error(`Connection terminated unexpectedly ${SECRET}`));
    client.emit("error", Object.assign(new Error("reset"), { code: "ECONNRESET" }));
    assert.deepEqual(lines, [
      "A database connection in use failed (no code), so it is dropped and the next query opens another.",
      "A database connection in use failed (ECONNRESET), so it is dropped and the next query opens another.",
    ]);
    assert.ok(!lines.join("\n").includes("hunter2") && !lines.join("\n").includes("example.com"), "never the message");
  });

  test("an idle client's failure, raised on the client and then by the pool, is said once", () => {
    const pool = new EventEmitter();
    const lines: string[] = [];
    watchPoolErrors(pool as unknown as WatchedPool, (l) => lines.push(l));
    const client = new EventEmitter();
    pool.emit("connect", client);
    const err = Object.assign(new Error("gone"), { code: "57P01" });
    client.emit("error", err);
    pool.emit("error", err);
    assert.equal(lines.length, 1);
  });

  test("only a code is ever said; a pool without events (a test's) is left alone", () => {
    assert.equal(poolErrorCode({ code: "postgres://x" }), "no code");
    assert.equal(poolErrorCode(null), "no code");
    assert.doesNotThrow(() => watchPoolErrors({}, () => {}));
  });
});
