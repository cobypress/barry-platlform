import { after, before, describe, test } from "node:test";
import assert from "node:assert/strict";
import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createServer } from "node:net";
import { HEALTH_CHECK_QUEUE, runQueuer, startQueueWorker, type BullModule } from "../bullmq.ts";
import type { JobHandler } from "../worker.ts";

// A free scan's run behind a paid run (KAN-158), on real BullMQ and a real
// Redis: a redis-server of this test's own, on a free port, saving nothing, so
// no other Redis is touched. BullMQ isn't one of the engine's dependencies
// (`hc worker` loads it at start), so without it installed beside the engine,
// or without a redis-server on the PATH, this skips and says why. The same
// order is proved without either in heavy-gate.test.ts.

const loadBull = async (): Promise<BullModule | null> => {
  const name = "bullmq";
  try {
    return (await import(name)) as BullModule;
  } catch {
    return null;
  }
};

const hasRedisServer = (): boolean => spawnSync("redis-server", ["--version"], { stdio: "ignore" }).status === 0;

const freePort = (): Promise<number> =>
  new Promise((resolve, reject) => {
    const server = createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address() as { port: number };
      server.close(() => resolve(port));
    });
  });

const bull = await loadBull();
const skip = !bull ? "bullmq isn't installed beside the engine" : !hasRedisServer() ? "no redis-server on the PATH" : false;

describe("a free scan's run waits behind a paid run, on BullMQ and Redis (KAN-158)", { skip }, () => {
  let redis: ChildProcess | undefined;
  let url = "";

  before(async () => {
    const port = await freePort();
    redis = spawn("redis-server", ["--port", String(port), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no"], { stdio: ["ignore", "pipe", "ignore"] });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("redis-server didn't start in 10 seconds")), 10_000);
      redis!.stdout!.on("data", (chunk: Buffer) => {
        if (/Ready to accept connections/.test(chunk.toString())) {
          clearTimeout(timer);
          resolve();
        }
      });
      redis!.once("exit", () => reject(new Error("redis-server stopped")));
    });
    url = `redis://127.0.0.1:${port}`;
  });

  after(() => {
    redis?.kill("SIGKILL");
  });

  test("queued first, the scan still starts after the paid run queued after it", { timeout: 60_000 }, async () => {
    const connection = { host: "127.0.0.1", port: Number(new URL(url).port), maxRetriesPerRequest: null };
    const queue = new bull!.Queue(HEALTH_CHECK_QUEUE, { connection });
    // Both waiting before any worker starts: the scan as the worker queues it, then a paid run as the console does.
    await runQueuer(queue, () => 1)("free", { scan: true });
    await queue.add("health-check-run", { kind: "run", runId: "paid" }, { attempts: 3, backoff: { type: "exponential", delay: 30_000 }, removeOnComplete: true, removeOnFail: 200, priority: 10, jobId: "run-paid-1" });
    const started: string[] = [];
    let done!: () => void;
    const both = new Promise<void>((resolve) => (done = resolve));
    const handler: JobHandler = async (data) => {
      started.push((data as { runId: string }).runId);
      if (started.length === 2) done();
      return { outcome: "done", detail: "" };
    };
    // One at a time on the console's queue too, so the order taken is the queue's alone.
    const workers = startQueueWorker(bull!, handler, { redisUrl: url, concurrency: 1, log: () => {} });
    try {
      await both;
      assert.deepEqual(started, ["paid", "free"]);
    } finally {
      await workers.close();
      await queue.close();
    }
  });
});
