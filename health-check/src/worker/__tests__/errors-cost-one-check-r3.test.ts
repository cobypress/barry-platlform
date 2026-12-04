import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createJobHandler } from "../worker.ts";
import { baseDeps, consoleRun, RUN_ID, runInput, syntheticConnection } from "./helpers.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { loadRecording, ReplayTransport } from "../../testing/replay.ts";
import { ORG_ID } from "../../testing/synthetic-org.ts";
import { isUnavailable, lastDelivery, SalesforceError } from "../../salesforce/client.ts";
import { refusalReason } from "../../extract/types.ts";
import { refusalSpans } from "../../salesforce/refusal-words.ts";
import { ABANDONED_LOCK_REASON, HEAVY_LOCK_MS, HEAVY_QUEUE, LAST_TRY_LOST_REASON, lostForGood, lostRecorder, startQueueWorker, type BullModule, type QueueJob, type QueueWorker } from "../bullmq.ts";
import { JobBusyError } from "../lock.ts";
import { AGAIN_FILE, lossLooksLikeOutage } from "../run-job.ts";
import { keepRefused } from "../../engine/run.ts";
import type { RefusedRead, Run } from "../../schemas/index.ts";
import type { Transport, TransportRequest, TransportResponse } from "../../salesforce/transport.ts";
import type { Finding } from "../../schemas/index.ts";

// Review round 3 of decision 702: a run whose last delivery never reaches the
// engine is recorded, not left extracting; a whole Metadata API outage on the
// last delivery isn't released to a customer, and isn't called a refusal.

const ON = { on: true };
const soql = (r: TransportRequest): string => {
  try {
    return new URL(r.url).searchParams.get("q") ?? "";
  } catch {
    return "";
  }
};
const isSoap = (r: TransportRequest): boolean => Boolean(r.headers?.SOAPAction);
const body = (status: number, errorCode: string): TransportResponse => ({ status, header: () => null, text: JSON.stringify([{ errorCode, message: "SF WORDING" }]) });
const SERVER_FAULT: TransportResponse = {
  status: 500,
  header: () => null,
  text: `<?xml version="1.0" encoding="UTF-8"?><soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"><soapenv:Body><soapenv:Fault><faultcode>soapenv:Server</faultcode><faultstring>An unexpected error occurred. ErrorId: 1</faultstring></soapenv:Fault></soapenv:Body></soapenv:Envelope>`,
};
const MAINTENANCE_PAGE: TransportResponse = { status: 200, header: () => null, text: `<html><body>Down for maintenance</body></html>` };

/** BullMQ's Worker as far as the adapter sees it: the processor to call, and the listeners it set. */
class FakeWorker implements QueueWorker {
  static made: FakeWorker[] = [];
  readonly listeners = new Map<string, (...args: never[]) => void>();
  readonly name: string;
  readonly processor: (job: QueueJob) => Promise<unknown>;
  constructor(name: string, processor: (job: QueueJob) => Promise<unknown>) {
    this.name = name;
    this.processor = processor;
    FakeWorker.made.push(this);
  }
  on(event: string, listener: (...args: never[]) => void): this {
    this.listeners.set(event, listener);
    return this;
  }
  async close(): Promise<void> {}
}
class FakeQueue {
  async add() {}
  async close() {}
}
class Unrecoverable extends Error {
  constructor(message?: string) {
    super(message);
    this.name = "UnrecoverableError";
  }
}
const bull: BullModule = { Worker: FakeWorker as unknown as BullModule["Worker"], Queue: FakeQueue as unknown as BullModule["Queue"], UnrecoverableError: Unrecoverable };

type Mode = "automatic" | "consultant";
type Hook = (r: TransportRequest) => TransportResponse | Promise<TransportResponse> | null;

/**
 * A run on the heavy queue, delivered as BullMQ 5 delivers it (three tries):
 * the processor runs with attemptsMade the tries finished, and a throw raises
 * "failed" with attemptsMade counting the try just made, as moveToFailed does.
 */
async function world(hook: Hook, mode: Mode) {
  const inner: Transport = mode === "automatic" ? new AutomaticReplay() : new ReplayTransport(loadRecording());
  const dataTransport: Transport = { send: async (r) => hook(r) ?? inner.send(r) };
  const deps = baseDeps({ dataTransport, ...(mode === "automatic" ? { automatic: ON } : {}) });
  await deps.tokens.save(syntheticConnection());
  if (mode === "automatic") deps.store.addRun(runInput({ run: consoleRun({ reviewMode: "automatic" }), calibration: await automaticSyntheticCalibration(), intake: null, answers: [] }));
  else deps.store.addRun(runInput({ run: consoleRun() }));
  FakeWorker.made = [];
  const lines: string[] = [];
  startQueueWorker(bull, createJobHandler(deps), { redisUrl: "redis://localhost:6379", concurrency: 2, log: (l) => lines.push(l), onLost: lostRecorder(deps.store) });
  const heavy = FakeWorker.made.find((w) => w.name === HEAVY_QUEUE)!;
  const failed = heavy.listeners.get("failed") as unknown as (job: QueueJob, err: Error) => void;
  const data = { kind: "run", runId: RUN_ID };
  /** One try, the nth of three, of the run's own job or of another id (a "Run again"). */
  const deliver = async (nth: number, id = `run-${RUN_ID}`): Promise<unknown> => {
    const job: QueueJob = { id, name: "health-check-run", data, attemptsMade: nth - 1, opts: { attempts: 3 } };
    try {
      return await heavy.processor(job);
    } catch (err) {
      failed({ ...job, attemptsMade: nth }, err as Error);
      // onLost runs unawaited, as it does under BullMQ.
      for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));
      return { threw: (err as Error).message };
    }
  };
  const stored = () => deps.store.runs.get(RUN_ID)!;
  return { deps, deliver, stored, lines, flags: () => deps.store.flagsOf(RUN_ID) };
}

describe("a last delivery that never reaches the engine is recorded (round 3, finding 1)", () => {
  for (const [name, breakIt] of [
    ["the first reading of the run", (s: { loadRunJob: unknown }) => void (s.loadRunJob = async () => { throw new Error("connection terminated unexpectedly"); })],
    ["the claim", (s: { claimRun: unknown }) => void (s.claimRun = async () => { throw new Error("connection terminated unexpectedly"); })],
  ] as const) {
    test(`a retried failure, then ${name} throws on the last try: failed, with a reason and the run_failed flag`, async () => {
      const w = await world((r) => (soql(r).includes("FROM Task ") ? body(503, "SERVER_UNAVAILABLE") : null), "automatic");
      await w.deliver(1);
      // A try the queue will make again isn't the run failing.
      assert.equal(w.stored().run.status, "extracting");
      assert.deepEqual(w.flags(), []);
      breakIt(w.deps.store as never);
      await w.deliver(3);
      assert.equal(w.stored().run.status, "failed");
      assert.equal(w.stored().run.steps.find((s) => s.id === "worker")?.error, LAST_TRY_LOST_REASON);
      assert.deepEqual(w.flags(), ["run_failed"]);
    });
  }

  test("a try with more to come records nothing", async () => {
    const w = await world(() => null, "automatic");
    (w.deps.store as { loadRunJob: unknown }).loadRunJob = async () => {
      throw new Error("connection terminated unexpectedly");
    };
    await w.deliver(1);
    await w.deliver(2);
    assert.equal(w.stored().run.status, "extracting");
    assert.deepEqual(w.flags(), []);
  });

  test("a run already finished is never overwritten: released stays released, with no flag", async () => {
    const w = await world(() => null, "automatic");
    await w.deliver(3);
    assert.equal(w.stored().run.status, "released");
    // A stray last try of the same run that throws (BullMQ's view: failed for good).
    (w.deps.store as { loadRunJob: unknown }).loadRunJob = async () => {
      throw new Error("connection terminated unexpectedly");
    };
    await w.deliver(3);
    assert.equal(w.stored().run.status, "released");
    assert.deepEqual(w.flags(), []);
    assert.ok(w.lines.some((l) => /couldn't be recorded as failed/.test(l)));
  });

  test("in review stays in review", async () => {
    const w = await world(() => null, "consultant");
    w.deps.store.runs.get(RUN_ID)!.run.status = "in_review";
    const record = lostRecorder(w.deps.store);
    await assert.rejects(record({ kind: "run", runId: RUN_ID }, LAST_TRY_LOST_REASON));
    assert.equal(w.stored().run.status, "in_review");
  });

  test("which failures are lost for good: BullMQ 5 counts the try just made before it raises failed", () => {
    const at = (attemptsMade: number, attempts?: number) => ({ attemptsMade, opts: attempts === undefined ? {} : { attempts } });
    const plain = new Error("connection terminated unexpectedly");
    assert.equal(lostForGood(at(1, 3), plain), false);
    assert.equal(lostForGood(at(2, 3), plain), false);
    assert.equal(lostForGood(at(3, 3), plain), true);
    // BullMQ's default is attempts 0, which is one try.
    assert.equal(lostForGood(at(1, 0), plain), true);
    assert.equal(lostForGood(at(1), plain), true);
    // Another job holds the run, and its end is recorded; a job we couldn't read, or one that stalled, isn't this.
    assert.equal(lostForGood(at(3, 3), new JobBusyError(`run-${RUN_ID}`)), false);
    assert.equal(lostForGood(at(3, 3), new Unrecoverable("bad job")), false);
  });

  test("another job holding the run on the last try records nothing", async () => {
    const w = await world(() => null, "automatic");
    const failed = FakeWorker.made.find((x) => x.name === HEAVY_QUEUE)!.listeners.get("failed") as unknown as (job: QueueJob, err: Error) => void;
    failed({ id: `run-${RUN_ID}`, name: "health-check-run", data: { kind: "run", runId: RUN_ID }, attemptsMade: 3, opts: { attempts: 3 } }, new JobBusyError(`run-${RUN_ID}`));
    for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));
    assert.equal(w.stored().run.status, "extracting");
  });

  // Decision 792: a lock this process doesn't hold, older than a heavy job's lock time, has nobody coming back for it.
  const busy = (ageMs: number, ours = false) => new JobBusyError(`run-${RUN_ID}`, { pid: 59, ageMs, ours });
  const failedOf = () => FakeWorker.made.find((x) => x.name === HEAVY_QUEUE)!.listeners.get("failed") as unknown as (job: QueueJob, err: Error) => void;
  const settle = async () => {
    for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));
  };
  const counted = (w: { deps: { store: { recordRunFailure: (...a: never[]) => Promise<void> } } }) => {
    const calls: string[] = [];
    const real = w.deps.store.recordRunFailure.bind(w.deps.store);
    w.deps.store.recordRunFailure = (async (...a: never[]) => (calls.push(String(a[1])), real(...a))) as never;
    return calls;
  };

  test("another process's lock older than the heavy lock time on the last try: the run is recorded failed with a plain reason, once, and logged", async () => {
    const w = await world(() => null, "automatic");
    const calls = counted(w as never);
    failedOf()({ id: `run-${RUN_ID}`, name: "health-check-run", data: { kind: "run", runId: RUN_ID }, attemptsMade: 3, opts: { attempts: 3 } }, busy(HEAVY_LOCK_MS + 60_000));
    await settle();
    assert.equal(w.stored().run.status, "failed");
    assert.equal(w.stored().run.steps.find((s) => s.id === "worker")?.error, ABANDONED_LOCK_REASON);
    assert.deepEqual(w.flags(), ["run_failed"]);
    assert.deepEqual(calls, [ABANDONED_LOCK_REASON]);
    assert.ok(w.lines.includes(`run-${RUN_ID} was turned away on its last try by a lock held by process 59, 11 minutes old, so the run is recorded as failed.`), w.lines.join("\n"));
  });

  test("the same old lock on a try that isn't the last, or held by this process, or a young one: nothing recorded", async () => {
    const w = await world(() => null, "automatic");
    const calls = counted(w as never);
    const job = (attemptsMade: number): QueueJob => ({ id: `run-${RUN_ID}`, name: "health-check-run", data: { kind: "run", runId: RUN_ID }, attemptsMade, opts: { attempts: 3 } });
    failedOf()(job(2), busy(HEAVY_LOCK_MS + 60_000));
    failedOf()(job(3), busy(HEAVY_LOCK_MS + 60_000, true));
    failedOf()(job(3), busy(HEAVY_LOCK_MS - 60_000));
    await settle();
    assert.equal(w.stored().run.status, "extracting");
    assert.deepEqual(calls, []);
    assert.ok(w.lines.some((l) => /9 minutes old, so nothing is recorded/.test(l)), w.lines.join("\n"));
  });

  test("a documents job turned away by an old lock on its last try records nothing: the row is about run jobs", async () => {
    const w = await world(() => null, "automatic");
    const calls = counted(w as never);
    const made: string[] = [];
    (w.deps.store as { failDocuments: unknown }).failDocuments = async (runId: string) => void made.push(runId);
    failedOf()({ id: "documents-1", name: "health-check-documents", data: { kind: "documents", runId: RUN_ID }, attemptsMade: 3, opts: { attempts: 3 } }, busy(HEAVY_LOCK_MS + 60_000));
    await settle();
    assert.deepEqual(calls, []);
    assert.deepEqual(made, []);
    assert.equal(w.stored().run.status, "extracting");
  });

  test("through the real job: a live holder (same start) whose lock is 11 minutes old turns away all three tries, and the last records the run failed", async () => {
    const w = await world(() => null, "automatic");
    w.deps.lock = { isAlive: () => true, startOf: (pid) => (pid === 59 ? "s59" : "me") };
    mkdirSync(w.deps.locksDir, { recursive: true });
    writeFileSync(join(w.deps.locksDir, `run-${RUN_ID}.lock`), JSON.stringify({ pid: 59, token: "another", at: new Date(Date.now() - 11 * 60_000).toISOString(), start: "s59" }));
    for (const nth of [1, 2]) {
      assert.match(String((await w.deliver(nth) as { threw?: string }).threw), /Another job/);
      assert.equal(w.stored().run.status, "extracting");
    }
    await w.deliver(3);
    assert.equal(w.stored().run.status, "failed");
    assert.equal(w.stored().run.steps.find((s) => s.id === "worker")?.error, ABANDONED_LOCK_REASON);
  });
});

const runJson = (dir: string): { readsRefused?: Array<{ step: string; code: string; lost?: true }> } => JSON.parse(readFileSync(join(dir, RUN_ID, "run.json"), "utf8"));

describe("a whole Metadata API outage on the last delivery (round 3, finding 2)", () => {
  for (const [name, hook] of [
    ["a SOAP server fault on every Metadata API call (B1)", (r: TransportRequest) => (isSoap(r) ? SERVER_FAULT : null)],
    ["a maintenance page on every Metadata API call (B2)", (r: TransportRequest) => (isSoap(r) ? MAINTENANCE_PAGE : null)],
  ] as const) {
    // Held for a person since 715, with its results saved; before, it failed.
    test(`${name}: an automatic run isn't released; it is held reads_lost with its flag, its results saved`, async () => {
      const w = await world(hook, "automatic");
      await w.deliver(1);
      assert.equal(w.stored().run.status, "extracting");
      await w.deliver(3);
      assert.notEqual(w.stored().run.status, "released");
      assert.equal(w.deps.store.held.get(RUN_ID), "reads_lost");
      assert.ok(w.stored().output);
      assert.equal(w.stored().run.steps.find((s) => s.id === "worker"), undefined);
      assert.ok(w.flags().includes("reads_lost") && !w.flags().includes("run_failed"), w.flags().join());
      const lost = (runJson(w.deps.runsDir).readsRefused ?? []).filter((r) => r.lost);
      assert.ok(lost.some((r) => r.step === "metadata"), JSON.stringify(lost));
    });

    test(`${name}: a consultant-led run goes on to review, and says Salesforce didn't answer, not that it refused`, async () => {
      const w = await world(hook, "consultant");
      await w.deliver(1);
      await w.deliver(3);
      assert.ok(["awaiting_manual", "in_review"].includes(w.stored().run.status), w.stored().run.status);
      const findings = (w.stored().output as { findings: Finding[] }).findings;
      const reasons = findings.map((f) => f.notMeasurableReason ?? "").filter((r) => /Metadata API/.test(r));
      assert.ok(reasons.length > 0);
      for (const r of reasons) {
        assert.doesNotMatch(r, /refused/, r);
        assert.match(r, /The org's set-up from the Metadata API couldn't be read, because Salesforce didn't answer as it should\.$/, r);
      }
    });
  }
});

describe("a server fault or a malformed answer costs one read only on a retrieve (round 3, finding 2a)", () => {
  const onLast = (err: SalesforceError): boolean => lastDelivery.run(true, () => isUnavailable(err));
  test("on the retrieve and its status checks, on the last delivery", () => {
    for (const operation of ["retrieve", "checkRetrieveStatus"]) {
      assert.equal(onLast(new SalesforceError(500, "Server", "x", { fault: true, operation })), true, operation);
      assert.equal(onLast(new SalesforceError(200, "BAD_SOAP_RESPONSE", "x", { operation })), true, operation);
    }
  });
  test("never on another SOAP call, or with no operation known, which stops the run as an outage does", () => {
    for (const operation of ["listMetadata", "readMetadata", undefined]) {
      assert.equal(onLast(new SalesforceError(500, "Server", "x", { fault: true, ...(operation ? { operation } : {}) })), false, String(operation));
      assert.equal(onLast(new SalesforceError(200, "BAD_SOAP_RESPONSE", "x", operation ? { operation } : {})), false, String(operation));
    }
  });
});

describe("refused only when Salesforce said no (round 3, finding 2b)", () => {
  const what = "The org's set-up from the Metadata API";
  for (const [err, ending] of [
    [new SalesforceError(200, "RETRIEVE_TIMEOUT", "x"), "Salesforce didn't answer as it should."],
    [new SalesforceError(500, "Server", "x", { fault: true, operation: "retrieve" }), "Salesforce didn't answer as it should."],
    [new SalesforceError(200, "BAD_SOAP_RESPONSE", "x", { operation: "retrieve" }), "Salesforce didn't answer as it should."],
    [new SalesforceError(400, "INVALID_QUERY_LOCATOR", "x"), "Salesforce didn't answer as it should."],
    [new SalesforceError(400, "QUERY_TIMEOUT", "x"), "Salesforce didn't answer as it should."],
    [new SalesforceError(503, "SERVER_UNAVAILABLE", "x"), "Salesforce didn't answer as it should."],
    [new SalesforceError(403, "INSUFFICIENT_ACCESS", "x"), "the person who connected Salesforce doesn't have permission to see it."],
    [new SalesforceError(400, "FUNCTIONALITY_NOT_ENABLED", "x"), "it isn't available in this Salesforce edition or isn't switched on."],
    [new SalesforceError(400, "MALFORMED_QUERY", "x"), "Salesforce refused this read."],
  ] as const) {
    test(`${err.code}: "…because ${ending}"`, () => {
      // On the last delivery: before it, a read Salesforce didn't answer is thrown, to be read again.
      const sentence = lastDelivery.run(true, () => refusalReason(err, what));
      if (ending.startsWith("Salesforce didn't") && !["QUERY_TIMEOUT", "UNKNOWN_EXCEPTION"].includes(err.code)) assert.throws(() => refusalReason(err, what), (e: unknown) => e === err);
      else assert.equal(refusalReason(err, what), sentence);
      assert.equal(sentence, `${what} couldn't be read, because ${ending}`);
      // Known as ours, so an automatic run's wording guard passes it.
      assert.deepEqual(refusalSpans(sentence), []);
    });
  }
  test("an object named in the new sentence is marked as the org's", () => {
    assert.deepEqual(refusalSpans("Project__c couldn't be read, because Salesforce didn't answer as it should."), [{ start: 0, end: "Project__c".length }]);
  });
});

describe("one read that fails every time is the org's, not an outage (round 3, the coordinator's question)", () => {
  for (const [name, hook, code] of [
    ["a QUERY_TIMEOUT on one query", (r: TransportRequest) => (soql(r).includes("FROM Task ") ? body(400, "QUERY_TIMEOUT") : null), "QUERY_TIMEOUT"],
    ["an UNKNOWN_EXCEPTION on one query", (r: TransportRequest) => (soql(r).includes("FROM Task ") ? body(500, "UNKNOWN_EXCEPTION") : null), "UNKNOWN_EXCEPTION"],
    ["an expired cursor on one query", (r: TransportRequest) => (soql(r).includes("FROM Task ") ? body(400, "INVALID_QUERY_LOCATOR") : null), "INVALID_QUERY_LOCATOR"],
  ] as const) {
    test(`${name} on every delivery: the automatic run is released, with that read's checks not measured, said plainly`, async () => {
      const w = await world(hook, "automatic");
      await w.deliver(1);
      await w.deliver(2);
      await w.deliver(3);
      assert.equal(w.stored().run.status, "released");
      assert.deepEqual(w.flags(), []);
      const refused = runJson(w.deps.runsDir).readsRefused ?? [];
      assert.ok(refused.some((r) => r.code === code), JSON.stringify(refused));
      const findings = (w.stored().output as { findings: Finding[] }).findings;
      const reasons = findings.map((f) => f.notMeasurableReason ?? "").filter((r) => r.includes("Task couldn't be read"));
      assert.ok(reasons.length > 0);
      for (const r of reasons) assert.match(r, /Task couldn't be read, because Salesforce didn't answer as it should\.$/, r);
    });
  }

  test("what looks like an outage: a server fault or unreadable answer on the Metadata API, or lost reads in more than one step", () => {
    assert.equal(lossLooksLikeOutage([]), false);
    assert.equal(lossLooksLikeOutage([{ step: "activity", code: "INVALID_QUERY_LOCATOR" }]), false);
    assert.equal(lossLooksLikeOutage([{ step: "metadata", code: "RETRIEVE_TIMEOUT" }]), false);
    assert.equal(lossLooksLikeOutage([{ step: "record-types", code: "SERVER_UNAVAILABLE" }, { step: "record-types", code: "HTTP_500" }]), false);
    assert.equal(lossLooksLikeOutage([{ step: "metadata", code: "Server" }]), true);
    assert.equal(lossLooksLikeOutage([{ step: "metadata", code: "BAD_SOAP_RESPONSE" }]), true);
    assert.equal(lossLooksLikeOutage([{ step: "metadata", code: "RETRIEVE_TIMEOUT" }, { step: "report-definitions", code: "RETRIEVE_TIMEOUT" }]), true);
  });

  // 715: no once-only bound any more. Every attempt that loses reads to an outage is held, and a person has Show and Run again.
  test("a Metadata API that fails every time: held reads_lost; a person's Run again that loses it again is held again, never released by code", async () => {
    const w = await world((r) => (isSoap(r) ? SERVER_FAULT : null), "automatic");
    await w.deliver(1);
    await w.deliver(3);
    assert.equal(w.deps.store.held.get(RUN_ID), "reads_lost");
    // The console's "Run again": every open flag cleared, the hold gone, back to extracting, a job under the press's own id.
    w.deps.store.postAndClearFlag(RUN_ID, "reads_lost", "staff@example.com", "2026-11-24T00:00:00.000Z");
    w.deps.store.held.delete(RUN_ID);
    w.stored().run.status = "extracting";
    const again = `run-${RUN_ID}-again-1764000000000`;
    await w.deliver(1, again);
    assert.equal(w.stored().run.status, "extracting");
    assert.deepEqual(JSON.parse(readFileSync(join(w.deps.runsDir, RUN_ID, AGAIN_FILE), "utf8")), { again: "1764000000000" });
    await w.deliver(3, again);
    assert.notEqual(w.stored().run.status, "released");
    assert.equal(w.deps.store.held.get(RUN_ID), "reads_lost");
    assert.equal(w.deps.store.flags.get(`${RUN_ID}|reads_lost`)?.clearedAt, null);
    const findings = (w.stored().output as { findings: Finding[] }).findings;
    assert.ok(findings.some((f) => /Metadata API couldn't be read, because Salesforce didn't answer as it should\.$/.test(f.notMeasurableReason ?? "")));
  });
});

/** A composite batch, or the fill rates' Composite call (DECISIONS.md 908). */
const isComposite = (r: TransportRequest): boolean => /\/composite(\/batch)?$/.test(new URL(r.url).pathname);
/** Answers a Composite call's describes as the recording has them, so only its counts are changed. */
const asRecorded = new AutomaticReplay();
/** Every count in a composite call answered 503: Salesforce down for those counts. */
const composite503 = (r: TransportRequest): TransportResponse | Promise<TransportResponse> | null => {
  if (!isComposite(r)) return null;
  if (new URL(r.url).pathname.endsWith("/composite")) {
    const sent = (JSON.parse(String(r.body)) as { compositeRequest: Array<{ url: string }> }).compositeRequest;
    return asRecorded.send(r).then((res) => {
      const body = JSON.parse(res.text) as { compositeResponse: Array<Record<string, unknown>> };
      body.compositeResponse = body.compositeResponse.map((item, i) => (sent[i]!.url.includes("/query?") ? { ...item, httpStatusCode: 503, body: [{ errorCode: "SERVER_UNAVAILABLE", message: "SF WORDING" }] } : item));
      return { ...res, text: JSON.stringify(body) };
    });
  }
  const reqs = (JSON.parse(String(r.body)) as { batchRequests: Array<{ url: string }> }).batchRequests;
  return { status: 200, header: () => null, text: JSON.stringify({ hasErrors: true, results: reqs.map(() => ({ statusCode: 503, result: [{ errorCode: "SERVER_UNAVAILABLE", message: "SF WORDING" }] })) }) };
};

describe("a blip before the last delivery is read again, never given up (round 4)", () => {
  test("P1: every composite count 503 on delivery 1 of 3: still running, nothing failed or flagged; Salesforce answering on delivery 2, released with nothing lost", async () => {
    let down = true;
    const w = await world((r) => (down ? composite503(r) : null), "automatic");
    await w.deliver(1);
    assert.equal(w.stored().run.status, "extracting");
    assert.deepEqual(w.flags(), []);
    assert.equal(w.stored().run.steps.find((s) => s.id === "worker"), undefined);
    down = false;
    await w.deliver(2);
    assert.equal(w.stored().run.status, "released");
    assert.deepEqual((runJson(w.deps.runsDir).readsRefused ?? []).filter((r) => r.lost), []);
  });

  test("P1: the counts 503 on all three deliveries: held on the last only, the reads_lost flag raised", async () => {
    const w = await world((r) => composite503(r), "automatic");
    await w.deliver(1);
    await w.deliver(2);
    assert.equal(w.stored().run.status, "extracting");
    assert.deepEqual(w.flags(), []);
    await w.deliver(3);
    // Held reads_lost alone: field usage's "Field usage on <Object> couldn't be read: <reason>" is said now, the object
    // marked as the org's and the lost read's sentence known by its words (DECISIONS.md 743), so the digest is safe to
    // show and only the lost read waits for a person. Before 743 it was held digest_held ahead of reads_lost (715's order).
    assert.equal(w.deps.store.held.get(RUN_ID), "reads_lost");
    assert.ok(w.flags().includes("reads_lost") && !w.flags().includes("digest_held") && !w.flags().includes("run_failed"), w.flags().join());
  });

  test("P2: one composite step's counts 503 on every delivery: released, that step's checks not measured", async () => {
    // The record-type counts alone (the first count of each object is "SELECT RecordTypeId, COUNT(Id)").
    const firstQuery = (r: TransportRequest): string => decodeURIComponent((JSON.parse(String(r.body)) as { batchRequests: Array<{ url: string }> }).batchRequests[0]!.url).replace(/\+/g, " ");
    const w = await world((r) => (isComposite(r) && /q=SELECT RecordTypeId/.test(firstQuery(r)) ? composite503(r) : null), "automatic");
    await w.deliver(1);
    await w.deliver(2);
    assert.equal(w.stored().run.status, "extracting");
    await w.deliver(3);
    const lost = (runJson(w.deps.runsDir).readsRefused ?? []).filter((r) => r.lost);
    assert.ok(lost.length > 0);
    assert.equal(new Set(lost.map((r) => r.step)).size, 1, JSON.stringify(lost));
    assert.equal(w.stored().run.status, "released");
  });

  test("P4: the run's own failure record fails once on the last try: tried again, so the run's own reason stands, not the queue's", async () => {
    // A whole-instance outage on a read the run can't go on without: it fails, in plain words.
    const w = await world((r) => (soql(r).includes("FROM Opportunity") ? body(503, "SERVER_UNAVAILABLE") : null), "automatic");
    await w.deliver(1);
    const store = w.deps.store as unknown as { recordRunFailure: (...a: unknown[]) => Promise<void> };
    const real = store.recordRunFailure.bind(w.deps.store);
    let n = 0;
    store.recordRunFailure = async (...a: unknown[]) => {
      if (n++ === 0) throw new Error("connection terminated unexpectedly");
      return real(...a);
    };
    await w.deliver(3);
    assert.equal(w.stored().run.status, "failed");
    assert.match(w.stored().run.steps.find((s) => s.id === "worker")?.error ?? "", /^The run stopped with an error: Salesforce didn't answer as it should/);
    assert.equal(n, 2);
  });
});

describe("the 200 cap keeps one lost read (round 4)", () => {
  test("200 refusals, then a lost read: the lost one is kept; a second lost one is not", () => {
    const run = { readsRefused: Array.from({ length: 200 }, (_, i) => ({ step: "s", read: `O${i}__c`, code: "INVALID_TYPE", status: 400 })) } as unknown as Run;
    const lines: string[] = [];
    const lost = (read: string): RefusedRead => ({ step: "metadata", read, code: "Server", status: 500, lost: true });
    keepRefused(run, [{ step: "s", read: "More__c", code: "INVALID_TYPE", status: 400 }, lost("A"), lost("B")], (l) => lines.push(l));
    assert.equal(run.readsRefused!.length, 201);
    assert.deepEqual(run.readsRefused!.filter((r) => r.lost).map((r) => r.read), ["A"]);
    assert.deepEqual(lines, ["  metadata: Salesforce didn't answer a read of A (Server, HTTP 500), so the checks it feeds are not measurable"]);
  });
});

describe("the inventory's fill rates read again after a blip (round 4, P5)", () => {
  const fillRateCall = (r: TransportRequest): boolean => isComposite(r) && /SELECT COUNT\(Id\) n/.test(decodeURIComponent(String(r.body)).replace(/\+/g, " "));
  const inventory = (dir: string): { fillRates: unknown } => JSON.parse(readFileSync(join(dir, RUN_ID, "inventory.json"), "utf8"));
  const failedSteps = (w: { stored: () => { run: { steps: Array<{ id: string; status: string }> } } }) => w.stored().run.steps.filter((s) => s.status === "failed").map((s) => s.id);

  test("a fill-rate count 503 on delivery 1: still running, not released; Salesforce answering on delivery 2, released with every fill rate", async () => {
    let hits = 0;
    const w = await world((r) => (hits === 0 && fillRateCall(r) ? (hits++, composite503(r)) : null), "automatic");
    await w.deliver(1);
    assert.equal(hits, 1);
    assert.equal(w.stored().run.status, "extracting");
    await w.deliver(2);
    assert.equal(w.stored().run.status, "released");
    assert.deepEqual(failedSteps(w), []);
    // Only the synthetic org's own refused describe (Project_Line__c) is unread, as on a clean run.
    assert.doesNotMatch(JSON.stringify(inventory(w.deps.runsDir).fillRates), /didn.t answer/);
  });

  test("fill-rate counts 503 on every delivery: released on the last, with those counts alone unread, in true words", async () => {
    const w = await world((r) => (fillRateCall(r) ? composite503(r) : null), "automatic");
    await w.deliver(1);
    await w.deliver(2);
    assert.equal(w.stored().run.status, "extracting");
    await w.deliver(3);
    assert.equal(w.stored().run.status, "released");
    // The step finished: only the counts Salesforce didn't answer are unread, not the whole section.
    assert.deepEqual(failedSteps(w), []);
    const text = JSON.stringify(inventory(w.deps.runsDir).fillRates);
    assert.match(text, /couldn't be read, because Salesforce didn't answer as it should\./);
    assert.doesNotMatch(text, /after several tries/);
  });
});

describe("a whole fill-rate call Salesforce didn't answer (round 4, P5)", () => {
  const fillRateCall = (r: TransportRequest): boolean => isComposite(r) && /SELECT COUNT\(Id\) n/.test(decodeURIComponent(String(r.body)).replace(/\+/g, " "));
  const callDown: TransportResponse = { status: 503, header: () => null, text: "<html>Service Unavailable</html>" };
  test("before the last delivery the run stops to read it again; on every delivery, the last releases with those counts unread in true words", async () => {
    const w = await world((r) => (fillRateCall(r) ? callDown : null), "automatic");
    await w.deliver(1);
    assert.equal(w.stored().run.status, "extracting");
    await w.deliver(2);
    assert.equal(w.stored().run.status, "extracting");
    await w.deliver(3);
    assert.equal(w.stored().run.status, "released");
    const text = JSON.stringify((JSON.parse(readFileSync(join(w.deps.runsDir, RUN_ID, "inventory.json"), "utf8")) as { fillRates: unknown }).fillRates);
    assert.match(text, /couldn't be read, because Salesforce didn't answer as it should\./);
    assert.doesNotMatch(text, /after several tries/);
  });
});

describe("706's stage read with 702's retry (merge check)", () => {
  test("a 503 on the OpportunityStage read before the last delivery is read again, never taken as the field missing", async () => {
    // Down through the client's own retries on delivery 1, answering on delivery 2.
    let down = true;
    let hits = 0;
    const w = await world((r) => (down && soql(r).includes("FROM OpportunityStage") && soql(r).includes("DefaultProbability") ? (hits++, body(503, "SERVER_UNAVAILABLE")) : null), "automatic");
    await w.deliver(1);
    assert.ok(hits > 1);
    assert.equal(w.stored().run.status, "extracting");
    down = false;
    await w.deliver(2);
    assert.equal(w.stored().run.status, "released");
    assert.ok(!(runJson(w.deps.runsDir).readsRefused ?? []).some((r) => r.step === "opportunity-stages"));
    // The checkpoint is the read itself: its keys at the top, the stages under data.
    const stages = JSON.parse(readFileSync(join(w.deps.runsDir, RUN_ID, "checkpoints", "opportunity-stages.json"), "utf8")) as { status: string; data?: unknown[]; probabilityRefused?: unknown; missingFields?: unknown };
    assert.equal(stages.status, "ok");
    assert.ok(Array.isArray(stages.data) && stages.data.length > 0);
    assert.equal(stages.probabilityRefused, undefined);
    assert.equal(stages.missingFields, undefined);
  });
});
