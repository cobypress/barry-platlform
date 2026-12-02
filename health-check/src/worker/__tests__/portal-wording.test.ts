import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { buildDigest } from "../../digest/build.ts";
import { buildNamedWording, openNamedForTests } from "../../digest/named.ts";
import { digestDataset } from "../../digest/checked.ts";
import { buildReport } from "../../narrative/sections.ts";
import { loadRun } from "../../render/render-run.ts";
import type { Transport, TransportRequest, TransportResponse } from "../../salesforce/transport.ts";
import type { RunDigest } from "../../schemas/digest.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers, loadRecording, ReplayTransport } from "../../testing/replay.ts";
import { renderReleased } from "../../render/render-released.ts";
import type { ReportSection, SectionVersion } from "../../schemas/report.ts";
import { processDocumentsJob } from "../documents-job.ts";
import type { DocumentDrive, DriveItem } from "../drive.ts";
import type { MemoryWorkerStore } from "../memory-store.ts";
import { HOLD_OUTPUT_SQL, PORTAL_EXPIRED_SQL, PORTAL_WORDING_DELETE_SQL, PORTAL_WORDING_EXPIRED_SQL, PORTAL_WORDING_SQL, PostgresWorkerStore, RELEASE_RUN_SQL, RUN_DIGEST_DELETE_SQL, RUN_DIGEST_SQL, type SqlClient, type SqlPool, type SqlResult } from "../postgres-store.ts";
import { sealedWording, type SealedWording } from "../portal-wording.ts";
import { progressOf, type DocumentsMade, type RunOutputRecord } from "../types.ts";
import { createJobHandler } from "../worker.ts";
import { baseDeps, consoleRun, INTAKE, RUN_ID, runInput, syntheticConnection } from "./helpers.ts";

// Where the worker writes the portal's named wording (DECISIONS.md 840): straight
// after every digest write, in a savepoint of its own, on all three write paths
// (a run's results, an automatic release, a check's documents). Failing to write
// it costs only itself; anything else rolls the save back, as the digest's does.
// And end to end: a planted name is in the sealed wording and nowhere else.

// ---------------------------------------------------------------- the store's statements

const { dir: recorded } = await runFromRecording({ answers: loadAnswers() });
const loaded = loadRun(recorded);
const DIGEST: RunDigest = buildDigest({ report: buildReport(loaded.input), pseudonyms: loaded.pseudonyms, inventory: null, madeAt: "2026-11-21T09:00:00.000Z" });
const WORDING: SealedWording = { digestMadeAt: DIGEST.madeAt, version: 1, sealed: "v1.aaaa.bbbb.cccc", madeAt: DIGEST.madeAt, expiresAt: "2027-11-21T09:00:00.000Z" };
/** A value the error's message quotes, which must never reach the log. */
const PLANTED = "planted-value-0002";

type Handler = (text: string, values: unknown[]) => SqlResult | undefined;
class FakePool implements SqlPool {
  readonly statements: Array<{ text: string; values: unknown[] }> = [];
  readonly handlers: Handler[] = [(text) => (text.includes("FOR UPDATE") ? { rows: [{ status: "analysing" }], rowCount: 1 } : undefined)];
  async query(text: string, values: unknown[] = []): Promise<SqlResult> {
    this.statements.push({ text, values });
    for (const h of this.handlers) {
      const r = h(text, values);
      if (r) return r;
    }
    return { rows: [], rowCount: 1 };
  }
  async connect(): Promise<SqlClient & { release(): void }> {
    return { query: (t, v) => this.query(t, v), release: () => {} };
  }
  texts(): string[] {
    return this.statements.map((s) => s.text);
  }
}
const failing = (sql: string, code: string): Handler => (text) => {
  if (text === sql) throw Object.assign(new Error(`${PLANTED} broke`), { code });
  return undefined;
};

const OUTPUT: Omit<RunOutputRecord, "progress" | "runDir"> = { findings: [], metrics: [], scores: [], manualSteps: [], sections: [], versions: [], facts: null, factsFile: null };
const MADE: DocumentsMade = { at: "2026-11-21T09:00:00.000Z", clientName: "Synthetic Co", folderName: "Health check 1", driveFolderId: "folder-0001", driveFolderUrl: "https://drive.example.com/folder-0001", files: [], warnings: [] };
const PATHS: Record<string, (store: PostgresWorkerStore, wording: SealedWording | null, digest?: RunDigest | null) => Promise<unknown>> = {
  "a run's results": (store, wording, digest = DIGEST) => store.saveRunOutput(RUN_ID, { progress: progressOf(consoleRun()), runDir: "/runs/x", ...OUTPUT, digest, namedWording: wording }),
  "an automatic release": (store, wording, digest = DIGEST) => store.saveRunOutput(RUN_ID, { progress: progressOf(consoleRun()), runDir: "/runs/x", ...OUTPUT, digest, namedWording: wording, automatic: { decision: "release", releases: [] } }),
  "a check's documents": (store, wording, digest = DIGEST) => store.saveDocuments(RUN_ID, MADE, digest, undefined, wording),
};
const digestSql = (texts: string[]) => texts.indexOf(RUN_DIGEST_SQL);

describe("the wording's statements are the contract's, word for word (DECISIONS.md 840, item 2)", () => {
  test("the upsert and the delete", () => {
    assert.equal(
      PORTAL_WORDING_SQL,
      `INSERT INTO "HealthCheckPortalWording" ("runId","digestMadeAt","version","sealed","madeAt","expiresAt") VALUES ($1,$2::timestamp(3),$3,$4,$5::timestamp(3),$6::timestamp(3)) ON CONFLICT ("runId") DO UPDATE SET "digestMadeAt" = EXCLUDED."digestMadeAt", "version" = EXCLUDED."version", "sealed" = EXCLUDED."sealed", "madeAt" = EXCLUDED."madeAt", "expiresAt" = EXCLUDED."expiresAt"`,
    );
    assert.equal(PORTAL_WORDING_DELETE_SQL, `DELETE FROM "HealthCheckPortalWording" WHERE "runId" = $1`);
    assert.match(PORTAL_WORDING_EXPIRED_SQL, /^DELETE FROM "HealthCheckPortalWording" WHERE "expiresAt" < \(now\(\) AT TIME ZONE 'UTC'\)$/);
  });
});

for (const [path, write] of Object.entries(PATHS)) {
  describe(`the wording's savepoint on ${path} (DECISIONS.md 840)`, () => {
    test("written straight after the digest, in its own savepoint, with the digest's own madeAt", async () => {
      const pool = new FakePool();
      await write(new PostgresWorkerStore(pool), WORDING);
      const texts = pool.texts();
      const at = texts.indexOf(PORTAL_WORDING_SQL);
      assert.ok(digestSql(texts) > 0 && at > digestSql(texts), texts.join("\n"));
      assert.deepEqual(texts.slice(at - 1, at + 2), ["SAVEPOINT portal_wording", PORTAL_WORDING_SQL, "RELEASE SAVEPOINT portal_wording"]);
      // Nothing but the release's own statements between the digest and the wording.
      assert.ok(texts.slice(digestSql(texts) + 1, at - 1).every((t) => t === "RELEASE SAVEPOINT run_digest"), texts.slice(digestSql(texts), at).join("\n"));
      assert.deepEqual(pool.statements[at]!.values, [RUN_ID, DIGEST.madeAt, 1, WORDING.sealed, WORDING.madeAt, WORDING.expiresAt]);
      assert.equal(texts.at(-1), "COMMIT");
      if (path === "an automatic release") assert.ok(texts.indexOf(RELEASE_RUN_SQL) > at);
    });

    for (const code of ["42P01", "42703", "23503", "23514", "22001", "22P02"]) {
      test(`a ${code} costs the wording only: back to its savepoint, the rest commits, said by the run, the table and the code`, async () => {
        const pool = new FakePool();
        pool.handlers.unshift(failing(PORTAL_WORDING_SQL, code));
        const logs: string[] = [];
        await write(new PostgresWorkerStore(pool, { log: (l) => void logs.push(l) }), WORDING);
        const texts = pool.texts();
        assert.equal(texts.at(-1), "COMMIT");
        assert.ok(!texts.includes("ROLLBACK"));
        assert.ok(texts.includes("ROLLBACK TO SAVEPOINT portal_wording"));
        assert.ok(digestSql(texts) > 0, "the digest was written");
        if (path === "an automatic release") assert.ok(texts.includes(RELEASE_RUN_SQL), "and the run released");
        const said = logs.filter((l) => l.includes("HealthCheckPortalWording"));
        assert.equal(said.length, 1);
        assert.ok(said[0]!.startsWith(`Run ${RUN_ID}: `) && (code === "42P01" || said[0]!.includes(`SQLSTATE ${code}`)), said[0]);
        assert.ok(logs.every((l) => !l.includes(PLANTED) && !l.includes(WORDING.sealed)));
      });
    }

    for (const code of ["08006", "40001", "57014"]) {
      test(`a ${code} rolls the whole save back, to be tried again`, async () => {
        const pool = new FakePool();
        pool.handlers.unshift(failing(PORTAL_WORDING_SQL, code));
        await assert.rejects(write(new PostgresWorkerStore(pool), WORDING));
        assert.equal(pool.texts().at(-1), "ROLLBACK");
        assert.ok(!pool.texts().includes("COMMIT"));
      });
    }

    test("no wording deletes any earlier row in the same place; a console without the table (42P01) costs nothing and says nothing", async () => {
      const pool = new FakePool();
      await write(new PostgresWorkerStore(pool), null);
      const texts = pool.texts();
      assert.ok(!texts.includes(PORTAL_WORDING_SQL));
      const at = texts.indexOf(PORTAL_WORDING_DELETE_SQL);
      assert.ok(at > digestSql(texts));
      assert.deepEqual(pool.statements[at]!.values, [RUN_ID]);
      const missing = new FakePool();
      missing.handlers.unshift(failing(PORTAL_WORDING_DELETE_SQL, "42P01"));
      const logs: string[] = [];
      await write(new PostgresWorkerStore(missing, { log: (l) => void logs.push(l) }), null);
      assert.equal(missing.texts().at(-1), "COMMIT");
      assert.ok(!logs.some((l) => l.includes("HealthCheckPortalWording")));
    });

    test("a wording made with another digest than the one written is never written: the earlier row is deleted", async () => {
      const pool = new FakePool();
      await write(new PostgresWorkerStore(pool), { ...WORDING, digestMadeAt: "2026-11-21T09:00:00.001Z" });
      assert.ok(!pool.texts().includes(PORTAL_WORDING_SQL));
      assert.ok(pool.texts().includes(PORTAL_WORDING_DELETE_SQL));
    });

    if (path !== "an automatic release") {
      test("a null digest deletes the digest and the wording, whatever wording is given", async () => {
        const pool = new FakePool();
        await write(new PostgresWorkerStore(pool), WORDING, null);
        const texts = pool.texts();
        assert.ok(!texts.includes(PORTAL_WORDING_SQL) && !texts.includes(RUN_DIGEST_SQL));
        assert.ok(texts.indexOf(RUN_DIGEST_DELETE_SQL) < texts.indexOf(PORTAL_WORDING_DELETE_SQL) && texts.indexOf(RUN_DIGEST_DELETE_SQL) > 0);
      });

      test("a digest the console's table is missing (42P01) writes no wording", async () => {
        const pool = new FakePool();
        pool.handlers.unshift(failing(RUN_DIGEST_SQL, "42P01"));
        await write(new PostgresWorkerStore(pool), WORDING);
        assert.ok(!pool.texts().includes(PORTAL_WORDING_SQL));
        assert.equal(pool.texts().at(-1), "COMMIT");
      });
    }
  });
}

describe("a held automatic run writes its digest and its wording, which the console's PortalRun hides until a person releases it (DECISIONS.md 840)", () => {
  test("the hold, the digest, then the wording, in one transaction", async () => {
    const pool = new FakePool();
    await new PostgresWorkerStore(pool).saveRunOutput(RUN_ID, { progress: progressOf(consoleRun()), runDir: "/runs/x", ...OUTPUT, digest: DIGEST, namedWording: WORDING, automatic: { decision: "hold", reason: "score_moved", counts: {}, also: [], at: "2026-11-21T09:00:00.000Z" } });
    const texts = pool.texts();
    assert.ok(digestSql(texts) > 0 && texts.indexOf(PORTAL_WORDING_SQL) > digestSql(texts) && texts.indexOf(HOLD_OUTPUT_SQL) > texts.indexOf(PORTAL_WORDING_SQL));
    assert.equal(texts.at(-1), "COMMIT");
  });
});

describe("the sweep (DECISIONS.md 840, 842)", () => {
  // A missing table, a refused privilege, a statement timeout, a lock not had: each costs the wording's sweep only.
  for (const code of ["42P01", "42501", "57014", "55P03"]) {
    test(`${code} on the wording's sweep: the documents' deletion commits with its count, nothing throws, the log says the table and the code alone`, async () => {
      const pool = new FakePool();
      pool.handlers.unshift(failing(PORTAL_WORDING_EXPIRED_SQL, code));
      const lines: string[] = [];
      assert.equal(await new PostgresWorkerStore(pool, { log: (l) => lines.push(l) }).deleteExpiredPortalDocuments("2026-11-24T09:00:00.000Z"), 1);
      const texts = pool.texts();
      assert.ok(texts.indexOf(PORTAL_EXPIRED_SQL) < texts.indexOf("ROLLBACK TO SAVEPOINT portal_wording_sweep"));
      assert.ok(!texts.includes("ROLLBACK"), "the transaction itself is not rolled back");
      assert.equal(texts.at(-1), "COMMIT");
      assert.equal(lines.length, 1);
      assert.ok(lines[0]!.includes("HealthCheckPortalWording") && lines[0]!.includes(code));
      assert.ok(!lines[0]!.includes(PLANTED), "the error's message never reaches the log");
    });
  }

  test("a sweep that runs releases its savepoint and says nothing", async () => {
    const pool = new FakePool();
    const lines: string[] = [];
    assert.equal(await new PostgresWorkerStore(pool, { log: (l) => lines.push(l) }).deleteExpiredPortalDocuments("2026-11-24T09:00:00.000Z"), 1);
    assert.ok(pool.texts().includes("RELEASE SAVEPOINT portal_wording_sweep"));
    assert.deepEqual(lines, []);
  });
});

describe("a digest whose madeAt isn't in toISOString()'s own form seals no wording, so any earlier row is deleted (DECISIONS.md 842)", () => {
  const report = buildReport(loaded.input);
  const key = randomBytes(32);
  const seal = (digest: RunDigest, lines: string[]) =>
    sealedWording(digest.runId, digest, key, () => buildNamedWording({ report, digest, pseudonyms: loaded.pseudonyms, set: digestDataset(report, loaded.pseudonyms), marksRequired: false }), (l) => lines.push(l));
  for (const madeAt of ["2026-11-21T09:00:00Z", "2026-11-21T09:00:00.1Z", "2026-11-21T09:00:00.1234Z", "2026-11-21T09:00:00.000"]) {
    test(`"${madeAt}": no row is written, the earlier one is deleted, the digest and the release stand`, async () => {
      const digest: RunDigest = { ...DIGEST, madeAt };
      const lines: string[] = [];
      assert.equal(seal(digest, lines), null);
      assert.deepEqual(lines, ["A run's portal wording isn't sealed: madeAt_form."], "one line, a fixed word, no value");
      const pool = new FakePool();
      await PATHS["an automatic release"]!(new PostgresWorkerStore(pool), null, digest);
      const texts = pool.texts();
      assert.ok(!texts.includes(PORTAL_WORDING_SQL));
      assert.ok(texts.indexOf(PORTAL_WORDING_DELETE_SQL) > digestSql(texts));
      assert.equal(JSON.stringify(pool.statements[digestSql(texts)]!.values), JSON.stringify((await saved(digest)).values), "the digest's statement as a save with a wording writes it");
      assert.ok(texts.includes(RELEASE_RUN_SQL));
      assert.equal(texts.at(-1), "COMMIT");
    });
  }

  test("toISOString()'s own form seals and writes the wording", async () => {
    const lines: string[] = [];
    const wording = seal(DIGEST, lines);
    assert.ok(wording && wording.digestMadeAt === DIGEST.madeAt);
    assert.ok(!lines.some((l) => l.includes("madeAt_form")));
    const pool = new FakePool();
    await PATHS["an automatic release"]!(new PostgresWorkerStore(pool), wording, DIGEST);
    assert.ok(pool.texts().indexOf(PORTAL_WORDING_SQL) > digestSql(pool.texts()));
  });
});

/** The digest's statement as a save with a wording writes it. */
async function saved(digest: RunDigest): Promise<{ text: string; values: unknown[] }> {
  const pool = new FakePool();
  await PATHS["an automatic release"]!(new PostgresWorkerStore(pool), WORDING, digest);
  return pool.statements[digestSql(pool.texts())]!;
}

// ---------------------------------------------------------------- end to end, a planted name

const NAME = "Zebedee Quillfeather";
const ADMIN = "Jo Ellis";

/** The org as recorded, with one user's name changed wherever Salesforce returns it. */
class Renamed implements Transport {
  readonly #inner: Transport;
  readonly #from: string;
  readonly #to: string;
  constructor(inner: Transport, from: string, to: string) {
    this.#inner = inner;
    this.#from = JSON.stringify(from);
    this.#to = JSON.stringify(to);
  }
  async send(request: TransportRequest): Promise<TransportResponse> {
    const res = await this.#inner.send(request);
    return { status: res.status, header: (name) => res.header(name), text: res.text.split(this.#from).join(this.#to) };
  }
}

async function automaticRun(key: Buffer | null) {
  const deps = baseDeps({ dataTransport: new Renamed(new AutomaticReplay(), ADMIN, NAME), automatic: { on: true }, micrositeKey: key });
  deps.store.addRun(runInput({ run: consoleRun({ reviewMode: "automatic" }), calibration: await automaticSyntheticCalibration(), intake: null, answers: [] }));
  await deps.tokens.save(syntheticConnection());
  const ran = await createJobHandler(deps)({ kind: "run", runId: RUN_ID }, { final: false });
  return { deps, store: deps.store, ran };
}

/** Everything the store holds in the clear, as text: the sealed values left out, searched apart. */
function plainStore(store: MemoryWorkerStore): string {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(store)) out[k] = v instanceof Map ? [...v.entries()] : v;
  return JSON.stringify(out, (key, value) => (key === "sealed" || key === "sealedPages" ? "[sealed]" : value));
}
const holdsPlain = (bytes: Buffer, name: string): boolean => ["utf8", "latin1", "utf16le"].some((enc) => bytes.includes(Buffer.from(name, enc as BufferEncoding)));
/** Every file under a folder, by its path. */
const filesUnder = (dir: string): string[] => readdirSync(dir).flatMap((n) => (statSync(join(dir, n)).isDirectory() ? filesUnder(join(dir, n)) : [join(dir, n)]));

describe(`an automatic run whose admin is called "${NAME}", with a microsite key (DECISIONS.md 840)`, async () => {
  const key = randomBytes(32);
  const { deps, store, ran } = await automaticRun(key);
  const without = await automaticRun(null);
  const digest = store.getRunDigest(RUN_ID)!;
  const row = store.wordings.get(RUN_ID)!;
  const opened = row ? openNamedForTests(row.sealed, RUN_ID, digest.madeAt, key) : null;

  test("is released by code, and its wording row is bound to the digest written with it", () => {
    assert.deepEqual(ran, { outcome: "done", detail: `Run ${RUN_ID} is released` });
    assert.ok(row, "a wording row was written");
    assert.equal(row.digestMadeAt, digest.madeAt);
    assert.equal(row.version, 1);
    assert.equal(row.madeAt, digest.madeAt);
    assert.equal(row.expiresAt, new Date(Date.UTC(2027, 9, 31, 12)).toISOString(), "12 calendar months on");
  });

  test("the opened plaintext names them, in the finding's own words", () => {
    assert.ok(opened, "it opens under the run, the digest's madeAt and the subkey");
    assert.ok(JSON.stringify(opened).includes(`${NAME} made 90% of 30 setup changes`));
  });

  test("the name is in no plain column, the digest, the findings rows, any log line, or the sealed text's bytes", () => {
    const plain = plainStore(store);
    assert.ok(!plain.includes(NAME));
    assert.ok(!JSON.stringify(digest).includes(NAME));
    assert.ok(!JSON.stringify(store.runs.get(RUN_ID)!.output!.findings).includes(NAME));
    assert.ok(deps.lines.length > 0 && deps.lines.every((l) => !l.includes(NAME) && !l.includes("Quillfeather")));
    assert.ok(deps.lines.some((l) => l.includes("portal wording names")), "the log says counts");
    assert.ok(!holdsPlain(Buffer.from(row.sealed), NAME) && !holdsPlain(Buffer.from(row.sealed), "Quillfeather"));
  });

  test("the run folder is byte for byte the folder made without a key: nothing of the wording reaches it", () => {
    const dir = join(deps.runsDir, RUN_ID);
    const other = join(without.deps.runsDir, RUN_ID);
    const rel = (root: string) => filesUnder(root).map((f) => f.slice(root.length)).sort();
    assert.deepEqual(rel(dir), rel(other));
    // Two files keep the wall clock's time of a read, the one thing apart between two runs.
    const clockless = (f: string) => readFileSync(f, "utf8").replace(/"(readAt|finishedAt|startedAt)": "[^"]+"/g, '"$1": "(time)"');
    for (const f of rel(dir)) assert.equal(clockless(join(dir, f)), clockless(join(other, f)), f);
    // The run's own extracts and map hold the name, as they did before 840 (rule 7: CRM records stay in the worker); the wording adds none.
    assert.ok(!filesUnder(dir).some((f) => holdsPlain(readFileSync(f), `${NAME} made 90% of 30 setup changes`) && f.endsWith(".json")));
  });

  test("the digest and the release are byte for byte the same without a key, and there is no wording", () => {
    assert.equal(without.store.wordings.size, 0);
    assert.deepEqual(without.ran, ran);
    assert.equal(JSON.stringify(without.store.getRunDigest(RUN_ID)), JSON.stringify(digest));
    const ids = (s: MemoryWorkerStore) => JSON.stringify([...s.releases.entries()], (k, v) => (k === "id" ? "(random)" : v));
    assert.equal(ids(without.store), ids(store));
    assert.deepEqual([...without.store.held], [...store.held]);
    assert.equal(without.store.runs.get(RUN_ID)!.run.status, store.runs.get(RUN_ID)!.run.status);
  });

});

// ---------------------------------------------------------------- end to end, a consultant-led run (DECISIONS.md 842)

/** Drive as plain maps, for a make that needs somewhere to put the files. */
class StubDrive implements DocumentDrive {
  readonly rootFolderId = "root-folder-0001";
  readonly items = new Map<string, DriveItem & { parent: string; folder: boolean }>();
  #next = 1;
  #add(parent: string, name: string, folder: boolean): DriveItem {
    const id = `drive-item-${String(this.#next++).padStart(4, "0")}`;
    const item = { id, name, url: `https://drive.example.com/${id}`, parent, folder, createdAt: "2026-11-04T18:00:00.000Z" };
    this.items.set(id, item);
    return item;
  }
  async folder(id: string) {
    const f = this.items.get(id);
    return f?.folder ? f : null;
  }
  async folders(parentId: string) {
    return [...this.items.values()].filter((i) => i.parent === parentId && i.folder);
  }
  async files(parentId: string) {
    return [...this.items.values()].filter((i) => i.parent === parentId && !i.folder);
  }
  async createFolder(parentId: string, name: string) {
    return this.#add(parentId, name, true);
  }
  async putFile(parentId: string, name: string, _mime: string, _body: Buffer, replaceId?: string) {
    return replaceId ? this.items.get(replaceId)! : this.#add(parentId, name, false);
  }
  async moveFile(id: string, _from: string, to: string) {
    this.items.get(id)!.parent = to;
  }
}

/** The recorded org with its admin renamed: the run job, then every section approved and the documents made. */
async function consultantRun(key: Buffer | null) {
  const deps = baseDeps({ dataTransport: new Renamed(new ReplayTransport(loadRecording()), ADMIN, NAME), drive: new StubDrive(), micrositeKey: key });
  await deps.tokens.save(syntheticConnection());
  deps.store.addRun(runInput());
  const ran = await createJobHandler(deps)({ kind: "run", runId: RUN_ID }, { final: true });
  const dir = join(deps.runsDir, RUN_ID);
  const sections: ReportSection[] = [];
  const versions: SectionVersion[] = [];
  for (const out of Object.values(buildReport(loadRun(dir).input).outputs)) {
    for (const s of out.sections) {
      sections.push({ ...s, status: "approved", approval: { approvedBy: "consultant@example.com", approvedAt: "2026-11-04T18:00:00.000Z" } });
      versions.push(out.versions.find((v) => v.id === s.currentVersionId)!);
    }
  }
  deps.store.addDocumentsJob({ run: consoleRun({ status: "released" }), intake: { ...INTAKE, customerName: "Synthetic Co" }, sections, versions, overrides: [], preparedBy: null, state: "queued", driveFolderId: null, files: [] });
  const made = await processDocumentsJob(RUN_ID, deps, { final: true });
  return { deps, store: deps.store, ran, made };
}

describe(`a consultant-led run whose admin is called "${NAME}", its documents made with a key and without (DECISIONS.md 840, 842)`, async () => {
  const key = randomBytes(32);
  const withKey = await consultantRun(key);
  const without = await consultantRun(null);
  const digest = withKey.store.getRunDigest(RUN_ID)!;
  const row = withKey.store.wordings.get(RUN_ID)!;
  const opened = row ? openNamedForTests(row.sealed, RUN_ID, digest.madeAt, key) : null;

  test("the run and the documents are done, and the documents' make wrote a wording bound to its digest", () => {
    assert.equal(withKey.ran.outcome, "done", withKey.ran.detail);
    assert.equal(withKey.made.outcome, "done", withKey.made.detail);
    assert.ok(digest, "a digest was written");
    assert.ok(row, "a wording row was written");
    assert.equal(row.digestMadeAt, digest.madeAt);
  });

  test("the row opens and holds the name, with its marks where the run's sentences have them", () => {
    assert.ok(opened, "it opens under the run, the digest's madeAt and the subkey");
    const fields = Object.values(opened.findings).flatMap((f) => Object.values(f));
    const named = fields.filter((f) => f.text.includes(NAME));
    assert.ok(named.length > 0, "the name is in the opened plaintext");
    for (const f of named) {
      if (!f.orgWords) continue;
      for (let at = f.text.indexOf(NAME); at >= 0; at = f.text.indexOf(NAME, at + 1)) assert.ok(f.orgWords.some((s) => s.start <= at && at + NAME.length <= s.end), `${NAME} at ${at} is marked as the org's`);
    }
    assert.ok(named.some((f) => f.orgWords), "some field naming them carries marks");
  });

  test("the name is absent from the digest, the store's plain values, the findings rows, the logs and the sealed bytes", () => {
    assert.ok(!JSON.stringify(digest).includes(NAME));
    assert.ok(!plainStore(withKey.store).includes(NAME));
    assert.ok(!JSON.stringify(withKey.store.runs.get(RUN_ID)!.output!.findings).includes(NAME));
    assert.ok(withKey.deps.lines.every((l) => !l.includes(NAME) && !l.includes("Quillfeather")));
    assert.ok(!holdsPlain(Buffer.from(row.sealed), NAME) && !holdsPlain(Buffer.from(row.sealed), "Quillfeather"));
  });

  test("the digest is byte for byte the same without a key, and there is no wording", () => {
    assert.equal(without.made.outcome, "done");
    assert.equal(without.store.wordings.size, 0);
    assert.equal(JSON.stringify(without.store.getRunDigest(RUN_ID)), JSON.stringify(digest));
  });

  test("a later make whose digest can't be built deletes the digest and its wording with it (the memory store, as ON DELETE CASCADE)", async () => {
    const real = withKey.deps.renderReleased ?? renderReleased;
    Object.assign(withKey.deps, { renderReleased: async (...args: Parameters<typeof renderReleased>) => ({ ...(await real(...args)), digest: { ok: false as const, error: "TypeError" } }) });
    withKey.store.documents.get(RUN_ID)!.input.state = "queued";
    assert.equal((await processDocumentsJob(RUN_ID, withKey.deps, { final: true })).outcome, "done");
    assert.equal(withKey.store.getRunDigest(RUN_ID), null);
    assert.equal(withKey.store.wordings.size, 0);
    assert.ok(withKey.store.writes.some((w) => w.method === "deleteRunDigest"));
  });
});
