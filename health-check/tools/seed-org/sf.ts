// The only way this tool reaches Salesforce: by spawning the `sf` command line
// tool against the pinned alias. Our code never reads, stores or prints a token
// or session id; `sf` holds those. Nothing here imports from the engine
// (DECISIONS.md 871), so no engine code path can reach these writes.

import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { assertAlias, assertOrgRow, PINNED_ALIAS, type OrgRow } from "./pin.ts";

export const API_VERSION = "66.0";

export type SfResult = { code: number; stdout: string; stderr: string };
/** Runs `sf` with these arguments. Tests pass a fake. */
export type SfRunner = (args: string[], input?: string) => SfResult;

export const realRunner: SfRunner = (args, input) => {
  const r = spawnSync("sf", args, {
    input,
    encoding: "utf8",
    timeout: 10 * 60_000,
    maxBuffer: 512 * 1024 * 1024,
    // JSON errors on stdout; no update nag in the output we parse.
    env: { ...process.env, SF_JSON_TO_STDOUT: "true", SF_SKIP_NEW_VERSION_CHECK: "true", SF_AUTOUPDATE_DISABLE: "true" },
  });
  if (r.error) return { code: 1, stdout: "", stderr: String(r.error.message) };
  return { code: r.status ?? 1, stdout: r.stdout ?? "", stderr: r.stderr ?? "" };
};

export class SfCallError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "SfCallError";
  }
}

export type RecordResult = { id?: string; success: boolean; errors: { statusCode?: string; message?: string }[] };
export type NewRecord = { sobject: string; fields: Record<string, unknown> };
export type RecordUpdate = { sobject: string; id: string; fields: Record<string, unknown> };
export type Row = Record<string, unknown>;

const COLLECTIONS = `/services/data/v${API_VERSION}/composite/sobjects`;
// Lead and Case writes would otherwise run the org's active assignment rules.
const NO_ASSIGN = "Sforce-Auto-Assign:FALSE";

function errorText(body: unknown): string {
  if (Array.isArray(body)) return body.map((e) => `${e?.errorCode ?? e?.statusCode ?? "ERROR"}: ${e?.message ?? ""}`).join("; ");
  if (body && typeof body === "object") {
    const b = body as Record<string, unknown>;
    return `${b.name ?? b.errorCode ?? "ERROR"}: ${b.message ?? ""}`;
  }
  return String(body).slice(0, 500);
}

function parse(out: string): unknown {
  try {
    return JSON.parse(out);
  } catch {
    return out;
  }
}

/**
 * One client per command run, bound to the pinned alias. Every write re-reads the
 * Organization row first, so a write can never go anywhere the pin has not just
 * confirmed.
 */
export class Sf {
  readonly alias: string;
  /** `sf` invocations made, each at least one API request. */
  calls = 0;
  private readonly run: SfRunner;

  constructor(run: SfRunner, alias: unknown) {
    assertAlias(alias);
    this.alias = PINNED_ALIAS;
    this.run = run;
  }

  private send(args: string[], input?: string): SfResult {
    // Belt and braces: the alias in every argument list is the pinned constant.
    const at = args.indexOf("--target-org");
    if (at < 0 || args[at + 1] !== PINNED_ALIAS) throw new SfCallError("internal: an sf call without the pinned --target-org");
    this.calls++;
    return this.run(args, input);
  }

  private json(args: string[]): unknown {
    const r = this.send([...args, "--json"]);
    const body = parse(r.stdout) as { status?: number; result?: unknown; name?: string; message?: string };
    if (r.code !== 0 || !body || typeof body !== "object" || body.status !== 0) {
      throw new SfCallError(`sf ${args.slice(0, 3).join(" ")} failed: ${errorText(body) || r.stderr.slice(0, 300)}`);
    }
    return body.result;
  }

  /** Reads Organization through the alias and throws unless it is the pinned org. */
  pin(): void {
    let row: OrgRow | undefined;
    try {
      const result = this.json(["data", "query", "--target-org", this.alias, "--query", "SELECT Id, OrganizationType, IsSandbox FROM Organization"]) as { records?: OrgRow[] };
      row = result?.records?.[0];
    } catch {
      row = undefined;
    }
    assertOrgRow(row);
  }

  query(soql: string): Row[] {
    const result = this.json(["data", "query", "--target-org", this.alias, "--query", soql]) as { records?: Row[] };
    return (result?.records ?? []).map((r) => {
      const { attributes: _a, ...rest } = r as Row;
      return rest;
    });
  }

  count(soql: string): number {
    const result = this.json(["data", "query", "--target-org", this.alias, "--query", soql]) as { totalSize?: number };
    return result?.totalSize ?? 0;
  }

  describe(sobject: string): { fields: { name: string; picklistValues?: { value: string; active: boolean; defaultValue: boolean }[] }[] } {
    return this.json(["sobject", "describe", "--sobject", sobject, "--target-org", this.alias]) as never;
  }

  limits(): { name: string; max: number; remaining: number }[] {
    return this.json(["org", "list", "limits", "--target-org", this.alias]) as never;
  }

  private rest(method: "POST" | "PATCH" | "DELETE", path: string, body?: unknown): unknown {
    const args = ["api", "request", "rest", path, "--method", method, "--target-org", this.alias, "--header", NO_ASSIGN];
    if (body !== undefined) args.push("--body", "-");
    const r = this.send(args, body === undefined ? undefined : JSON.stringify(body));
    const parsed = parse(r.stdout);
    const where = `${method} ${path.split("?")[0]}`;
    // An error list from Salesforce means the call was refused and nothing was written.
    if (r.code !== 0 && Array.isArray(parsed)) throw new SfCallError(`${where} failed: ${errorText(parsed)}`);
    // Anything else may or may not have reached Salesforce.
    if (r.code !== 0 || !Array.isArray(parsed)) throw new SfCallError(`${where} got no answer: ${r.stderr.replace(/.*update available.*\n?/gi, "").slice(0, 300)}`);
    return parsed;
  }

  /** Up to 200 inserts in one call. Results are in the same order as the records. */
  create(records: NewRecord[]): RecordResult[] {
    this.pin();
    const body = { allOrNone: false, records: records.map((r) => ({ attributes: { type: r.sobject }, ...r.fields })) };
    return this.rest("POST", COLLECTIONS, body) as RecordResult[];
  }

  /** Up to 200 updates in one call, each record at most once. */
  update(records: RecordUpdate[]): RecordResult[] {
    this.pin();
    const body = { allOrNone: false, records: records.map((r) => ({ attributes: { type: r.sobject }, id: r.id, ...r.fields })) };
    return this.rest("PATCH", COLLECTIONS, body) as RecordResult[];
  }

  /** Deletes exactly these ids (up to 200). Never takes a query. */
  remove(ids: string[]): RecordResult[] {
    this.pin();
    return this.rest("DELETE", `${COLLECTIONS}?allOrNone=false&ids=${ids.join(",")}`) as RecordResult[];
  }

  /**
   * Runs anonymous Apex. Used only to convert leads, because the REST API has no
   * lead conversion and the tool may not hold a session for the SOAP call.
   */
  apex(code: string): { success: boolean; compiled: boolean; compileProblem?: string; exceptionMessage?: string; logs?: string } {
    this.pin();
    const dir = mkdtempSync(join(tmpdir(), "seed-org-"));
    try {
      const file = join(dir, "run.apex");
      writeFileSync(file, code);
      const r = this.send(["apex", "run", "--file", file, "--target-org", this.alias, "--json"]);
      const body = parse(r.stdout) as { status?: number; result?: { success: boolean; compiled: boolean; compileProblem?: string; exceptionMessage?: string; logs?: string }; message?: string };
      if (!body || typeof body !== "object" || !body.result) throw new SfCallError(`sf apex run failed: ${errorText(body) || r.stderr.slice(0, 300)}`);
      return body.result;
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }
}
