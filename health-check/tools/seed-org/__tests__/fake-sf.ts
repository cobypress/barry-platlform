// A small in-memory Salesforce behind a fake `sf` runner: enough of query,
// describe, limits, sObject collections and anonymous Apex lead conversion for
// the tool's tests. It records every argument list it was given.

import { existsSync, mkdirSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";
import type { SfResult, SfRunner } from "../sf.ts";
import { PINNED_ORG_ID } from "../pin.ts";

type Rec = { sobject: string; fields: Record<string, unknown> };

/**
 * The username behind hc-seed in the fake. It carries our own username marker on
 * purpose, so the "never the signed-in user" rule is tested on its own.
 */
export const HOME = "seed.admin.hcseed871@example.com";
export const OTHER = "someone@production.example.org";

const PREFIX: Record<string, string> = { User: "005", Account: "001", Contact: "003", Opportunity: "006", Lead: "00Q", Case: "500", Campaign: "701", CampaignMember: "00v", Task: "00T", Event: "00U" };
const ok = (result: unknown): SfResult => ({ code: 0, stdout: JSON.stringify({ status: 0, result }), stderr: "" });
const arg = (args: string[], flag: string): string | undefined => {
  const i = args.indexOf(flag);
  return i < 0 ? undefined : args[i + 1];
};
const idsIn = (soql: string): string[] => [...(soql.match(/IN \(([^)]*)\)/)?.[1] ?? "").matchAll(/'([^']+)'/g)].map((m) => m[1] as string);

export class FakeOrg {
  org: Record<string, unknown> = { Id: PINNED_ORG_ID, OrganizationType: "Developer Edition", IsSandbox: false };
  records = new Map<string, Rec>();
  /** Opportunity id per history row (insert, then each stage change). */
  history: string[] = [];
  /** The fake's own clock: every record and history row is stamped with it, a second apart. */
  clock = Date.parse("2026-12-03T12:00:00.000Z");
  /** OpportunityHistory as the engine reads it. */
  oppRows: { Id: string; OpportunityId: string; StageName: string; Amount: number | null; CloseDate: string; CreatedDate: string }[] = [];
  /** LeadHistory rows for Status, kept only once `setup` has switched tracking on. */
  leadHistory: { Id: string; LeadId: string; CreatedDate: string }[] = [];
  leadHistoryOn = false;
  caseHistory: { CaseId: string; OldValue: string | null; NewValue: string; CreatedDate: string }[] = [];
  /** The Lead object's metadata as a retrieve returns it; a deploy changes it. */
  leadMeta: { object: string; field: string | null } = {
    object: `<?xml version="1.0" encoding="UTF-8"?>\n<CustomObject xmlns="http://soap.sforce.com/2006/04/metadata">\n    <enableFeeds>false</enableFeeds>\n    <enableHistory>false</enableHistory>\n    <sharingModel>ReadWriteTransfer</sharingModel>\n</CustomObject>\n`,
    field: `<?xml version="1.0" encoding="UTF-8"?>\n<CustomField xmlns="http://soap.sforce.com/2006/04/metadata">\n    <fullName>Status</fullName>\n    <trackFeedHistory>false</trackFeedHistory>\n    <trackHistory>false</trackHistory>\n    <type>Picklist</type>\n</CustomField>\n`,
  };
  /** The field is only in a retrieve that names it. */
  fieldOnlyByName = false;
  /** A deploy answers with this component failure. */
  refuseDeploy?: string;
  deploys: { dryRun: boolean; files: Record<string, string> }[] = [];
  calls: string[][] = [];
  /** 1-based call number that answers with a Salesforce error. */
  failAt?: number;
  /** A user insert answers with this error, as an org without licences would. */
  refuseUsers?: string;
  /** What `sf alias list` answers; tests re-point hc-seed to stage the race. */
  aliases: Record<string, string> = { "hc-seed": HOME, prod: OTHER };
  /** Calls that named any username but the pinned org's. */
  stray: string[][] = [];
  onCall?: (args: string[]) => void;
  /** The org's own users, which the tool did not make. */
  orgUsers = [
    { Id: "005000000000901AAA", Username: HOME, Email: "admin@example.com" },
    { Id: "005000000000902AAA", Username: "owner@black-cloud.example.org", Email: "owner@black-cloud.example.org" },
  ];
  private seq = 0;

  /** The clock's time as Salesforce writes it, then a second on. */
  stamp(): string {
    const at = new Date(this.clock).toISOString().replace("Z", "+0000");
    this.clock += 1000;
    return at;
  }

  private oppRow(id: string, f: Record<string, unknown>, at: string): void {
    this.history.push(id);
    this.oppRows.push({ Id: `008${String(this.oppRows.length + 1).padStart(12, "0")}AAA`, OpportunityId: id, StageName: String(f.StageName), Amount: typeof f.Amount === "number" ? f.Amount : null, CloseDate: String(f.CloseDate ?? at.slice(0, 10)), CreatedDate: at });
  }

  add(sobject: string, fields: Record<string, unknown>): string {
    const id = `${PREFIX[sobject] ?? "a00"}${String(++this.seq).padStart(12, "0")}AAA`;
    const at = this.stamp();
    const f: Record<string, unknown> = { CreatedDate: at, ...fields };
    this.records.set(id, { sobject, fields: f });
    if (sobject === "Opportunity") {
      f.IsClosed = /^Closed/.test(String(f.StageName));
      f.IsWon = f.StageName === "Closed Won";
      this.oppRow(id, f, at);
    }
    if (sobject === "Lead") f.IsConverted ??= false;
    if (sobject === "Case") {
      f.Status ??= "New";
      f.IsClosed = f.Status === "Closed";
      f.ClosedDate = f.IsClosed ? at : null;
    }
    return id;
  }

  count(sobject: string): number {
    return [...this.records.values()].filter((r) => r.sobject === sobject).length;
  }

  runner: SfRunner = (args, input, cwd) => {
    this.calls.push(args);
    this.onCall?.(args);
    if (args[0] === "alias" && args[1] === "list") return ok(Object.entries(this.aliases).map(([alias, value]) => ({ alias, value })));
    if (this.failAt !== undefined && this.calls.length === this.failAt) {
      // Like the real sf, an error text may echo the username it ran as.
      return args[0] === "api"
        ? { code: 1, stdout: JSON.stringify([{ errorCode: "SERVER_UNAVAILABLE", message: `fake failure for ${HOME}` }]), stderr: "" }
        : { code: 1, stdout: JSON.stringify({ status: 1, name: "FakeFailure", message: `fake failure for ${HOME.toUpperCase()}` }), stderr: "" };
    }
    // A call naming any other user reaches another org: its reads show that org, its writes are recorded and refused.
    const target = arg(args, "--target-org");
    if (target !== HOME) {
      if (args[0] === "data" && /FROM Organization/.test(arg(args, "--query") ?? "")) return ok({ records: [{ Id: "00D00000000PRODAAA", OrganizationType: "Enterprise Edition", IsSandbox: false }], totalSize: 1 });
      this.stray.push(args);
      return { code: 1, stdout: JSON.stringify([{ errorCode: "WRONG_ORG", message: `reached the org of ${target}` }]), stderr: "" };
    }
    if (args[0] === "data" && args[1] === "query") return this.query(arg(args, "--query") as string);
    if (args[0] === "sobject" && args[1] === "describe") return ok(this.describe(arg(args, "--sobject") as string));
    if (args[0] === "org" && args[1] === "list" && args[2] === "limits") return ok([{ name: "DataStorageMB", max: 250, remaining: 240 }, { name: "DailyApiRequests", max: 50000, remaining: 49000 }]);
    if (args[0] === "api") return this.rest(args[5] as string, args[3] as string, input);
    if (args[0] === "apex") return this.apex(readFileSync(arg(args, "--file") as string, "utf8"));
    if (args[0] === "project") return this.metadata(args, cwd);
    throw new Error(`fake sf: unexpected ${args.join(" ")}`);
  };

  private query(soql: string): SfResult {
    const rows = (records: Record<string, unknown>[]) => ok({ records, totalSize: records.length });
    if (/FROM Organization/.test(soql)) return rows([this.org]);
    if (/FROM OpportunityStage/.test(soql)) {
      const open = ["Prospecting", "Qualification", "Needs Analysis", "Value Proposition", "Id. Decision Makers", "Perception Analysis", "Proposal/Price Quote", "Negotiation/Review"];
      return rows([...open.map((s, i) => ({ ApiName: s, IsClosed: false, IsWon: false, SortOrder: i + 1 })), { ApiName: "Closed Won", IsClosed: true, IsWon: true, SortOrder: 9 }, { ApiName: "Closed Lost", IsClosed: true, IsWon: false, SortOrder: 10 }]);
    }
    if (/FROM LeadStatus/.test(soql)) return rows([{ ApiName: "Open - Not Contacted", IsDefault: true, IsConverted: false, SortOrder: 1 }, { ApiName: "Working - Contacted", IsDefault: false, IsConverted: false, SortOrder: 2 }, { ApiName: "Closed - Converted", IsDefault: false, IsConverted: true, SortOrder: 3 }, { ApiName: "Closed - Not Converted", IsDefault: false, IsConverted: false, SortOrder: 4 }]);
    if (/FROM CaseStatus/.test(soql)) return rows(["New", "Working", "Escalated", "Closed"].map((s, i) => ({ ApiName: s, IsDefault: i === 0, IsClosed: s === "Closed", SortOrder: i + 1 })));
    if (/FROM TaskStatus/.test(soql)) return rows([{ ApiName: "Not Started", IsDefault: true, IsClosed: false, SortOrder: 1 }, { ApiName: "Completed", IsDefault: false, IsClosed: true, SortOrder: 2 }]);
    if (/FROM Profile/.test(soql)) return rows([{ Id: "00e000000000001AAA", Name: "Standard User" }]);
    if (/FROM OpportunityHistory/.test(soql)) {
      if (/COUNT\(\) FROM/.test(soql)) return ok({ records: [], totalSize: this.history.length });
      const per = new Map<string, number>();
      for (const id of this.history) if (this.records.get(id)?.fields.IsClosed) per.set(id, (per.get(id) ?? 0) + 1);
      return rows([...per].filter(([, n]) => n >= 2).map(([OpportunityId]) => ({ OpportunityId })));
    }
    if (/FROM LeadHistory/.test(soql)) return ok({ records: [], totalSize: this.leadHistory.length });
    if (/FROM CaseHistory/.test(soql)) return ok({ records: [], totalSize: this.caseHistory.length });
    const count = soql.match(/^SELECT COUNT\(\) FROM (\w+)(.*)$/);
    if (count) {
      const ids = idsIn(soql);
      const n = [...this.records].filter(([id, r]) => r.sobject === count[1] && (!ids.length || ids.includes(id)) && (count[1] !== "User" || r.fields.IsActive !== false)).length;
      return ok({ records: [], totalSize: n });
    }
    if (/^SELECT Id, Username, Email FROM User WHERE Id IN/.test(soql)) {
      const ids = idsIn(soql);
      const ours = [...this.records].filter(([id, r]) => r.sobject === "User" && ids.includes(id)).map(([id, r]) => ({ Id: id, Username: r.fields.Username, Email: r.fields.Email }));
      return rows([...ours, ...this.orgUsers.filter((u) => ids.includes(u.Id))]);
    }
    const byId = soql.match(/^SELECT ([\w, ]+) FROM (\w+) WHERE Id IN/);
    if (byId && byId[2] !== "User") {
      const fields = (byId[1] as string).split(", ");
      return rows(idsIn(soql).filter((id) => this.records.get(id)?.sobject === byId[2]).map((id) => Object.fromEntries(fields.map((f) => [f, f === "Id" ? id : (this.records.get(id)?.fields[f] ?? null)]))));
    }
    const child = soql.match(/^SELECT Id, (AccountId|AccountId, WhatId|CampaignId) FROM (\w+) WHERE \(?(AccountId|CampaignId) IN/);
    if (child) {
      const ids = idsIn(soql);
      const parentFields = (child[1] as string).split(", ");
      return rows([...this.records].filter(([, r]) => r.sobject === child[2] && parentFields.some((f) => ids.includes(String(r.fields[f])))).map(([id, r]) => ({ Id: id, ...Object.fromEntries(parentFields.map((f) => [f, r.fields[f] ?? null])) })));
    }
    throw new Error(`fake sf: unexpected query ${soql}`);
  }

  private describe(sobject: string) {
    const lists: Record<string, Record<string, string[]>> = {
      Account: { Industry: ["Retail", "Technology", "Healthcare"], Type: ["Prospect", "Customer - Direct"] },
      Opportunity: { LeadSource: ["Web", "Phone Inquiry", "Partner Referral", "Purchased List", "Other"], Type: ["New Customer", "Existing Customer - Upgrade"] },
      Lead: { LeadSource: ["Web", "Phone Inquiry", "Partner Referral", "Purchased List", "Other"], Rating: ["Hot", "Warm", "Cold"] },
      Case: { Origin: ["Phone", "Email", "Web"], Priority: ["High", "Medium", "Low"] },
      Campaign: { Status: ["Planned", "In Progress", "Completed", "Aborted"], Type: ["Conference", "Webinar", "Email"] },
      Task: { Priority: ["High", "Normal", "Low"] },
    };
    return { fields: Object.entries(lists[sobject] ?? {}).map(([name, values]) => ({ name, picklistValues: values.map((value) => ({ value, active: true, defaultValue: false })) })) };
  }

  private rest(method: string, path: string, input?: string): SfResult {
    const out = (results: unknown[]) => ({ code: 0, stdout: JSON.stringify(results), stderr: "" });
    if (method === "DELETE") {
      const ids = (new URL(`https://x${path}`).searchParams.get("ids") ?? "").split(",");
      return out(ids.map((id) => (this.records.delete(id) ? { id, success: true, errors: [] } : { id, success: false, errors: [{ statusCode: "ENTITY_IS_DELETED", message: "entity is deleted" }] })));
    }
    const body = JSON.parse(input ?? "{}") as { records: ({ attributes: { type: string }; id?: string } & Record<string, unknown>)[] };
    if (body.records.length > 200) throw new Error("fake sf: more than 200 records in one call");
    if (method === "POST") {
      return out(
        body.records.map(({ attributes, ...fields }) => {
          if (attributes.type === "User" && this.refuseUsers) return { success: false, errors: [{ statusCode: "LICENSE_LIMIT_EXCEEDED", message: this.refuseUsers }] };
          return { id: this.add(attributes.type, fields), success: true, errors: [] };
        }),
      );
    }
    const seen = new Set<string>();
    return out(
      body.records.map(({ attributes: _a, id, ...fields }) => {
        const rec = this.records.get(id as string);
        if (!rec || seen.has(id as string)) return { id, success: false, errors: [{ statusCode: "INVALID_ID", message: "bad id" }] };
        seen.add(id as string);
        const at = this.stamp();
        const before = { ...rec.fields };
        Object.assign(rec.fields, fields);
        if (rec.sobject === "Opportunity") {
          rec.fields.IsClosed = /^Closed/.test(String(rec.fields.StageName));
          rec.fields.IsWon = rec.fields.StageName === "Closed Won";
          if (fields.StageName !== undefined && fields.StageName !== before.StageName) this.oppRow(id as string, rec.fields, at);
        }
        if (rec.sobject === "Lead" && fields.Status !== undefined && fields.Status !== before.Status && this.leadHistoryOn) this.leadHistory.push({ Id: `017${String(this.leadHistory.length + 1).padStart(12, "0")}AAA`, LeadId: id as string, CreatedDate: at });
        if (rec.sobject === "Case" && fields.Status !== undefined && fields.Status !== before.Status) {
          this.caseHistory.push({ CaseId: id as string, OldValue: (before.Status as string) ?? null, NewValue: String(fields.Status), CreatedDate: at });
          rec.fields.IsClosed = fields.Status === "Closed";
          rec.fields.ClosedDate = rec.fields.IsClosed ? at : null;
        }
        return { id, success: true, errors: [] };
      }),
    );
  }

  private apex(code: string): SfResult {
    for (const m of code.matchAll(/lc\.setLeadId\('(\w+)'\); lc\.setConvertedStatus\(status\); lc\.setDoNotCreateOpportunity\((true|false)\);(?: lc\.setAccountId\('(\w+)'\);)?/g)) {
      const lead = this.records.get(m[1] as string);
      if (!lead || lead.fields.IsConverted) continue;
      const accountId = m[3] ?? this.add("Account", { Name: String(lead.fields.Company) });
      lead.fields.IsConverted = true;
      lead.fields.Status = "Closed - Converted";
      lead.fields.ConvertedDate = new Date(this.clock).toISOString().slice(0, 10);
      lead.fields.ConvertedAccountId = accountId;
      lead.fields.ConvertedContactId = this.add("Contact", { LastName: lead.fields.LastName, AccountId: accountId });
      lead.fields.ConvertedOpportunityId = m[2] === "false" ? this.add("Opportunity", { Name: "converted", AccountId: accountId, StageName: "Prospecting", OwnerId: lead.fields.OwnerId, LeadSource: lead.fields.LeadSource, CloseDate: new Date(this.clock + 30 * 86_400_000).toISOString().slice(0, 10) }) : null;
    }
    return ok({ success: true, compiled: true, logs: "" });
  }

  /** `sf project retrieve start` and `sf project deploy start`, run in a project folder. */
  private metadata(args: string[], cwd?: string): SfResult {
    if (!cwd || !existsSync(join(cwd, "sfdx-project.json")) || !existsSync(join(cwd, "force-app"))) return { code: 1, stdout: JSON.stringify({ status: 1, name: "InvalidProjectWorkspaceError", message: "not in a project" }), stderr: "" };
    const base = join(cwd, "force-app", "main", "default", "objects", "Lead");
    if (args[1] === "retrieve") {
      const names = args.flatMap((a, i) => (args[i - 1] === "--metadata" ? [a] : []));
      mkdirSync(join(base, "fields"), { recursive: true });
      if (names.includes("CustomObject:Lead")) writeFileSync(join(base, "Lead.object-meta.xml"), this.leadMeta.object);
      if (this.leadMeta.field && (names.includes("CustomField:Lead.Status") || !this.fieldOnlyByName)) writeFileSync(join(base, "fields", "Status.field-meta.xml"), this.leadMeta.field);
      return ok({ success: true, files: [] });
    }
    const files: Record<string, string> = {};
    const walk = (dir: string): void => {
      for (const name of readdirSync(dir)) {
        const p = join(dir, name);
        if (statSync(p).isDirectory()) walk(p);
        else files[relative(cwd, p)] = readFileSync(p, "utf8");
      }
    };
    walk(join(cwd, arg(args, "--source-dir") as string));
    const dryRun = args.includes("--dry-run");
    this.deploys.push({ dryRun, files });
    if (this.refuseDeploy) return { code: 1, stdout: JSON.stringify({ status: 1, name: "FailedDeployError", message: "Deploy failed.", result: { success: false, details: { componentFailures: { fullName: "Lead", problemType: "Error", problem: this.refuseDeploy } } } }), stderr: "" };
    if (!dryRun) {
      for (const [path, text] of Object.entries(files)) {
        if (path.endsWith("Lead.object-meta.xml")) this.leadMeta.object = text;
        if (path.endsWith("Status.field-meta.xml")) this.leadMeta.field = text;
      }
      this.leadHistoryOn = /<enableHistory>true</.test(this.leadMeta.object) && /<trackHistory>true</.test(this.leadMeta.field ?? "");
    }
    return ok({ success: true, details: {} });
  }
}
