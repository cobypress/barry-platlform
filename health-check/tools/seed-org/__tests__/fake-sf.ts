// A small in-memory Salesforce behind a fake `sf` runner: enough of query,
// describe, limits, sObject collections and anonymous Apex lead conversion for
// the tool's tests. It records every argument list it was given.

import { readFileSync } from "node:fs";
import type { SfResult, SfRunner } from "../sf.ts";
import { PINNED_ORG_ID } from "../pin.ts";

type Rec = { sobject: string; fields: Record<string, unknown> };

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
  calls: string[][] = [];
  /** 1-based call number that answers with a Salesforce error. */
  failAt?: number;
  /** A user insert answers with this error, as an org without licences would. */
  refuseUsers?: string;
  private seq = 0;

  add(sobject: string, fields: Record<string, unknown>): string {
    const id = `${PREFIX[sobject] ?? "a00"}${String(++this.seq).padStart(12, "0")}AAA`;
    this.records.set(id, { sobject, fields: { ...fields } });
    if (sobject === "Opportunity") {
      this.history.push(id);
      (this.records.get(id) as Rec).fields.IsClosed = /^Closed/.test(String(fields.StageName));
    }
    return id;
  }

  count(sobject: string): number {
    return [...this.records.values()].filter((r) => r.sobject === sobject).length;
  }

  runner: SfRunner = (args, input) => {
    this.calls.push(args);
    if (this.failAt !== undefined && this.calls.length === this.failAt) {
      return args[0] === "api"
        ? { code: 1, stdout: JSON.stringify([{ errorCode: "SERVER_UNAVAILABLE", message: "fake failure" }]), stderr: "" }
        : { code: 1, stdout: JSON.stringify({ status: 1, name: "FakeFailure", message: "fake failure" }), stderr: "" };
    }
    if (args[0] === "data" && args[1] === "query") return this.query(arg(args, "--query") as string);
    if (args[0] === "sobject" && args[1] === "describe") return ok(this.describe(arg(args, "--sobject") as string));
    if (args[0] === "org" && args[1] === "list" && args[2] === "limits") return ok([{ name: "DataStorageMB", max: 250, remaining: 240 }, { name: "DailyApiRequests", max: 50000, remaining: 49000 }]);
    if (args[0] === "api") return this.rest(args[5] as string, args[3] as string, input);
    if (args[0] === "apex") return this.apex(readFileSync(arg(args, "--file") as string, "utf8"));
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
    if (/FROM (LeadHistory|CaseHistory)/.test(soql)) return ok({ records: [], totalSize: 0 });
    const count = soql.match(/^SELECT COUNT\(\) FROM (\w+)(.*)$/);
    if (count) {
      const ids = idsIn(soql);
      const n = [...this.records].filter(([id, r]) => r.sobject === count[1] && (!ids.length || ids.includes(id)) && (count[1] !== "User" || r.fields.IsActive !== false)).length;
      return ok({ records: [], totalSize: n });
    }
    const lead = soql.match(/FROM Lead WHERE Id IN/);
    if (lead) return rows(idsIn(soql).filter((id) => this.records.has(id)).map((id) => ({ Id: id, ...this.records.get(id)?.fields })));
    const child = soql.match(/SELECT AccountId FROM (\w+) WHERE AccountId IN/);
    if (child) {
      const ids = idsIn(soql);
      return rows([...this.records.values()].filter((r) => r.sobject === child[1] && ids.includes(String(r.fields.AccountId))).map((r) => ({ AccountId: r.fields.AccountId })));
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
        if (rec.sobject === "Opportunity" && fields.StageName !== undefined && fields.StageName !== rec.fields.StageName) this.history.push(id as string);
        Object.assign(rec.fields, fields);
        if (rec.sobject === "Opportunity") rec.fields.IsClosed = /^Closed/.test(String(rec.fields.StageName));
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
      lead.fields.ConvertedAccountId = accountId;
      lead.fields.ConvertedContactId = this.add("Contact", { LastName: lead.fields.LastName, AccountId: accountId });
      lead.fields.ConvertedOpportunityId = m[2] === "false" ? this.add("Opportunity", { Name: "converted", AccountId: accountId, StageName: "Prospecting" }) : null;
    }
    return ok({ success: true, compiled: true, logs: "" });
  }
}
