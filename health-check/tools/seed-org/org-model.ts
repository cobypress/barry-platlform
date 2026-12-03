// The org's own names for stages, statuses and picklist values, read from the
// org (the stage and status objects, and describe) rather than assumed, and the
// resolver that turns the plan's tokens and references into field values.

import type { Sf } from "./sf.ts";
import type { Value } from "./plan.ts";

export type OrgModel = {
  stages: { open: string[]; won: string; lost: string };
  lead: { open: string; working: string; unqualified: string; converted: string };
  case: { new: string; working: string; escalated: string; closed: string };
  task: { open: string; closed: string };
  picks: Record<string, string[]>;
  profiles: Record<string, string>;
};

const PICKLISTS: Record<string, string[]> = {
  Account: ["Industry", "Type"],
  Opportunity: ["LeadSource", "Type"],
  Lead: ["LeadSource", "Rating"],
  Case: ["Origin", "Priority"],
  Campaign: ["Status", "Type"],
  Task: ["Priority"],
};

const byOrder = (rows: Record<string, unknown>[]) => [...rows].sort((a, b) => Number(a.SortOrder) - Number(b.SortOrder));
const name = (r: Record<string, unknown> | undefined): string | undefined => (r ? String(r.ApiName ?? r.MasterLabel) : undefined);

export function readOrgModel(sf: Sf): OrgModel {
  const stages = byOrder(sf.query("SELECT ApiName, MasterLabel, IsClosed, IsWon, SortOrder FROM OpportunityStage WHERE IsActive = true"));
  const open = stages.filter((s) => !s.IsClosed).map((s) => name(s) as string);
  const won = name(stages.find((s) => s.IsClosed && s.IsWon));
  const lost = name(stages.find((s) => s.IsClosed && !s.IsWon));
  if (open.length < 3 || !won || !lost) throw new Error("the org's opportunity stages need at least 3 open, one won and one lost");

  const leads = byOrder(sf.query("SELECT ApiName, MasterLabel, IsConverted, IsDefault, SortOrder FROM LeadStatus"));
  const leadOpen = leads.find((s) => s.IsDefault) ?? leads.find((s) => !s.IsConverted);
  const leadRest = leads.filter((s) => !s.IsConverted && s !== leadOpen);
  const leadConverted = leads.find((s) => s.IsConverted);
  if (!leadOpen || !leadConverted || !leadRest.length) throw new Error("the org's lead statuses need a default, another open one and a converted one");

  const cases = byOrder(sf.query("SELECT ApiName, MasterLabel, IsClosed, IsDefault, SortOrder FROM CaseStatus"));
  const caseNew = cases.find((s) => s.IsDefault && !s.IsClosed) ?? cases.find((s) => !s.IsClosed);
  const caseOpen = cases.filter((s) => !s.IsClosed && s !== caseNew);
  const caseClosed = cases.find((s) => s.IsClosed);
  if (!caseNew || !caseClosed) throw new Error("the org's case statuses need an open and a closed one");

  const tasks = byOrder(sf.query("SELECT ApiName, MasterLabel, IsClosed, IsDefault, SortOrder FROM TaskStatus"));
  const taskOpen = tasks.find((s) => s.IsDefault && !s.IsClosed) ?? tasks.find((s) => !s.IsClosed);
  const taskClosed = tasks.find((s) => s.IsClosed);
  if (!taskOpen || !taskClosed) throw new Error("the org's task statuses need an open and a closed one");

  const profiles: Record<string, string> = {};
  for (const p of sf.query("SELECT Id, Name FROM Profile WHERE Name = 'Standard User'")) profiles[String(p.Name)] = String(p.Id);

  const picks: Record<string, string[]> = {};
  for (const [sobject, fields] of Object.entries(PICKLISTS)) {
    const d = sf.describe(sobject);
    for (const f of fields) {
      const values = (d.fields.find((x) => x.name === f)?.picklistValues ?? []).filter((v) => v.active).map((v) => v.value);
      picks[`${sobject}.${f}`] = values;
    }
  }

  return {
    stages: { open, won, lost },
    lead: { open: name(leadOpen) as string, working: name(leadRest[0]) as string, unqualified: name(leadRest[leadRest.length - 1]) as string, converted: name(leadConverted) as string },
    case: { new: name(caseNew) as string, working: name(caseOpen[0] ?? caseNew) as string, escalated: name(caseOpen[1] ?? caseOpen[0] ?? caseNew) as string, closed: name(caseClosed) as string },
    task: { open: name(taskOpen) as string, closed: name(taskClosed) as string },
    picks,
    profiles,
  };
}

export class Unresolved extends Error {}

/** Resolves one planned value. A reference to a record not yet made throws Unresolved. */
export function resolveValue(v: Value, model: OrgModel, ids: Record<string, string>): unknown {
  if (v === null || typeof v !== "object") return v;
  if ("ref" in v) {
    const id = ids[v.ref];
    if (!id) throw new Unresolved(`${v.ref} has not been made`);
    return id;
  }
  const [kind, a, b] = v.token.split(":");
  switch (kind) {
    case "stage":
      return a === "won" ? model.stages.won : a === "lost" ? model.stages.lost : model.stages.open[Number(a)];
    case "lead":
      return model.lead[a as keyof OrgModel["lead"]];
    case "case":
      return model.case[a as keyof OrgModel["case"]];
    case "task":
      return model.task[a as keyof OrgModel["task"]];
    case "profile": {
      const id = model.profiles[a as string];
      if (!id) throw new Error(`the org has no profile named ${a}`);
      return id;
    }
    case "pick": {
      const values = model.picks[a as string] ?? [];
      // A picklist the org has emptied is left blank rather than guessed.
      return values.length ? values[Number(b) % values.length] : null;
    }
    default:
      throw new Error(`unknown token ${v.token}`);
  }
}

export function resolveFields(fields: Record<string, Value>, model: OrgModel, ids: Record<string, string>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(fields)) {
    const r = resolveValue(v, model, ids);
    if (r !== null && r !== undefined) out[k] = r;
  }
  return out;
}
