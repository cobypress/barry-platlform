// `seed`: creates what the plan says and the state does not yet hold, walks the
// walked records one update per step so Salesforce writes the history rows, then
// converts the leads marked for it. Safe to run twice: a second run finds
// everything in the state and does nothing.

import { buildPlan, type Planned } from "./plan.ts";
import { readOrgModel, resolveFields, resolveValue, Unresolved, type OrgModel } from "./org-model.ts";
import { keysOf, loadState, newState, saveState, type State } from "./state.ts";
import { SfCallError, type Sf } from "./sf.ts";
import { checkId, inList } from "./ids.ts";

export type Log = (line: string) => void;

export class Stop extends Error {}

/** Creation order: every reference points at something made earlier. */
export const CREATE_ORDER = ["User", "Account", "Contact", "Campaign", "Opportunity", "Lead", "Case", "CampaignMember", "Task", "Event"];
const WALK_ORDER = ["Opportunity", "Lead", "Case"];
const BATCH = 200;

export type Refusals = Map<string, number>;
const note = (refusals: Refusals, sobject: string, errors: { statusCode?: string; message?: string }[]) => {
  for (const e of errors) {
    const line = `${sobject}: ${e.statusCode ?? "ERROR"}: ${e.message ?? ""}`;
    refusals.set(line, (refusals.get(line) ?? 0) + 1);
  }
};

const chunks = <T>(xs: T[], n: number): T[][] => Array.from({ length: Math.ceil(xs.length / n) }, (_, i) => xs.slice(i * n, i * n + n));

/** Loads the state, or starts one, and checks the org still names things as it did. */
export function openState(sf: Sf, dir: string, today: string, log: Log): { state: State; model: OrgModel } {
  const state = loadState(dir) ?? newState(today);
  if (state.inFlight) {
    throw new Stop(`a previous run stopped while creating ${state.inFlight.keys.length} ${state.inFlight.sobject} records and never heard back, so they may exist without being in the state. Run status, compare, and remove "inFlight" from ${dir}/state.json by hand before seeding again.`);
  }
  const model = readOrgModel(sf);
  if (state.model && JSON.stringify(state.model.stages) !== JSON.stringify(model.stages)) {
    throw new Stop("the org's opportunity stages have changed since the first seed; the planned paths no longer fit");
  }
  if (!state.model) log(`Read from the org: ${model.stages.open.length} open stages, lead sources ${JSON.stringify(model.picks["Lead.LeadSource"])}.`);
  state.model = model;
  return { state, model };
}

/** Sends one create call and records what came back. Saves the state either side. */
function createBatch(sf: Sf, dir: string, state: State, model: OrgModel, sobject: string, batch: Planned[], refusals: Refusals, made: Record<string, number>): void {
  state.inFlight = { sobject, keys: batch.map((p) => p.key) };
  saveState(dir, state);
  let results;
  try {
    results = sf.create(batch.map((p) => ({ sobject, fields: resolveFields(p.fields, model, state.ids) })));
  } catch (e) {
    // Only a call that got no answer may have made something; then inFlight stays set.
    if (!(e instanceof SfCallError && /no answer/.test(e.message))) {
      state.inFlight = undefined;
      saveState(dir, state);
    }
    throw e;
  }
  batch.forEach((p, i) => {
    const r = results[i];
    if (r?.success && r.id) {
      state.ids[p.key] = r.id;
      state.objects[p.key] = sobject;
      state.walked[p.key] = 0;
      if (p.walk) state.current[p.key] = String(resolveValue(p.fields[p.walk.field] ?? null, model, state.ids));
      if (sobject === "Campaign" && p.fields.ActualCost !== undefined) (state.costed ??= {})[p.key] = true;
      made[sobject] = (made[sobject] ?? 0) + 1;
    } else {
      note(refusals, sobject, r?.errors ?? [{ message: "no result for this record" }]);
    }
  });
  state.inFlight = undefined;
  saveState(dir, state);
}

export type SeedResult = { made: Record<string, number>; updates: number; converted: number; costed: number; refusals: Refusals; calls: number };

export function seed(sf: Sf, dir: string, today: string, log: Log): SeedResult {
  sf.pin();
  const { state, model } = openState(sf, dir, today, log);
  saveState(dir, state);
  const plan = buildPlan(state.anchor, model.stages.open.length);
  const refusals: Refusals = new Map();
  const made: Record<string, number> = {};
  const callsAtStart = sf.calls;

  try {
    // Users a wipe deactivated come back before anything is assigned to them.
    const asleep = keysOf(state, "User").filter((k) => state.inactive[k]);
    if (asleep.length) assertOurUsers(sf, state, asleep);
    for (const batch of chunks(asleep, BATCH)) {
      const res = sf.update(batch.map((k) => ({ sobject: "User", id: state.ids[k] as string, fields: { IsActive: true } })));
      batch.forEach((k, i) => (res[i]?.success ? delete state.inactive[k] : note(refusals, "User", res[i]?.errors ?? [])));
      saveState(dir, state);
    }

    for (const sobject of CREATE_ORDER) {
      let pending = plan.records.filter((p) => p.sobject === sobject && !state.ids[p.key]);
      // Salesforce refuses a new campaign member on a converted lead. One left unmade by an
      // earlier run can never be made on a later one, so it is left out and said, not counted
      // as a refusal on every run from then on.
      if (sobject === "CampaignMember") {
        const late = pending.filter((p) => state.converted[(p.fields.LeadId as { ref?: string } | undefined)?.ref ?? ""]);
        if (late.length) {
          pending = pending.filter((p) => !late.includes(p));
          log(`CampaignMember: ${late.length} left out, their leads are already converted.`);
        }
      }
      // Records whose parent is missing wait for a later run.
      const ready = pending.filter((p) => {
        try {
          resolveFields(p.fields, model, state.ids);
          return true;
        } catch (e) {
          if (e instanceof Unresolved) {
            note(refusals, sobject, [{ statusCode: "SKIPPED", message: "a record it points at was not made" }]);
            return false;
          }
          throw e;
        }
      });
      for (const batch of chunks(ready, BATCH)) createBatch(sf, dir, state, model, sobject, batch, refusals, made);
      if (ready.length) log(`${sobject}: ${made[sobject] ?? 0} made, ${keysOf(state, sobject).length} in the state.`);
      if (sobject === "User" && pending.length && keysOf(state, "User").length < plan.records.filter((p) => p.sobject === "User").length) {
        throw new Stop(`the org refused to create users, so seeding stopped (the brief says not to work round it): ${[...refusals.keys()].join(" | ")}`);
      }
    }

    // Walks: one update per record per call, so each step is its own change in history.
    let updates = 0;
    for (const sobject of WALK_ORDER) {
      const stuck = new Set<string>();
      for (;;) {
        const due = plan.records.filter((p) => p.sobject === sobject && p.walk && state.ids[p.key] && !stuck.has(p.key) && (state.walked[p.key] ?? 0) < p.walk.steps.length);
        if (!due.length) break;
        for (const batch of chunks(due, BATCH)) {
          const values = batch.map((p) => String(resolveValue(p.walk?.steps[state.walked[p.key] ?? 0] ?? null, model, state.ids)));
          const res = sf.update(batch.map((p, i) => ({ sobject, id: state.ids[p.key] as string, fields: { [p.walk?.field as string]: values[i] } })));
          batch.forEach((p, i) => {
            if (res[i]?.success) {
              state.walked[p.key] = (state.walked[p.key] ?? 0) + 1;
              state.current[p.key] = values[i] as string;
              updates++;
            } else {
              stuck.add(p.key);
              note(refusals, sobject, res[i]?.errors ?? []);
            }
          });
          saveState(dir, state);
        }
      }
    }
    if (updates) log(`Walked: ${updates} stage and status updates.`);

    const converted = convertLeads(sf, dir, state, model, plan.records, refusals);
    if (converted) log(`Converted ${converted} leads.`);
    const costed = costCampaigns(sf, dir, state, plan.records, refusals);
    if (costed) log(`Set the actual cost on ${costed} campaigns.`);
    return { made, updates, converted, costed, refusals, calls: sf.calls - callsAtStart };
  } finally {
    state.calls += sf.calls - callsAtStart;
    saveState(dir, state);
  }
}

/**
 * Campaigns made before the plan carried an actual cost (the first seed, 3
 * December 2026) get it by one update (DECISIONS.md 885). Only campaigns in the
 * state, only the one field.
 */
function costCampaigns(sf: Sf, dir: string, state: State, records: Planned[], refusals: Refusals): number {
  const due = records.filter((p) => p.sobject === "Campaign" && p.fields.ActualCost !== undefined && state.ids[p.key] && !state.costed?.[p.key]);
  if (!due.length) return 0;
  const res = sf.update(due.map((p) => ({ sobject: "Campaign", id: state.ids[p.key] as string, fields: { ActualCost: p.fields.ActualCost } })));
  let n = 0;
  due.forEach((p, i) => {
    if (res[i]?.success) {
      (state.costed ??= {})[p.key] = true;
      n++;
    } else note(refusals, "Campaign", res[i]?.errors ?? []);
  });
  saveState(dir, state);
  return n;
}

/** The marker in every username this tool makes (plan.ts). */
export const OUR_USERNAME = /\.hcseed871@example\.com$/i;

/**
 * Stops unless every one of these users is, as the org shows it now, one of ours:
 * email at example.com, our marker in the username, and not the user `sf` signs
 * in as (DECISIONS.md 872).
 */
export function assertOurUsers(sf: Sf, state: State, keys: string[]): void {
  const ids = keys.map((k) => checkId(state.ids[k], "User"));
  const rows = new Map<string, Record<string, unknown>>();
  for (const batch of chunks(ids, 300)) for (const row of sf.query(`SELECT Id, Username, Email FROM User WHERE Id IN ${inList(batch, "User")}`)) rows.set(String(row.Id), row);
  keys.forEach((key, i) => {
    const row = rows.get(ids[i] as string);
    const ours = row !== undefined && /@example\.com$/i.test(String(row.Email)) && OUR_USERNAME.test(String(row.Username)) && !sf.isSignedInAs(row.Username);
    if (!ours) throw new Stop(`Stopped before writing anything: the user under key ${key} in the state is not one of the users this tool made`);
  });
}

/** Converts leads whose walk is finished. Already-converted ones are found by a read first. */
function convertLeads(sf: Sf, dir: string, state: State, model: OrgModel, records: Planned[], refusals: Refusals): number {
  const due = records.filter((p) => p.convert && state.ids[p.key] && !state.converted[p.key] && (state.walked[p.key] ?? 0) >= (p.walk?.steps.length ?? 0));
  if (!due.length) return 0;
  const idOf = (p: Planned) => state.ids[p.key] as string;
  const record = (rows: Record<string, unknown>[]) => {
    let n = 0;
    for (const row of rows) {
      if (!row.IsConverted) continue;
      const p = due.find((d) => idOf(d) === row.Id);
      if (!p || state.converted[p.key]) continue;
      state.converted[p.key] = true;
      state.current[p.key] = model.lead.converted;
      const existing = p.convert?.account ? state.ids[p.convert.account.ref] : undefined;
      // What conversion made is ours too, so `wipe` can remove it.
      for (const [suffix, sobject, id] of [["account", "Account", row.ConvertedAccountId], ["contact", "Contact", row.ConvertedContactId], ["opportunity", "Opportunity", row.ConvertedOpportunityId]] as const) {
        if (!id || (suffix === "account" && id === existing)) continue;
        state.ids[`${p.key}/${suffix}`] = String(id);
        state.objects[`${p.key}/${suffix}`] = sobject;
      }
      n++;
    }
    saveState(dir, state);
    return n;
  };
  const read = (ids: string[]) => sf.query(`SELECT Id, IsConverted, ConvertedAccountId, ConvertedContactId, ConvertedOpportunityId FROM Lead WHERE Id IN ${inList(ids, "Lead")}`);

  let n = 0;
  for (const batch of chunks(due, 100)) {
    n += record(read(batch.map(idOf)));
    const left = batch.filter((p) => !state.converted[p.key]);
    if (!left.length) continue;
    const lines = left.map((p) => {
      const lead = checkId(idOf(p), "Lead");
      const account = p.convert?.account ? checkId(state.ids[p.convert.account.ref], "Account") : undefined;
      return `lc = new Database.LeadConvert(); lc.setLeadId('${lead}'); lc.setConvertedStatus(status); lc.setDoNotCreateOpportunity(${!p.convert?.createOpportunity});${account ? ` lc.setAccountId('${account}');` : ""} cs.add(lc);`;
    });
    const status = model.lead.converted.replace(/\\/g, "\\\\").replace(/'/g, "\\'");
    const code = [`String status = '${status}';`, "List<Database.LeadConvert> cs = new List<Database.LeadConvert>();", "Database.LeadConvert lc;", ...lines, "for (Database.LeadConvertResult r : Database.convertLead(cs, false)) { if (!r.isSuccess()) { for (Database.Error e : r.getErrors()) System.debug(LoggingLevel.ERROR, 'SEEDORG ' + e.getStatusCode() + ': ' + e.getMessage()); } }"].join("\n");
    const res = sf.apex(code);
    if (!res.success) note(refusals, "Lead conversion", [{ statusCode: res.compiled ? "APEX_EXCEPTION" : "APEX_COMPILE", message: res.exceptionMessage ?? res.compileProblem ?? "" }]);
    const said = [...(res.logs ?? "").matchAll(/SEEDORG ([A-Z_]+): ([^\n|]*)/g)].map((m) => ({ statusCode: m[1], message: (m[2] ?? "").trim() }));
    const got = record(read(left.map(idOf)));
    n += got;
    if (got < left.length) note(refusals, "Lead conversion", said.length ? said : Array.from({ length: left.length - got }, () => ({ statusCode: "NOT_CONVERTED", message: "the lead was not converted and the org gave no reason" })));
  }
  return n;
}
