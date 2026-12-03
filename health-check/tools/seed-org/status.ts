// `status` reads counts back from the org and the state and says where they
// differ. `wipe` sends a delete only for ids in the state, never for the result of
// a query; what Salesforce removes along with a deleted record goes with it.

import { assertOurUsers, CREATE_ORDER, Stop, type Log, type Refusals } from "./seed.ts";
import { keysOf, loadState, saveState, type State } from "./state.ts";
import type { Sf } from "./sf.ts";
import { checkId, inList } from "./ids.ts";

const chunks = <T>(xs: T[], n: number): T[][] => Array.from({ length: Math.ceil(xs.length / n) }, (_, i) => xs.slice(i * n, i * n + n));
const ours = (state: State, sobject: string) => keysOf(state, sobject).filter((k) => !(sobject === "User" && state.inactive[k]));

export type StatusReport = {
  objects: { sobject: string; org: number; state: number; found: number }[];
  differences: string[];
  history: Record<string, number | string>;
  closedWithTwoOrMoreHistoryRows: number | string;
  storage?: { usedMB: number; maxMB: number };
  apiRequests?: { used: number; max: number };
  calls: number;
};

export function status(sf: Sf, dir: string, log: Log): StatusReport {
  const start = sf.calls;
  sf.pin();
  const state = loadState(dir);
  if (!state) throw new Stop(`no state in ${dir}`);
  const objects: StatusReport["objects"] = [];
  const differences: string[] = [];
  for (const sobject of CREATE_ORDER) {
    const keys = ours(state, sobject);
    const org = sf.count(`SELECT COUNT() FROM ${sobject}${sobject === "User" ? " WHERE UserType = 'Standard' AND IsActive = true" : ""}`);
    let found = 0;
    for (const batch of chunks(keys.map((k) => state.ids[k] as string), 300)) found += sf.count(`SELECT COUNT() FROM ${sobject} WHERE Id IN ${inList(batch, sobject)}`);
    objects.push({ sobject, org, state: keys.length, found });
    if (found < keys.length) differences.push(`${sobject}: ${keys.length - found} ids in the state are not in the org`);
    if (org > found) differences.push(`${sobject}: the org has ${org - found} records the state does not hold${sobject === "User" ? " (the org's own users)" : ""}`);
  }
  const history: StatusReport["history"] = {};
  for (const h of ["OpportunityHistory", "LeadHistory", "CaseHistory"]) {
    try {
      history[h] = sf.count(`SELECT COUNT() FROM ${h}`);
    } catch (e) {
      history[h] = `not readable: ${(e as Error).message}`;
    }
  }
  let closedWithTwoOrMoreHistoryRows: number | string;
  try {
    closedWithTwoOrMoreHistoryRows = sf.query("SELECT OpportunityId FROM OpportunityHistory WHERE Opportunity.IsClosed = true GROUP BY OpportunityId HAVING COUNT(Id) >= 2").length;
  } catch (e) {
    closedWithTwoOrMoreHistoryRows = `not readable: ${(e as Error).message}`;
  }
  const limits = sf.limits();
  const storage = limits.find((l) => l.name === "DataStorageMB");
  const api = limits.find((l) => l.name === "DailyApiRequests");
  const report: StatusReport = {
    objects,
    differences,
    history,
    closedWithTwoOrMoreHistoryRows,
    storage: storage ? { usedMB: storage.max - storage.remaining, maxMB: storage.max } : undefined,
    apiRequests: api ? { used: api.max - api.remaining, max: api.max } : undefined,
    calls: 0,
  };
  report.calls = sf.calls - start;
  state.calls += report.calls;
  saveState(dir, state);
  log(`${"Object".padEnd(16)}${"in org".padStart(8)}${"in state".padStart(10)}${"found".padStart(8)}`);
  for (const o of objects) log(`${o.sobject.padEnd(16)}${String(o.org).padStart(8)}${String(o.state).padStart(10)}${String(o.found).padStart(8)}`);
  for (const [h, n] of Object.entries(history)) log(`${h}: ${n}`);
  log(`Closed opportunities with two or more history rows: ${closedWithTwoOrMoreHistoryRows}`);
  if (report.storage) log(`Data storage: ${report.storage.usedMB} MB used of ${report.storage.maxMB} MB`);
  if (report.apiRequests) log(`API requests in the last 24 hours: ${report.apiRequests.used} of ${report.apiRequests.max}`);
  log(differences.length ? `Differences:\n  ${differences.join("\n  ")}` : "The org and the state agree.");
  return report;
}

/** Children first, so a parent's delete finds as little as possible to take with it. */
const WIPE_ORDER = ["CampaignMember", "Task", "Event", "Case", "Opportunity", "Contact", "Lead", "Account", "Campaign"];

/**
 * Parents whose delete would take a record the state does not hold: an account
 * with anyone else's contact, deal, case, task or event, a campaign with anyone
 * else's member. Read before anything is deleted, so the answer does not depend
 * on how far the wipe got.
 */
function heldParents(sf: Sf, state: State): Set<string> {
  const ours = new Set(Object.values(state.ids));
  const held = new Set<string>();
  const check = (parents: string[], parentObject: string, soql: (list: string) => string, parentOf: (row: Record<string, unknown>) => unknown[], allRows = false) => {
    for (const batch of chunks(parents, 200)) {
      for (const row of sf.query(soql(inList(batch, parentObject)), allRows)) {
        if (ours.has(String(row.Id))) continue;
        for (const p of parentOf(row)) if (batch.includes(String(p))) held.add(String(p));
      }
    }
  };
  const accounts = keysOf(state, "Account").map((k) => checkId(state.ids[k], "Account"));
  for (const child of ["Contact", "Opportunity", "Case"]) check(accounts, "Account", (l) => `SELECT Id, AccountId FROM ${child} WHERE AccountId IN ${l}`, (r) => [r.AccountId]);
  // Archived activities go with the account too, so these are read with --all-rows.
  for (const child of ["Task", "Event"]) check(accounts, "Account", (l) => `SELECT Id, AccountId, WhatId FROM ${child} WHERE (AccountId IN ${l} OR WhatId IN ${l}) AND IsDeleted = false`, (r) => [r.AccountId, r.WhatId], true);
  const campaigns = keysOf(state, "Campaign").map((k) => checkId(state.ids[k], "Campaign"));
  check(campaigns, "Campaign", (l) => `SELECT Id, CampaignId FROM CampaignMember WHERE CampaignId IN ${l}`, (r) => [r.CampaignId]);
  return held;
}

export function wipe(sf: Sf, dir: string, log: Log): { deleted: Record<string, number>; deactivated: number; kept: number; refusals: Refusals; calls: number } {
  const start = sf.calls;
  sf.pin();
  // loadState checks every id's shape and prefix; a bad one stops here.
  const state = loadState(dir);
  if (!state) throw new Stop(`no state in ${dir}`);
  const users = keysOf(state, "User").filter((k) => !state.inactive[k]);
  // Every user must be ours, read from the org now, before anything is deleted.
  if (users.length) assertOurUsers(sf, state, users);
  const held = heldParents(sf, state);
  const refusals: Refusals = new Map();
  const deleted: Record<string, number> = {};
  const forget = (k: string) => {
    for (const m of [state.ids, state.objects, state.walked, state.current, state.converted]) delete (m as Record<string, unknown>)[k];
  };
  try {
    for (const sobject of WIPE_ORDER) {
      const all = keysOf(state, sobject);
      const keys = all.filter((k) => !held.has(state.ids[k] as string));
      if (keys.length < all.length) refusals.set(`${sobject}: KEPT: ${all.length - keys.length} still hold records the state does not hold, which a delete would take with them`, all.length - keys.length);
      for (const batch of chunks(keys, 200)) {
        const res = sf.remove(sobject, batch.map((k) => state.ids[k] as string));
        batch.forEach((k, i) => {
          const r = res[i];
          const gone = r?.success || r?.errors.some((e) => e.statusCode === "ENTITY_IS_DELETED");
          if (gone) {
            forget(k);
            deleted[sobject] = (deleted[sobject] ?? 0) + 1;
          } else {
            for (const e of r?.errors ?? []) {
              const line = `${sobject}: ${e.statusCode ?? "ERROR"}: ${e.message ?? ""}`;
              refusals.set(line, (refusals.get(line) ?? 0) + 1);
            }
          }
        });
        saveState(dir, state);
      }
      if (all.length) log(`${sobject}: ${deleted[sobject] ?? 0} of ${all.length} deleted.`);
    }
    // Salesforce never deletes a user; ours are deactivated, which frees their licences.
    let deactivated = 0;
    for (const batch of chunks(users, 200)) {
      const res = sf.update(batch.map((k) => ({ sobject: "User", id: state.ids[k] as string, fields: { IsActive: false } })));
      batch.forEach((k, i) => {
        if (res[i]?.success) {
          state.inactive[k] = true;
          deactivated++;
        } else {
          for (const e of res[i]?.errors ?? []) refusals.set(`User: ${e.statusCode}: ${e.message}`, (refusals.get(`User: ${e.statusCode}: ${e.message}`) ?? 0) + 1);
        }
      });
      saveState(dir, state);
    }
    if (users.length) log(`User: ${deactivated} of ${users.length} deactivated.`);
    return { deleted, deactivated, kept: held.size, refusals, calls: sf.calls - start };
  } finally {
    state.calls += sf.calls - start;
    saveState(dir, state);
  }
}
