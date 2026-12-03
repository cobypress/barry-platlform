// `status` reads counts back from the org and the state and says where they
// differ. `wipe` deletes only ids in the state, never the result of a query.

import { CREATE_ORDER, Stop, type Log, type Refusals } from "./seed.ts";
import { keysOf, loadState, saveState, type State } from "./state.ts";
import type { Sf } from "./sf.ts";

const inList = (ids: string[]) => `('${ids.join("','")}')`;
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
  sf.pin();
  const start = sf.calls;
  const state = loadState(dir);
  if (!state) throw new Stop(`no state in ${dir}`);
  const objects: StatusReport["objects"] = [];
  const differences: string[] = [];
  for (const sobject of CREATE_ORDER) {
    const keys = ours(state, sobject);
    const org = sf.count(`SELECT COUNT() FROM ${sobject}${sobject === "User" ? " WHERE UserType = 'Standard' AND IsActive = true" : ""}`);
    let found = 0;
    for (const batch of chunks(keys.map((k) => state.ids[k] as string), 300)) found += sf.count(`SELECT COUNT() FROM ${sobject} WHERE Id IN ${inList(batch)}`);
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

/** Children first, so deleting a parent never cascades into records we did not make. */
const WIPE_ORDER = ["CampaignMember", "Task", "Event", "Case", "Opportunity", "Contact", "Lead", "Account", "Campaign"];

export function wipe(sf: Sf, dir: string, log: Log): { deleted: Record<string, number>; deactivated: number; refusals: Refusals; calls: number } {
  sf.pin();
  const start = sf.calls;
  const state = loadState(dir);
  if (!state) throw new Stop(`no state in ${dir}`);
  const refusals: Refusals = new Map();
  const deleted: Record<string, number> = {};
  const forget = (k: string) => {
    for (const m of [state.ids, state.objects, state.walked, state.current, state.converted]) delete (m as Record<string, unknown>)[k];
  };
  try {
    for (const sobject of WIPE_ORDER) {
      let keys = keysOf(state, sobject);
      if (sobject === "Account" && keys.length) {
        // An account still holding someone else's contact, deal or case would take it with it.
        const held = new Set<string>();
        for (const child of ["Contact", "Opportunity", "Case"]) {
          for (const batch of chunks(keys.map((k) => state.ids[k] as string), 300)) {
            for (const row of sf.query(`SELECT AccountId FROM ${child} WHERE AccountId IN ${inList(batch)}`)) held.add(String(row.AccountId));
          }
        }
        const kept = keys.filter((k) => held.has(state.ids[k] as string));
        if (kept.length) refusals.set(`Account: KEPT: ${kept.length} accounts still have records the state does not hold`, kept.length);
        keys = keys.filter((k) => !held.has(state.ids[k] as string));
      }
      for (const batch of chunks(keys, 200)) {
        const res = sf.remove(batch.map((k) => state.ids[k] as string));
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
      if (keys.length) log(`${sobject}: ${deleted[sobject] ?? 0} of ${keys.length} deleted.`);
    }
    // Salesforce never deletes a user; ours are deactivated, which frees their licences.
    let deactivated = 0;
    const users = keysOf(state, "User").filter((k) => !state.inactive[k]);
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
    return { deleted, deactivated, refusals, calls: sf.calls - start };
  } finally {
    state.calls += sf.calls - start;
    saveState(dir, state);
  }
}
