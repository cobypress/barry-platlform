// `tick`: a day of ordinary work, meant to run once a day so the history builds
// over real time. What it does is decided by the state and the date alone, is
// stored in the state before any write, and a date already ticked does nothing.
//
// Each day it makes a cohort (DECISIONS.md 885): deals, leads and cases dated
// that day, each given its days ahead when it is made (its itinerary), so every
// later tick only applies the steps that have fallen due. A deal walks one or two
// stages a day and closes three to six days after it was made, won or lost by a
// rate that differs by its path and its owner; a lead is worked and converted or
// closed, and a converted lead's deal is walked and closed the same way; a case
// is worked and closed, some escalated and sent back, some reopened. The first
// seed's open deals are closed down over the first ticks, so no stage is left
// holding open deals from the seed.

import { buildPlan, seeded, SEED, type Ref } from "./plan.ts";
import { openState, Stop, type Log, type Refusals } from "./seed.ts";
import { keysOf, saveState, type Itinerary, type State, type Step, type TickCreate, type TickPlan } from "./state.ts";
import type { OrgModel } from "./org-model.ts";
import { SfCallError, type Sf } from "./sf.ts";
import { checkId, inList } from "./ids.ts";

const hash = (s: string): number => [...s].reduce((h, ch) => (Math.imul(h, 31) + ch.charCodeAt(0)) | 0, 7);
const pad = (n: number): string => String(n).padStart(2, "0");
const DAY = 86_400_000;
export const dayPlus = (day: string, n: number): string => new Date(Date.parse(`${day}T00:00:00Z`) + n * DAY).toISOString().slice(0, 10);
const chunks = <T>(xs: T[], n: number): T[][] => Array.from({ length: Math.ceil(xs.length / n) }, (_, i) => xs.slice(i * n, i * n + n));

/** A day's cohort. */
export const COHORT = { opportunities: 40, leads: 30, cases: 20 };
/** The API calls one tick may make; the simulation checks every day stays under it. */
export const CALL_LIMIT = 600;
/** The open stage (index) the skipping path leaves out, and the stage the sent-back path returns from. */
export const SKIPPED_STAGE = 2;
export const SENT_BACK_FROM = 4;
/**
 * Win chance by path, so the path insights have a gap to find: deals that skip
 * a stage or are sent back are won less often than deals that go straight.
 */
export const PATH_WIN: Record<string, number> = { straight: 0.65, skipped: 0.08, back: 0.25, late: 0.5 };
/** Added to the win chance by rep (user-01 to user-10): the first reps win more, the last fewer. */
export const OWNER_LIFT = [0.15, 0.15, 0.1, 0.05, 0, 0, -0.05, -0.1, -0.15, -0.15];
/** Added for a converted lead's deal by the lead source's place in the org's list, so sources differ. */
export const SOURCE_LIFT = [0.2, 0, 0.05, -0.25, -0.05];
/** Days from making to closing, weighted: most close in three or four. */
const CLOSE_DAYS: [number, number][] = [[3, 0.5], [4, 0.38], [5, 0.08], [6, 0.04]];

const draw = (r: () => number, table: [number, number][]): number => {
  let x = r();
  for (const [v, w] of table) if ((x -= w) < 0) return v;
  return (table.at(-1) as [number, number])[0];
};
const int = (lo: number, hi: number, r: () => number): number => lo + Math.floor(r() * (hi - lo + 1));
const pick = <T>(xs: T[], r: () => number): T => xs[Math.floor(r() * xs.length)] as T;
const clamp = (p: number): number => Math.min(0.95, Math.max(0.03, p));

/** The open-stage indexes a deal passes through, from where it starts to where it stops. */
export function dealPath(kind: string, start: number, won: boolean, S: number, r: () => number): number[] {
  const stop = won ? S - 1 : int(Math.min(S - 1, Math.max(start + 1, kind === "back" ? SENT_BACK_FROM : SKIPPED_STAGE + 1)), S - 1, r);
  const straight = Array.from({ length: stop - start + 1 }, (_, i) => start + i);
  if (kind === "skipped" && start < SKIPPED_STAGE && stop > SKIPPED_STAGE) return straight.filter((s) => s !== SKIPPED_STAGE);
  if (kind === "back" && start < SENT_BACK_FROM && stop >= SENT_BACK_FROM) {
    const at = straight.indexOf(SENT_BACK_FROM);
    return [...straight.slice(0, at + 1), SENT_BACK_FROM - 1, ...straight.slice(at)];
  }
  return straight;
}

/**
 * The steps that walk a deal along `path` (its first stage is where it is now)
 * and close it on day `closeIn` after `from`: at most two stages a day, spread
 * from day `first` on, the close on the last day.
 */
function walkSteps(model: OrgModel, path: number[], won: boolean, from: string, first: number, closeIn: number): Step[] {
  const moves = path.slice(1);
  const days = closeIn - first + 1;
  const steps: Step[] = moves.map((s, i) => ({ on: dayPlus(from, first + Math.floor((i * days) / moves.length)), field: "StageName", value: model.stages.open[s] as string }));
  const on = dayPlus(from, closeIn);
  steps.push({ on, field: "StageName", value: won ? model.stages.won : model.stages.lost, extra: { CloseDate: on } });
  return steps;
}

/** A new deal's kind, start, outcome and steps. */
function newDeal(model: OrgModel, r: () => number, made: string, lift: number): { start: number; steps: Step[]; kind: string } {
  const S = model.stages.open.length;
  const x = r();
  const kind = x < 0.45 ? "straight" : x < 0.8 ? "skipped" : x < 0.92 ? "back" : "late";
  const start = kind === "late" ? int(2, Math.min(5, S - 2), r) : 0;
  const won = r() < clamp((PATH_WIN[kind] as number) + lift);
  const path = dealPath(kind, start, won, S, r);
  const closeIn = Math.max(draw(r, CLOSE_DAYS), Math.ceil((path.length - 1) / 2));
  return { start, kind, steps: walkSteps(model, path, won, made, 1, closeIn) };
}

const OPEN_STAGE = (model: OrgModel, value: string | undefined): boolean => model.stages.open.includes(value ?? "");

export function planTick(state: State, model: OrgModel, date: string): { plan: TickPlan; itineraries: Record<string, Itinerary> } {
  const r = seeded(SEED ^ hash(date));
  const S = model.stages.open.length;
  const seedPlan = buildPlan(state.anchor, S);
  const seedOwner = new Map(seedPlan.records.filter((p) => p.fields.OwnerId).map((p) => [p.key, (p.fields.OwnerId as Ref).ref]));
  const reps = seedPlan.records.filter((p) => p.sobject === "User").map((p) => p.key).slice(0, 10);
  const support = seedPlan.records.filter((p) => p.sobject === "User").map((p) => p.key).slice(10);
  const liftOf = (userKey: string | undefined): number => OWNER_LIFT[reps.indexOf(userKey ?? "")] ?? 0;
  const userKeyOf = new Map(Object.entries(state.ids).filter(([k]) => state.objects[k] === "User").map(([k, id]) => [id, k]));
  const itineraries: Record<string, Itinerary> = {};
  const updates: TickPlan["updates"] = [];
  const has = (k: string) => state.itinerary?.[k] !== undefined;

  // The first seed's open deals, and the deals its converted leads made, close over the first ticks.
  for (const key of keysOf(state, "Opportunity").filter((k) => !has(k) && OPEN_STAGE(model, state.current[k]))) {
    const at = model.stages.open.indexOf(state.current[key] as string);
    const owner = seedOwner.get(key) ?? seedOwner.get(key.split("/")[0] as string);
    const won = r() < clamp(0.45 + liftOf(owner));
    const top = Math.min(S - 1, at + int(0, 2, r));
    const path = won ? Array.from({ length: S - at }, (_, i) => at + i) : Array.from({ length: top - at + 1 }, (_, i) => at + i);
    const closeIn = Math.max(int(0, 2, r), Math.ceil((path.length - 1) / 2) - 1);
    itineraries[key] = { sobject: "Opportunity", steps: walkSteps(model, path, won, date, 0, closeIn), next: 0 };
  }

  // The first seed's leads and cases change now and then, as before.
  for (const key of keysOf(state, "Lead").filter((k) => !state.converted[k] && !has(k))) {
    const x = r();
    const now = state.current[key] ?? model.lead.open;
    if (now === model.lead.open && x < 0.08) updates.push({ key, sobject: "Lead", field: "Status", value: model.lead.working });
    else if (now === model.lead.working && x < 0.04) updates.push({ key, sobject: "Lead", field: "Status", value: model.lead.unqualified });
  }
  for (const key of keysOf(state, "Case").filter((k) => !has(k))) {
    const x = r();
    const now = state.current[key] ?? model.case.new;
    if (now === model.case.new && x < 0.12) updates.push({ key, sobject: "Case", field: "Status", value: model.case.working });
    else if (now === model.case.working && x < 0.08) updates.push({ key, sobject: "Case", field: "Status", value: model.case.closed });
    else if (now === model.case.working && x < 0.1) updates.push({ key, sobject: "Case", field: "Status", value: model.case.escalated });
    else if (now === model.case.escalated && x < 0.1) updates.push({ key, sobject: "Case", field: "Status", value: model.case.working });
  }

  // Today's cohort.
  const creates: TickCreate[] = [];
  const accounts = seedPlan.records.filter((p) => p.sobject === "Account" && state.ids[p.key]).map((p) => p.key);
  const contacts = seedPlan.records.filter((p) => p.sobject === "Contact" && state.ids[p.key]);
  const sources = model.picks["Opportunity.LeadSource"] ?? [];
  const leadSources = model.picks["Lead.LeadSource"] ?? [];
  const types = model.picks["Opportunity.Type"] ?? [];
  const id = (k: string) => state.ids[k] as string;
  for (let i = 0; i < COHORT.opportunities && accounts.length; i++) {
    const owner = pick(reps, r);
    const deal = newDeal(model, r, date, liftOf(owner));
    creates.push({
      key: `tick-${date}-opp-${pad(i + 1)}`,
      sobject: "Opportunity",
      fields: { Name: `Cohort ${date} ${pad(i + 1)}`, AccountId: id(pick(accounts, r)), OwnerId: id(owner), StageName: model.stages.open[deal.start], CloseDate: dayPlus(date, 30), Amount: int(5, 150, r) * 1000, ...(sources.length ? { LeadSource: pick(sources, r) } : {}), ...(types.length ? { Type: pick(types, r) } : {}), NextStep: "Agree next meeting" },
      steps: deal.steps,
    });
  }
  for (let i = 0; i < COHORT.leads; i++) {
    const owner = pick(reps, r);
    const s = int(0, Math.max(0, leadSources.length - 1), r);
    const steps: Step[] = [];
    let deal: Step[] | undefined;
    const x = r();
    if (x < 0.9) steps.push({ on: dayPlus(date, 1), field: "Status", value: model.lead.working });
    const fate = r();
    if (x < 0.9 && fate < 0.5) {
      const convertOn = dayPlus(date, int(1, 2, r));
      steps.push({ on: convertOn, field: "convert", value: id(pick(accounts, r)) });
      const kind = r() < 0.7 ? "straight" : "skipped";
      const won = r() < clamp((PATH_WIN[kind] as number) + liftOf(owner) + (SOURCE_LIFT[s] ?? 0));
      const path = dealPath(kind, 0, won, S, r);
      deal = walkSteps(model, path, won, convertOn, 1, Math.max(draw(r, CLOSE_DAYS), Math.ceil((path.length - 1) / 2)));
    } else if (fate < 0.85) steps.push({ on: dayPlus(date, int(2, 4, r)), field: "Status", value: model.lead.unqualified });
    const first = pick(["Ada", "Bram", "Cleo", "Dara", "Eben", "Faye", "Gus", "Hana", "Ivo", "Jada"], r);
    const last = pick(["Fernleigh", "Gorsedale", "Hazelbank", "Ivybridge-Lowe", "Kilnworth", "Larkmoor"], r);
    creates.push({
      key: `tick-${date}-lead-${pad(i + 1)}`,
      sobject: "Lead",
      fields: { FirstName: first, LastName: last, Company: `${last} ${pick(["Freight", "Dairy", "Labs", "Foods"], r)}`, Email: `${first}.${last}.${date}.${pad(i + 1)}`.toLowerCase().replace(/[^a-z0-9.]/g, "") + "@example.com", Status: model.lead.open, OwnerId: id(owner), ...(leadSources.length ? { LeadSource: leadSources[s] } : {}) },
      steps,
      deal,
    });
  }
  for (let i = 0; i < COHORT.cases && contacts.length; i++) {
    const owner = r() < 0.7 ? pick(support, r) : pick(reps, r);
    const contact = pick(contacts, r);
    const c = model.case;
    const x = r();
    const d = (n: number) => dayPlus(date, n);
    const close = int(1, 4, r);
    const path: [number, string][] =
      x < 0.1 ? [[1, c.closed]]
      : x < 0.25 ? [[1, c.working], [2, c.escalated], [3, c.working], [int(3, 5, r), c.closed]]
      : x < 0.35 ? [[1, c.working], [2, c.closed], [3, c.working], [int(4, 5, r), c.closed]]
      : x < 0.9 ? [[1, c.working], [close, c.closed]]
      // A few take longer, but every case closes: a case path period with more than 5% still open isn't read.
      : [[1, c.working], [int(6, 10, r), c.closed]];
    creates.push({
      key: `tick-${date}-case-${pad(i + 1)}`,
      sobject: "Case",
      fields: { Subject: pick(["Invoice query", "Delivery late", "Portal access", "Change of address", "Product fault"], r), ContactId: id(contact.key), AccountId: id((contact.fields.AccountId as Ref).ref), Status: c.new, Origin: pick(model.picks["Case.Origin"] ?? ["Email"], r), Priority: pick(model.picks["Case.Priority"] ?? ["Medium"], r), OwnerId: id(owner) },
      steps: path.map(([n, value]) => ({ on: d(n), field: "Status", value })),
    });
  }

  // New activity today, on open deals and open cases, owned by the record's owner.
  const ownerOf = (k: string): string | undefined => state.owners?.[k] ?? (seedOwner.get(k) ? id(seedOwner.get(k) as string) : undefined);
  const targets = [...keysOf(state, "Opportunity").filter((k) => OPEN_STAGE(model, state.current[k])), ...keysOf(state, "Case").filter((k) => state.current[k] !== model.case.closed)].filter((k) => ownerOf(k) && userKeyOf.has(ownerOf(k) as string));
  if (targets.length) {
    for (let i = 0; i < 12; i++) {
      const what = pick(targets, r);
      creates.push({ key: `tick-${date}-task-${pad(i + 1)}`, sobject: "Task", fields: { Subject: ["Call", "Email", "Follow up"][i % 3], ActivityDate: date, Status: model.task.closed, WhatId: id(what), OwnerId: ownerOf(what) } });
    }
    for (let i = 0; i < 4; i++) {
      const what = pick(targets, r);
      creates.push({ key: `tick-${date}-evt-${pad(i + 1)}`, sobject: "Event", fields: { Subject: "Meeting", StartDateTime: `${date}T${pad(9 + i * 2)}:00:00.000Z`, DurationInMinutes: 30, WhatId: id(what), OwnerId: ownerOf(what) } });
    }
  }
  return { plan: { updates, creates }, itineraries };
}

/**
 * The first seed did not record the stage of deals it inserted at their stage, or
 * of the deals its lead conversions made. Read once from the org before the
 * first plan, so every open deal can be closed down.
 */
function readUnknownStages(sf: Sf, state: State, dir: string): void {
  const unknown = keysOf(state, "Opportunity").filter((k) => state.current[k] === undefined);
  for (const batch of chunks(unknown, 200)) {
    const rows = sf.query(`SELECT Id, StageName FROM Opportunity WHERE Id IN ${inList(batch.map((k) => state.ids[k] as string), "Opportunity")}`);
    const byId = new Map(rows.map((row) => [String(row.Id), String(row.StageName)]));
    for (const k of batch) {
      const stage = byId.get(state.ids[k] as string);
      if (stage) state.current[k] = stage;
    }
  }
  if (unknown.length) saveState(dir, state);
}

export type TickResult = { updates: number; creates: number; converted: number; refusals: Refusals; calls: number };

export function tick(sf: Sf, dir: string, date: string, log: Log): TickResult {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) throw new Stop("--date must be YYYY-MM-DD");
  sf.pin();
  const start = sf.calls;
  const { state, model } = openState(sf, dir, date, log);
  if (!keysOf(state, "Opportunity").length) throw new Stop("nothing has been seeded yet");
  const refusals: Refusals = new Map();
  const note = (sobject: string, errors: { statusCode?: string; message?: string }[]) => {
    for (const e of errors) {
      const line = `${sobject}: ${e.statusCode ?? "ERROR"}: ${e.message ?? ""}`;
      refusals.set(line, (refusals.get(line) ?? 0) + 1);
    }
  };
  if (state.ticks[date]?.done) {
    log(`${date} has already been ticked; nothing to do.`);
    return { updates: 0, creates: 0, converted: 0, refusals, calls: sf.calls - start };
  }
  if (!state.ticks[date]?.plan) {
    readUnknownStages(sf, state, dir);
    const { plan, itineraries } = planTick(state, model, date);
    // The plan and the closing-down of earlier deals are saved together, before any write.
    state.itinerary = { ...(state.itinerary ?? {}), ...itineraries };
    state.ticks[date] = { plan, done: false };
    saveState(dir, state);
  }
  const plan = state.ticks[date]?.plan as TickPlan;
  let updates = 0;
  let creates = 0;
  let converted = 0;
  try {
    // The first seed's single changes. One already applied (the field holds the value) is not sent again.
    const due = plan.updates.filter((u) => state.current[u.key] !== u.value && state.ids[u.key]);
    for (const batch of chunks(due, 200)) {
      const res = sf.update(batch.map((u) => ({ sobject: u.sobject, id: state.ids[u.key] as string, fields: { [u.field]: u.value, ...(u.extra ?? {}) } })));
      batch.forEach((u, j) => {
        if (res[j]?.success) {
          state.current[u.key] = u.value;
          updates++;
        } else note(u.sobject, res[j]?.errors ?? []);
      });
      saveState(dir, state);
    }

    creates += createAll(sf, dir, state, plan.creates.filter((c) => !["Task", "Event"].includes(c.sobject)), note);

    // Each record's due steps, one per record per call, so each is its own history row.
    const stuck = new Set<string>();
    for (;;) {
      const it = state.itinerary ?? {};
      const ready = Object.entries(it).filter(([k, x]) => !stuck.has(k) && state.ids[k] && x.next < x.steps.length && (x.steps[x.next] as Step).on <= date);
      const moves = ready.filter(([, x]) => (x.steps[x.next] as Step).field !== "convert");
      if (moves.length) {
        for (const sobject of ["Opportunity", "Lead", "Case"]) {
          for (const batch of chunks(moves.filter(([, x]) => x.sobject === sobject), 200)) {
            const res = sf.update(batch.map(([k, x]) => {
              const s = x.steps[x.next] as Step;
              return { sobject, id: state.ids[k] as string, fields: { [s.field]: s.value, ...(s.extra ?? {}) } };
            }));
            batch.forEach(([k, x], j) => {
              if (res[j]?.success) {
                state.current[k] = (x.steps[x.next] as Step).value;
                x.next++;
                updates++;
              } else {
                stuck.add(k);
                note(sobject, res[j]?.errors ?? []);
              }
            });
            saveState(dir, state);
          }
        }
        continue;
      }
      const converts = ready.filter(([, x]) => (x.steps[x.next] as Step).field === "convert");
      if (!converts.length) break;
      const got = convertDue(sf, dir, state, model, converts.map(([k]) => k), date, note);
      converted += got.size;
      for (const [k] of converts) if (!got.has(k)) stuck.add(k);
    }

    creates += createAll(sf, dir, state, plan.creates.filter((c) => ["Task", "Event"].includes(c.sobject)), note);
    state.ticks[date] = { done: true, did: { updates, creates, converted } };
    log(`${date}: ${updates} stage and status changes, ${creates} records made, ${converted} leads converted.`);
    return { updates, creates, converted, refusals, calls: sf.calls - start };
  } finally {
    state.calls += sf.calls - start;
    saveState(dir, state);
  }
}

/** Creates what the state does not yet hold, by object, with the same in-flight guard as `seed`. */
function createAll(sf: Sf, dir: string, state: State, all: TickCreate[], note: (sobject: string, errors: { statusCode?: string; message?: string }[]) => void): number {
  let made = 0;
  for (const sobject of ["Opportunity", "Lead", "Case", "Task", "Event"]) {
    for (const todo of chunks(all.filter((c) => c.sobject === sobject && !state.ids[c.key]), 200)) {
      state.inFlight = { sobject, keys: todo.map((c) => c.key) };
      saveState(dir, state);
      let res;
      try {
        res = sf.create(todo.map((c) => ({ sobject, fields: c.fields })));
      } catch (e) {
        if (!(e instanceof SfCallError && /no answer/.test(e.message))) {
          state.inFlight = undefined;
          saveState(dir, state);
        }
        throw e;
      }
      todo.forEach((c, j) => {
        const r = res[j];
        if (r?.success && r.id) {
          state.ids[c.key] = r.id;
          state.objects[c.key] = sobject;
          if (typeof c.fields.OwnerId === "string") (state.owners ??= {})[c.key] = c.fields.OwnerId;
          const walked = sobject === "Opportunity" ? "StageName" : sobject === "Lead" || sobject === "Case" ? "Status" : null;
          if (walked) state.current[c.key] = String(c.fields[walked]);
          if (c.steps) (state.itinerary ??= {})[c.key] = { sobject, steps: c.steps, next: 0, ...(c.deal ? { deal: c.deal } : {}) };
          made++;
        } else note(sobject, r?.errors ?? []);
      });
      state.inFlight = undefined;
      saveState(dir, state);
    }
  }
  return made;
}

/**
 * Converts the leads whose next step is a conversion, into the existing account
 * the step names, each with a deal; the deal then follows the lead's planned
 * `deal` steps. Already converted leads are found by a read first, so a resumed
 * tick converts nothing twice.
 */
function convertDue(sf: Sf, dir: string, state: State, model: OrgModel, keys: string[], date: string, note: (sobject: string, errors: { statusCode?: string; message?: string }[]) => void): Set<string> {
  const done = new Set<string>();
  const it = state.itinerary as Record<string, Itinerary>;
  const read = (ks: string[]) => sf.query(`SELECT Id, IsConverted, ConvertedContactId, ConvertedOpportunityId FROM Lead WHERE Id IN ${inList(ks.map((k) => state.ids[k] as string), "Lead")}`);
  const record = (ks: string[], rows: Record<string, unknown>[]) => {
    const byId = new Map(rows.map((row) => [String(row.Id), row]));
    const deals: string[] = [];
    for (const k of ks) {
      const row = byId.get(state.ids[k] as string);
      if (!row?.IsConverted || done.has(k)) continue;
      done.add(k);
      state.converted[k] = true;
      state.current[k] = model.lead.converted;
      const x = it[k] as Itinerary;
      x.next++;
      for (const [suffix, sobject, id] of [["contact", "Contact", row.ConvertedContactId], ["opportunity", "Opportunity", row.ConvertedOpportunityId]] as const) {
        if (!id) continue;
        state.ids[`${k}/${suffix}`] = checkId(String(id), sobject);
        state.objects[`${k}/${suffix}`] = sobject;
      }
      if (row.ConvertedOpportunityId) {
        const deal = `${k}/opportunity`;
        deals.push(deal);
        if (state.owners?.[k]) state.owners[deal] = state.owners[k] as string;
        if (x.deal) it[deal] = { sobject: "Opportunity", steps: x.deal, next: 0 };
      }
    }
    // The stage a conversion puts its deal in is the org's choice: read, not assumed.
    if (deals.length) for (const row of sf.query(`SELECT Id, StageName FROM Opportunity WHERE Id IN ${inList(deals.map((d) => state.ids[d] as string), "Opportunity")}`)) {
      const deal = deals.find((d) => state.ids[d] === row.Id);
      if (deal) state.current[deal] = String(row.StageName);
    }
    saveState(dir, state);
  };
  for (const batch of chunks(keys, 100)) {
    record(batch, read(batch));
    const left = batch.filter((k) => !done.has(k));
    if (!left.length) continue;
    const lines = left.map((k) => {
      const x = it[k] as Itinerary;
      const account = checkId((x.steps[x.next] as Step).value, "Account");
      return `lc = new Database.LeadConvert(); lc.setLeadId('${checkId(state.ids[k], "Lead")}'); lc.setConvertedStatus(status); lc.setDoNotCreateOpportunity(false); lc.setAccountId('${account}'); cs.add(lc);`;
    });
    const status = model.lead.converted.replace(/\\/g, "\\\\").replace(/'/g, "\\'");
    const code = [`String status = '${status}';`, "List<Database.LeadConvert> cs = new List<Database.LeadConvert>();", "Database.LeadConvert lc;", ...lines, "for (Database.LeadConvertResult r : Database.convertLead(cs, false)) { if (!r.isSuccess()) { for (Database.Error e : r.getErrors()) System.debug(LoggingLevel.ERROR, 'SEEDORG ' + e.getStatusCode() + ': ' + e.getMessage()); } }"].join("\n");
    const res = sf.apex(code);
    if (!res.success) note("Lead conversion", [{ statusCode: res.compiled ? "APEX_EXCEPTION" : "APEX_COMPILE", message: res.exceptionMessage ?? res.compileProblem ?? "" }]);
    const said = [...(res.logs ?? "").matchAll(/SEEDORG ([A-Z_]+): ([^\n|]*)/g)].map((m) => ({ statusCode: m[1], message: (m[2] ?? "").trim() }));
    const before = done.size;
    record(left, read(left));
    const got = done.size - before;
    if (got < left.length) note("Lead conversion", said.length ? said : Array.from({ length: left.length - got }, () => ({ statusCode: "NOT_CONVERTED", message: `the lead was not converted on ${date} and the org gave no reason` })));
  }
  return done;
}
