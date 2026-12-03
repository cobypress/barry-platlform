// `tick`: a day of ordinary work, meant to run once a day so the history builds
// over real time. What it does is decided by the state and the date alone, is
// stored in the state before any write, and a date already ticked does nothing.

import { buildPlan, seeded, SEED, type Ref } from "./plan.ts";
import { openState, Stop, type Log, type Refusals } from "./seed.ts";
import { keysOf, saveState, type State, type TickPlan } from "./state.ts";
import type { OrgModel } from "./org-model.ts";
import { SfCallError, type Sf } from "./sf.ts";

const hash = (s: string): number => [...s].reduce((h, ch) => (Math.imul(h, 31) + ch.charCodeAt(0)) | 0, 7);
const pad = (n: number): string => String(n).padStart(2, "0");

export function planTick(state: State, model: OrgModel, date: string): TickPlan {
  const r = seeded(SEED ^ hash(date));
  const plan = buildPlan(state.anchor, model.stages.open.length);
  const owner = new Map(plan.records.filter((p) => p.fields.OwnerId).map((p) => [p.key, state.ids[(p.fields.OwnerId as Ref).ref]]));
  const updates: TickPlan["updates"] = [];
  const open = model.stages.open;

  const openOpps = keysOf(state, "Opportunity").filter((k) => open.includes(state.current[k] ?? ""));
  for (const key of openOpps) {
    const x = r();
    const at = open.indexOf(state.current[key] as string);
    if (x < 0.02) updates.push({ key, sobject: "Opportunity", field: "StageName", value: model.stages.won, extra: { CloseDate: date } });
    else if (x < 0.04) updates.push({ key, sobject: "Opportunity", field: "StageName", value: model.stages.lost, extra: { CloseDate: date } });
    else if (x < 0.1) {
      const last = at === open.length - 1;
      updates.push({ key, sobject: "Opportunity", field: "StageName", value: last ? model.stages.won : (open[at + 1] as string), extra: last ? { CloseDate: date } : undefined });
    }
  }
  for (const key of keysOf(state, "Lead").filter((k) => !state.converted[k])) {
    const x = r();
    const now = state.current[key] ?? model.lead.open;
    if (now === model.lead.open && x < 0.08) updates.push({ key, sobject: "Lead", field: "Status", value: model.lead.working });
    else if (now === model.lead.working && x < 0.04) updates.push({ key, sobject: "Lead", field: "Status", value: model.lead.unqualified });
  }
  for (const key of keysOf(state, "Case")) {
    const x = r();
    const now = state.current[key] ?? model.case.new;
    if (now === model.case.new && x < 0.12) updates.push({ key, sobject: "Case", field: "Status", value: model.case.working });
    else if (now === model.case.working && x < 0.08) updates.push({ key, sobject: "Case", field: "Status", value: model.case.closed });
    else if (now === model.case.working && x < 0.1) updates.push({ key, sobject: "Case", field: "Status", value: model.case.escalated });
    else if (now === model.case.escalated && x < 0.1) updates.push({ key, sobject: "Case", field: "Status", value: model.case.working });
  }

  // New activity today, on open deals and open cases, owned by the record's owner.
  const targets = [...openOpps, ...keysOf(state, "Case").filter((k) => state.current[k] !== model.case.closed)].filter((k) => owner.get(k));
  const creates: TickPlan["creates"] = [];
  if (targets.length) {
    for (let i = 0; i < 12; i++) {
      const what = targets[Math.floor(r() * targets.length)] as string;
      creates.push({ key: `tick-${date}-task-${pad(i + 1)}`, sobject: "Task", fields: { Subject: ["Call", "Email", "Follow up"][i % 3], ActivityDate: date, Status: model.task.closed, WhatId: state.ids[what], OwnerId: owner.get(what) } });
    }
    for (let i = 0; i < 4; i++) {
      const what = targets[Math.floor(r() * targets.length)] as string;
      creates.push({ key: `tick-${date}-evt-${pad(i + 1)}`, sobject: "Event", fields: { Subject: "Meeting", StartDateTime: `${date}T${pad(9 + i * 2)}:00:00.000Z`, DurationInMinutes: 30, WhatId: state.ids[what], OwnerId: owner.get(what) } });
    }
  }
  return { updates, creates };
}

export function tick(sf: Sf, dir: string, date: string, log: Log): { updates: number; creates: number; refusals: Refusals; calls: number } {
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
    return { updates: 0, creates: 0, refusals, calls: sf.calls - start };
  }
  if (!state.ticks[date]) {
    state.ticks[date] = { plan: planTick(state, model, date), done: false };
    saveState(dir, state);
  }
  const plan = (state.ticks[date] as { plan: TickPlan }).plan;
  let updates = 0;
  let creates = 0;
  try {
    // An update already applied (the field already holds the value) is not sent again.
    const due = plan.updates.filter((u) => state.current[u.key] !== u.value && state.ids[u.key]);
    for (let i = 0; i < due.length; i += 200) {
      const batch = due.slice(i, i + 200);
      const res = sf.update(batch.map((u) => ({ sobject: u.sobject, id: state.ids[u.key] as string, fields: { [u.field]: u.value, ...(u.extra ?? {}) } })));
      batch.forEach((u, j) => {
        if (res[j]?.success) {
          state.current[u.key] = u.value;
          updates++;
        } else note(u.sobject, res[j]?.errors ?? []);
      });
      saveState(dir, state);
    }
    for (const sobject of ["Task", "Event"]) {
      const todo = plan.creates.filter((c) => c.sobject === sobject && !state.ids[c.key]);
      if (!todo.length) continue;
      state.inFlight = { sobject, keys: todo.map((c) => c.key) };
      saveState(dir, state);
      let res;
      try {
        res = sf.create(todo.map((c) => ({ sobject, fields: c.fields })));
      } catch (e) {
        if (!(e instanceof SfCallError && /no answer/.test(e.message))) state.inFlight = undefined;
        throw e;
      }
      todo.forEach((c, j) => {
        const r = res[j];
        if (r?.success && r.id) {
          state.ids[c.key] = r.id;
          state.objects[c.key] = sobject;
          creates++;
        } else note(sobject, r?.errors ?? []);
      });
      state.inFlight = undefined;
      saveState(dir, state);
    }
    state.ticks[date] = { plan, done: true };
    log(`${date}: ${updates} updates, ${creates} new activities.`);
    return { updates, creates, refusals, calls: sf.calls - start };
  } finally {
    state.calls += sf.calls - start;
    saveState(dir, state);
  }
}
