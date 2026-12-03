// What the tool has made, by our own key, kept in a folder outside the repo: a
// worktree is deleted after merge and the state must outlive it. `wipe` deletes
// only ids recorded here.

import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join, relative, resolve, isAbsolute } from "node:path";
import { PINNED_ORG_ID } from "./pin.ts";
import { checkId } from "./ids.ts";
import type { OrgModel } from "./org-model.ts";

export type TickUpdate = { key: string; sobject: string; field: string; value: string; extra?: Record<string, unknown> };
/** One planned change to a record on a day: a field set to a value, or (`field` "convert") a lead converted. */
export type Step = { on: string; field: string; value: string; extra?: Record<string, unknown> };
/** A record's planned days (DECISIONS.md 885): `next` is the first step not yet applied; `deal` is what a converted lead's deal then does. */
export type Itinerary = { sobject: string; steps: Step[]; next: number; deal?: Step[] };
export type TickCreate = { key: string; sobject: string; fields: Record<string, unknown>; steps?: Step[]; deal?: Step[] };
/** `updates` are the first seed's leads' and cases' single changes; everything else a tick does is in the itineraries. */
export type TickPlan = { updates: TickUpdate[]; creates: TickCreate[]; itineraries?: Record<string, Itinerary> };

export type State = {
  version: 1;
  orgId: string;
  /** The day dates in the plan count from, fixed at the first seed. */
  anchor: string;
  model?: OrgModel;
  /** Our key to the Salesforce id. */
  ids: Record<string, string>;
  /** Our key to its object name. */
  objects: Record<string, string>;
  /** Walk steps applied after the insert. */
  walked: Record<string, number>;
  /** The current value of the walked field (stage or status), as the org names it. */
  current: Record<string, string>;
  /** Leads converted by us. */
  converted: Record<string, true>;
  /** Users deactivated by `wipe`. */
  inactive: Record<string, true>;
  /** Keys sent in a create whose answer never came back. */
  inFlight?: { sobject: string; keys: string[] };
  /** A finished tick keeps only what it did, so the file stays small over months of days. */
  ticks: Record<string, { plan?: TickPlan; done: boolean; did?: Record<string, number> }>;
  calls: number;
  /** Added by DECISIONS.md 885, so a state written before it loads unchanged. */
  itinerary?: Record<string, Itinerary>;
  /** The owner of each record a tick made, for the day's activities. */
  owners?: Record<string, string>;
  /** Campaigns whose actual cost `seed` has set. */
  costed?: Record<string, true>;
  /** When `setup` switched on Lead Status history, and what it deployed. */
  setup?: { leadStatusHistory: string };
};

/** The folder must be outside the repo that holds this tool. */
export function stateDir(dir: unknown): string {
  if (typeof dir !== "string" || !dir.trim()) throw new Error("--state <dir> is required (a folder outside the repo, so the state outlives a worktree)");
  const abs = resolve(dir);
  const repo = resolve(import.meta.dirname, "..", "..", "..");
  const rel = relative(repo, abs);
  if (rel === "" || (!rel.startsWith("..") && !isAbsolute(rel))) throw new Error(`--state must be outside the repo (${repo})`);
  return abs;
}

const file = (dir: string): string => join(dir, "state.json");

export function loadState(dir: string): State | undefined {
  if (!existsSync(file(dir))) return undefined;
  const s = JSON.parse(readFileSync(file(dir), "utf8")) as State;
  if (s.orgId !== PINNED_ORG_ID) throw new Error(`the state in ${dir} belongs to org ${s.orgId}, not the pinned org`);
  // Every id must be a Salesforce id with its own object's prefix before any of them is used.
  for (const [key, id] of Object.entries(s.ids ?? {})) checkId(id, s.objects?.[key] ?? "unknown object");
  return s;
}

export function newState(anchor: string): State {
  return { version: 1, orgId: PINNED_ORG_ID, anchor, ids: {}, objects: {}, walked: {}, current: {}, converted: {}, inactive: {}, ticks: {}, calls: 0 };
}

/** Written to a temporary file and renamed, so a crash never leaves half a file. */
export function saveState(dir: string, s: State): void {
  mkdirSync(dir, { recursive: true });
  const tmp = `${file(dir)}.tmp`;
  writeFileSync(tmp, JSON.stringify(s, null, 1));
  renameSync(tmp, file(dir));
}

export function keysOf(s: State, sobject: string): string[] {
  return Object.keys(s.ids)
    .filter((k) => s.objects[k] === sobject)
    .sort();
}
