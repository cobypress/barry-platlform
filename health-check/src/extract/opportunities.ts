import { z } from "zod";
import { said, type Said } from "../engine/org-words.ts";
import { grouped } from "../engine/said-forms.ts";
import { printableMoney } from "../engine/money-limit.ts";
import { named } from "../engine/named.ts";
import { DEALS_UNREAD, lossFieldUnusable, tooManyUnfit } from "../salesforce/refusal-words.ts";
import { schemaExtractor } from "./configuration.ts";
import { batchRefused, daysBefore, readName, refusalReason, readSoql, soqlDate, soqlDateTime, soqlString, soqlUpTo, unavailable, upToItsSecond, type ExtractContext, type Extractor, type Sourced, type SourceInfo } from "./types.ts";

/** A stage's settings. `DefaultProbability` is null where it wasn't read, or the stage has none (DECISIONS.md 706). */
export type StageRow = { ApiName: string; MasterLabel: string; IsActive: boolean; IsClosed: boolean; IsWon: boolean; SortOrder: number; DefaultProbability: number | null };

/** The stage read, shared with the connect job's read for the calibration screen (DECISIONS.md 611). */
export const STAGES_SOQL = "SELECT ApiName, MasterLabel, IsActive, IsClosed, IsWon, SortOrder FROM OpportunityStage";
/**
 * The engine's own stage read: the same, with the probability set on each stage
 * (DECISIONS.md 706). A stage setting, no record data. The connect job keeps
 * STAGES_SOQL, so it reads nothing new.
 */
export const ENGINE_STAGES_SOQL = "SELECT ApiName, MasterLabel, IsActive, IsClosed, IsWon, SortOrder, DefaultProbability FROM OpportunityStage";
// Here, beside the one read that uses it, so it stays clear of the imports other work changes.
import { SalesforceError } from "../salesforce/client.ts";

/** How the stage read says it went without the probabilities. */
export const PROBABILITY_FIELD = "OpportunityStage.DefaultProbability";

/** Why the probabilities weren't read: the field refused as not there for the connected user, or refused for access. */
export type ProbabilityRefusal = "invalid_field" | "no_access";
/** The stage read, and when the probabilities were refused, which way. */
export type StagesRead = Sourced<StageRow[]> & { probabilityRefused?: ProbabilityRefusal };

/**
 * The class of a refusal that is about the field, from Salesforce's own error
 * code, never its words (which another part of the engine may reword). A
 * missing or hidden field is INVALID_FIELD; a refusal for access is one of the
 * access codes. Anything else, a time-out, an unknown exception or an outage
 * among them, isn't the field's doing, so the read fails as it did before the
 * field was asked for.
 */
export function probabilityRefusal(err: unknown): ProbabilityRefusal | null {
  if (!(err instanceof SalesforceError)) return null;
  if (err.code === "INVALID_FIELD") return "invalid_field";
  if (err.code === "INSUFFICIENT_ACCESS" || err.code === "INSUFFICIENT_ACCESS_OR_READONLY") return "no_access";
  return null;
}

export const stagesExtractor: Extractor<StagesRead> = {
  id: "opportunity-stages",
  // 2: the probabilities (DECISIONS.md 706), so a checkpoint from 1 is read again.
  version: 2,
  async run(ctx) {
    // Read as readSoql reads, but catching the error here, so the choice is made on its code.
    const source: SourceInfo = { kind: "soql", api: "rest", query: ENGINE_STAGES_SOQL };
    try {
      const result = await ctx.client.query<StageRow>(ENGINE_STAGES_SOQL);
      return { status: "ok", data: result.records, source, truncated: result.truncated };
    } catch (err) {
      // Only a refusal of the field is worked round: the stages are read as before without it, and only the
      // comparison that needs them goes without. Any other failure is the stage read's own, exactly as readSoql has it.
      const refused = probabilityRefusal(err);
      if (!refused) return unavailable<StageRow[]>(source, err);
      const plain = await readSoql<Omit<StageRow, "DefaultProbability">>(ctx, STAGES_SOQL);
      return plain.status === "ok" ? { ...plain, data: plain.data.map((r) => ({ ...r, DefaultProbability: null })), missingFields: [PROBABILITY_FIELD], probabilityRefused: refused } : plain;
    }
  },
};

// Every pipeline number comes from these two rows, so they're validated on the
// way in. A row in a shape we don't expect is left out and counted, and every
// figure from the deals says how many; more than BAD_ROW_SHARE of them, and the
// figures aren't measured at all rather than skewed (DECISIONS.md 702).
export const OpportunityRow = z.object({
  Id: z.string(),
  OwnerId: z.string(),
  StageName: z.string(),
  Amount: z.number().nullable(),
  CloseDate: z.string(),
  CreatedDate: z.string(),
  IsClosed: z.boolean(),
  IsWon: z.boolean(),
  LastActivityDate: z.string().nullable(),
  Type: z.string().nullable(),
  LeadSource: z.string().nullable(),
  RecordType: z.string().nullable(),
  CurrencyIsoCode: z.string().nullable(),
  LossReason: z.string().nullable(),
  AccountId: z.string().nullable().optional(),
  /** The deal's Amount was past MONEY_LIMIT, so it is read as none (DECISIONS.md 916). Absent otherwise. */
  AmountTooLarge: z.literal(true).optional(),
});
export type OpportunityRow = z.infer<typeof OpportunityRow>;

export const HistoryRow = z.object({
  Id: z.string(),
  OpportunityId: z.string(),
  StageName: z.string(),
  Amount: z.number().nullable(),
  CloseDate: z.string(),
  CreatedDate: z.string(),
  /** This entry's Amount was past MONEY_LIMIT, so it is read as none (DECISIONS.md 916). Absent otherwise. */
  AmountTooLarge: z.literal(true).optional(),
});
export type HistoryRow = z.infer<typeof HistoryRow>;

/**
 * The most rows of one read that may be left out for their shape: 1 in 100. At
 * that share, a rate over all the deals moves by about a point at most, which
 * is within what the report rounds to, and the segment minimums keep a small
 * segment from resting on what's left. More, and a segment could lose enough
 * of its deals to change a finding, so the read is not measurable (rule 5).
 */
export const BAD_ROW_SHARE = 0.01;

/** The describe's types a loss reason can be read from. */
const REASON_TYPES: ReadonlySet<string> = new Set(["string", "picklist", "multipicklist", "textarea", "combobox"]);

/** Won, lost or open, from the row as Salesforce gave it, or null where its flags can't say. */
function outcomeOf(row: unknown): "won" | "lost" | "open" | null {
  const r = row as { IsClosed?: unknown; IsWon?: unknown } | null;
  if (typeof r?.IsClosed !== "boolean" || typeof r?.IsWon !== "boolean") return null;
  return !r.IsClosed ? "open" : r.IsWon ? "won" : "lost";
}

/**
 * The fewest bad rows that can make one outcome's deals not measurable when the
 * whole read passes (DECISIONS.md 702). One or two odd rows are what any org
 * has, and in a small outcome (the synthetic org has 76 open deals) the share
 * test alone would blank every figure for a single row. Three of one outcome is
 * the least that reads as one cause hitting that outcome, such as a field only
 * lost deals fill, rather than stray rows.
 */
export const BAD_ROWS_IN_ONE_OUTCOME = 3;

type TooMany = { bad: number; total: number; what: "deals" | "won deals" | "lost deals" | "open deals" };

/**
 * More than BAD_ROW_SHARE of the deals left out overall, or, with at least
 * BAD_ROWS_IN_ONE_OUTCOME of them, among the won, the lost or the open alone
 * (DECISIONS.md 702): a fault that hits one outcome skews every rate between
 * them long before it shows in the whole. A row whose outcome can't be told
 * counts against each. The numbers are the ones that tripped, so the sentence
 * says what is true. Null when the read can be used.
 */
function tooManyLeftOut(raw: unknown[], bad: Set<number>): TooMany | null {
  if (bad.size === 0) return null;
  if (bad.size > raw.length * BAD_ROW_SHARE) return { bad: bad.size, total: raw.length, what: "deals" };
  const total = { won: 0, lost: 0, open: 0 };
  const left = { won: 0, lost: 0, open: 0 };
  const unknown = [...bad].filter((i) => outcomeOf(raw[i]) === null).length;
  raw.forEach((row, i) => {
    const outcome = outcomeOf(row);
    if (!outcome) return;
    total[outcome]++;
    if (bad.has(i)) left[outcome]++;
  });
  for (const o of ["won", "lost", "open"] as const) {
    const n = left[o] + unknown;
    const of = total[o] + unknown;
    if (n >= BAD_ROWS_IN_ONE_OUTCOME && n > of * BAD_ROW_SHARE) return { bad: n, total: of, what: `${o} deals` };
  }
  return null;
}

/** Rows that fit the schema, and how many didn't. */
function rowsThatFit<T>(raw: unknown[], parse: (row: any) => { success: true; data: T } | { success: false }): { rows: T[]; bad: Set<number> } {
  const rows: T[] = [];
  const bad = new Set<number>();
  raw.forEach((row, i) => {
    let parsed: { success: true; data: T } | { success: false };
    try {
      parsed = parse(row);
    } catch {
      // A row that isn't even an object.
      parsed = { success: false };
    }
    if (parsed.success) rows.push(parsed.data);
    else bad.add(i);
  });
  return { rows, bad };
}

/** What every figure from the deals says when rows were left out (DECISIONS.md 702). Nothing when none were. */
export function leftOutNotes(extract: Pick<OpportunityExtract, "leftOut" | "amountsTooLarge">): Said[] {
  const { deals = 0, history = 0 } = extract.leftOut ?? {};
  const notes: Said[] = [];
  // Read as no amount, as a deal with a blank Amount is, and said wherever the deals are read (DECISIONS.md 916).
  const tooLarge = extract.amountsTooLarge ?? 0;
  if (tooLarge === 1) notes.push(named(said`1 deal has an Amount too large to be a real figure, so we count it as having no amount.`, { amountsTooLarge: tooLarge }));
  else if (tooLarge > 1) notes.push(named(said`${grouped(tooLarge)} deals have an Amount too large to be a real figure, so we count them as having no amount.`, { amountsTooLarge: tooLarge }));
  // Each count named for whatever reads the step, so the strict trace reads it as that finding's or metric's own (DECISIONS.md 909). The words don't change.
  if (deals === 1) notes.push(named(said`1 deal couldn't be read and is left out.`, { deals }));
  else if (deals > 1) notes.push(named(said`${grouped(deals)} deals couldn't be read and are left out.`, { deals }));
  if (history === 1) notes.push(named(said`1 entry in the deals' stage history couldn't be read and is left out.`, { history }));
  else if (history > 1) notes.push(named(said`${grouped(history)} entries in the deals' stage history couldn't be read and are left out.`, { history }));
  return notes;
}

/** Reads `ORDER BY Id` a page at a time, checkpointing each page, so a stopped run resumes at the last Id. Stops at `maxRows` if given. */
export async function readKeyset<R extends { Id: string }>(ctx: ExtractContext, key: string, select: string, from: string, where: string, maxRows = Infinity): Promise<R[]> {
  const rows = ctx.partial.read<R>(key);
  for (;;) {
    const after = rows.at(-1)?.Id;
    const conditions = [where, after ? `Id > '${after}'` : ""].filter(Boolean).join(" AND ");
    const soql = `SELECT ${select} FROM ${from}${conditions ? ` WHERE ${conditions}` : ""} ORDER BY Id LIMIT ${ctx.pageSize}`;
    const page = await ctx.client.queryAll<R>(soql);
    rows.push(...page);
    ctx.partial.append(key, page);
    if (page.length < ctx.pageSize || rows.length >= maxRows) return rows;
  }
}

/**
 * The most rows a capped read takes: activity, leads and their history,
 * campaign members, won accounts and prior wins. A 500-user org has about
 * 700,000 tasks in a year and 300,000 leads, so it's read in full; an org
 * with more says it's a part (DECISIONS.md 381). At 1,000,000 rows, the run
 * still fits the worker's 1,536 MB heap (decision 347).
 */
export const RECORD_READ_CAP = 1_000_000;

/** A keyset read with a ceiling on rows. `truncated` means a part, and keyset order means a biased part. */
export async function readCapped<R extends { Id: string }>(ctx: ExtractContext, key: string, select: string, from: string, where: string): Promise<Sourced<R[]>> {
  const source: SourceInfo = { kind: "soql", api: "rest", query: `SELECT ${select} FROM ${from} WHERE ${where}` };
  try {
    const rows = await readKeyset<R>(ctx, key, select, from, where, RECORD_READ_CAP);
    return { status: "ok", data: rows, source, truncated: rows.length >= RECORD_READ_CAP };
  } catch (err) {
    return unavailable(source, err);
  }
}

export type OpportunityExtract = {
  opportunities: Sourced<OpportunityRow[]>;
  /**
   * Each deal's name, by id, for the action lists only (roadmap Stage 4). Kept
   * apart from the rows, so no rule reads it: a deal's name often holds the
   * customer's, and rule 7 keeps names out of findings. Undefined in a
   * checkpoint from before it was read.
   */
  names?: Record<string, string>;
  history: Sourced<HistoryRow[]>;
  multiCurrency: boolean;
  lossReasonField: string | null;
  /** Why the calibration's loss reason field isn't read, when it exists but can't hold a reason (DECISIONS.md 702). */
  lossReasonUnusable?: string;
  windowFrom: string;
  /**
   * What happened after the run's date (DECISIONS.md 465). `madeSince` is how
   * many deals made since were on pages kept from a read without the end, and
   * left out. `woundBack` and `asRead` are the deals with a history row made
   * since: how many were wound back to how they stood at the run's date, and
   * how many couldn't be and are as read. Those two are undefined where the
   * history couldn't be read, so nothing is known, and any of them in a
   * checkpoint from before it was counted.
   */
  sinceTheRun?: { woundBack?: number; asRead?: number; madeSince?: number };
  /**
   * Rows left out because their shape didn't fit (DECISIONS.md 702): deals and
   * stage history entries. Absent when none were.
   */
  leftOut?: { deals?: number; history?: number };
  /**
   * Deals whose Amount, as read or as wound back to, was past MONEY_LIMIT, so it is read as none and the
   * deal is marked AmountTooLarge (DECISIONS.md 916). Absent when none were.
   */
  amountsTooLarge?: number;
};

/** By time, then id, as the pipeline sorts each deal's history (historic-pipeline/cohort.ts). */
function byTimeThenId(a: HistoryRow, b: HistoryRow): number {
  const [x, y] = [`${a.CreatedDate}|${a.Id}`, `${b.CreatedDate}|${b.Id}`];
  return x < y ? -1 : x > y ? 1 : 0;
}

export type AsAtTheRun = {
  opportunities: OpportunityRow[];
  history: HistoryRow[];
  names?: Record<string, string>;
  woundBack: number;
  asRead: number;
  madeSince: number;
};

/**
 * Each deal as it stood at the run's date (DECISIONS.md 465). A deal made
 * since is dropped, with its history and its name: the scope leaves it out,
 * but a page kept from a read without the end can hold one. A deal changed
 * since is read as it is now, beside a history that shows the change. A
 * history row made after the end is dropped, and a deal that had one takes its
 * stage, amount and close date from its last row at or before the end, and
 * IsClosed and IsWon from that stage. A deal with no later row is left exactly
 * as read, so a run where nothing has happened since gives what it always did.
 * One that can't be wound back (no row by the end, or a stage then that the
 * stages read doesn't hold, or no stages read) is kept as read, with all its
 * history, and counted.
 */
export function asAtTheRun(
  opportunities: OpportunityRow[],
  history: HistoryRow[],
  stages: Sourced<StageRow[]>,
  now: Date,
  options: { names?: Record<string, string> } = {},
): AsAtTheRun {
  const end = upToItsSecond(now).getTime();
  // A CreatedDate that doesn't parse compares false, so the deal is kept as read.
  const made = new Set(opportunities.filter((o) => Date.parse(o.CreatedDate) > end).map((o) => o.Id));
  const cut = made.size === 0
    ? { opportunities, history, names: options.names }
    : {
        opportunities: opportunities.filter((o) => !made.has(o.Id)),
        history: history.filter((h) => !made.has(h.OpportunityId)),
        names: options.names && Object.fromEntries(Object.entries(options.names).filter(([id]) => !made.has(id))),
      };
  const later = (h: HistoryRow): boolean => Date.parse(h.CreatedDate) > end;
  const changed = new Set(cut.history.filter(later).map((h) => h.OpportunityId));
  if (changed.size === 0) return { ...cut, woundBack: 0, asRead: 0, madeSince: made.size };

  const lastByTheEnd = new Map<string, HistoryRow>();
  for (const h of cut.history) {
    if (!changed.has(h.OpportunityId) || later(h)) continue;
    const last = lastByTheEnd.get(h.OpportunityId);
    if (!last || byTimeThenId(last, h) < 0) lastByTheEnd.set(h.OpportunityId, h);
  }
  const byStage = new Map(stages.status === "ok" ? stages.data.map((s) => [s.ApiName, s]) : []);
  const asRead = new Set<string>();
  let woundBack = 0;
  const deals = cut.opportunities.map((o) => {
    if (!changed.has(o.Id)) return o;
    const last = lastByTheEnd.get(o.Id);
    const stage = last ? byStage.get(last.StageName) : undefined;
    if (!last || !stage) {
      asRead.add(o.Id);
      return o;
    }
    woundBack++;
    // The Amount it is wound back to says whether it was too large, not the one read now (DECISIONS.md 916).
    const { AmountTooLarge: _now, ...rest } = o;
    return { ...rest, StageName: last.StageName, Amount: last.Amount, CloseDate: last.CloseDate, IsClosed: stage.IsClosed, IsWon: stage.IsWon, ...(last.AmountTooLarge ? { AmountTooLarge: true as const } : {}) };
  });
  return { ...cut, opportunities: deals, history: cut.history.filter((h) => !later(h) || asRead.has(h.OpportunityId)), woundBack, asRead: asRead.size, madeSince: made.size };
}

function calibratedOpenStages(ctx: ExtractContext): string {
  const open = ctx.calibration.stages.filter((s) => s.category === "open").map((s) => soqlString(s.name));
  return open.length > 0 ? ` OR StageName IN (${open.join(", ")})` : "";
}

function scopeClause(ctx: ExtractContext): string {
  const created = soqlDateTime(ctx.windowStart);
  const closed = soqlDate(ctx.windowStart);
  // LastModifiedDate catches a deal closed in the window with an old CloseDate,
  // such as a bulk tidy-up. The stage list keeps "open" in the calibration's
  // hands, because IsClosed is Salesforce's opinion, not the customer's. The
  // end leaves out a deal made after the run's date (DECISIONS.md 465); one
  // changed since is wound back from its history (asAtTheRun).
  return `(CreatedDate >= ${created} OR CloseDate >= ${closed} OR LastModifiedDate >= ${created} OR IsClosed = false${calibratedOpenStages(ctx)}) AND ${soqlUpTo("CreatedDate", ctx.now)}`;
}

export const opportunitiesExtractor: Extractor<OpportunityExtract> = {
  id: "opportunities",
  // 5: a checkpoint from 4 may hold deals read late as they are now, so a run
  // in flight reads the step again, as it stood at the run's date (DECISIONS.md
  // 465). Pages kept part-way through a read are resumed from, and asAtTheRun
  // cuts any deal made since from them.
  // 6: an Amount past MONEY_LIMIT is read as none and its deal marked (DECISIONS.md 916), so a checkpoint
  // from 5, which may hold one as read, is read again rather than summed.
  version: 6,
  records: true,
  partialKeys: ["opportunities", "opportunity-history"],
  async run(ctx) {
    const schema = ctx.get(schemaExtractor).Opportunity!;
    // What a stage wound back to means for IsClosed and IsWon. Asked for on
    // every run, so a module that doesn't list it first fails on clean data too.
    const stages = ctx.get(stagesExtractor);
    const windowFrom = soqlDate(ctx.windowStart);
    const scope = scopeClause(ctx);
    const historyFields = "Id, OpportunityId, StageName, Amount, CloseDate, CreatedDate";
    const historyWhere = `OpportunityId IN (SELECT Id FROM Opportunity WHERE ${scope})`;
    const historySource: SourceInfo = { kind: "soql", api: "rest", query: `SELECT ${historyFields} FROM OpportunityHistory WHERE ${historyWhere}` };
    if (schema.status !== "ok") {
      const source: SourceInfo = { kind: "soql", api: "rest", query: `SELECT Id FROM Opportunity WHERE ${scope}` };
      const reason = `Opportunity couldn't be described: ${schema.reason}`;
      return {
        opportunities: { status: "unavailable", reason, source },
        history: { status: "unavailable", reason, source: historySource },
        multiCurrency: false,
        lossReasonField: null,
        windowFrom,
      };
    }

    // Some of these fields only exist in some orgs, so ask only for what's there.
    const available = new Set(schema.data.fields.map((f) => f.name));
    const lossField = ctx.calibration.fields.lossReason;
    // A field that can't hold text, a number or a checkbox say, is never read as
    // a reason: its rows would fail the deal's shape for lost deals alone, and
    // leaving those out would lift the win rate (DECISIONS.md 702).
    const lossType = lossField ? schema.data.fields.find((f) => f.name === lossField)?.type : undefined;
    const lossUsable = lossType === undefined || REASON_TYPES.has(lossType);
    const lossReasonField = lossField && available.has(lossField) && lossUsable ? lossField : null;
    const unusable = lossField && available.has(lossField) && !lossUsable ? { lossReasonUnusable: lossFieldUnusable(lossField) } : {};
    const fields = [
      "Id, Name, AccountId, OwnerId, StageName, Amount, CloseDate, CreatedDate, IsClosed, IsWon, LastActivityDate",
      ...["Type", "LeadSource", "CurrencyIsoCode"].filter((f) => available.has(f)),
      ...(available.has("RecordTypeId") ? ["RecordType.DeveloperName"] : []),
      ...(lossReasonField ? [lossReasonField] : []),
    ].join(", ");

    const opportunitySource: SourceInfo = { kind: "soql", api: "rest", query: `SELECT ${fields} FROM Opportunity WHERE ${scope}` };
    const base = { multiCurrency: available.has("CurrencyIsoCode"), lossReasonField, windowFrom, ...unusable };
    let opportunities: OpportunityRow[];
    const names: Record<string, string> = {};
    const leftOut: NonNullable<OpportunityExtract["leftOut"]> = {};
    // An Amount past MONEY_LIMIT is no real figure: read as none, as a blank one is, and the row marked (DECISIONS.md 916).
    const amountRead = (amount: unknown): { Amount: unknown; AmountTooLarge?: true } =>
      typeof amount !== "number" || printableMoney(amount) ? { Amount: amount } : { Amount: null, AmountTooLarge: true };
    const marked = (rows: OpportunityRow[]): { data: OpportunityRow[]; amountsTooLarge?: number } => {
      const n = rows.filter((o) => o.AmountTooLarge).length;
      return { data: rows, ...(n > 0 ? { amountsTooLarge: n } : {}) };
    };
    let raw: Array<{ Id: string } & Record<string, any>>;
    try {
      raw = await readKeyset<{ Id: string } & Record<string, any>>(ctx, "opportunities", fields, "Opportunity", scope);
    } catch (err) {
      const failed = unavailable<OpportunityRow[]>(opportunitySource, err);
      return { ...base, opportunities: failed, history: { status: "unavailable", reason: DEALS_UNREAD, source: historySource } };
    }
    {
      const fit = rowsThatFit(raw, (r) =>
        OpportunityRow.safeParse({
          Id: r.Id,
          AccountId: r.AccountId ?? null,
          OwnerId: r.OwnerId,
          StageName: r.StageName,
          ...amountRead(r.Amount ?? null),
          CloseDate: r.CloseDate,
          CreatedDate: r.CreatedDate,
          IsClosed: r.IsClosed,
          IsWon: r.IsWon,
          LastActivityDate: r.LastActivityDate ?? null,
          Type: r.Type ?? null,
          LeadSource: r.LeadSource ?? null,
          RecordType: r.RecordType?.DeveloperName ?? null,
          CurrencyIsoCode: r.CurrencyIsoCode ?? null,
          LossReason: lossReasonField ? (r[lossReasonField] ?? null) : null,
        }),
      );
      const tooMany = tooManyLeftOut(raw, fit.bad);
      if (tooMany) {
        // The whole read goes, as nothing here can tell which figures rest on one outcome alone; the sentence gives the numbers that tripped.
        const reason = tooManyUnfit(tooMany.bad, tooMany.total, tooMany.what);
        return { ...base, opportunities: { status: "unavailable", reason, source: opportunitySource }, history: { status: "unavailable", reason: DEALS_UNREAD, source: historySource } };
      }
      opportunities = fit.rows;
      raw.forEach((r, i) => {
        if (!fit.bad.has(i) && typeof r.Name === "string") names[r.Id] = r.Name;
      });
      if (fit.bad.size > 0) leftOut.deals = fit.bad.size;
    }
    const noted = Object.keys(leftOut).length > 0 ? { leftOut } : {};

    let history: HistoryRow[];
    // With no history, nothing can be wound back, so every deal is as read.
    // A deal made since is still left out: it needs only its own date.
    const withoutHistory = (unread: Sourced<HistoryRow[]>): OpportunityExtract => {
      const cut = asAtTheRun(opportunities, [], stages, ctx.now, { names });
      const { data, ...counted } = marked(cut.opportunities);
      return {
        ...base,
        names: cut.names,
        opportunities: { status: "ok", source: opportunitySource, truncated: false, data },
        history: unread,
        sinceTheRun: { madeSince: cut.madeSince },
        ...noted,
        ...counted,
      };
    };
    let rawHistory: unknown[];
    try {
      rawHistory = await readKeyset<HistoryRow>(
        ctx,
        "opportunity-history",
        historyFields,
        "OpportunityHistory",
        historyWhere,
      );
    } catch (err) {
      return withoutHistory(unavailable(historySource, err));
    }
    {
      const fit = rowsThatFit(rawHistory, (h) => HistoryRow.safeParse(h !== null && typeof h === "object" ? { ...h, ...amountRead(h.Amount) } : h));
      if (fit.bad.size > rawHistory.length * BAD_ROW_SHARE) {
        return withoutHistory({ status: "unavailable", reason: tooManyUnfit(fit.bad.size, rawHistory.length, "entries in the deals' stage history"), source: historySource });
      }
      history = fit.rows;
      if (fit.bad.size > 0) leftOut.history = fit.bad.size;
    }
    // The history read keeps no end of its own: a row made since is how a deal
    // that changed since is found, and it's dropped here (DECISIONS.md 465).
    // A deal made since can still be on a page kept from before the read had
    // its end, so it's dropped here too.
    const atTheRun = asAtTheRun(opportunities, history, stages, ctx.now, { names });
    const { data, ...counted } = marked(atTheRun.opportunities);
    return {
      ...base,
      names: atTheRun.names,
      opportunities: { status: "ok", source: opportunitySource, truncated: false, data },
      history: { status: "ok", data: atTheRun.history, source: historySource, truncated: false },
      sinceTheRun: { woundBack: atTheRun.woundBack, asRead: atTheRun.asRead, madeSince: atTheRun.madeSince },
      ...(Object.keys(leftOut).length > 0 ? { leftOut } : {}),
      ...counted,
    };
  },
  notes: leftOutNotes,
};

// NextStep is free text, so the rule only ever needs to know whether it's filled.
// Filtering means the text is never selected, so it can't reach a checkpoint.
// It ends where the deals do (DECISIONS.md 465), as cur.missing-next-steps sets
// the two against each other. A deal the deals read holds as open can have
// closed since, at any point up to this read, so a deal changed since the run's
// start is listed too, whatever its stage now: closing a deal changes it
// (DECISIONS.md 466). The next step itself is as it stands.
export const nextStepsExtractor: Extractor<Sourced<string[]>> = {
  id: "next-steps",
  // 2: a version 1 checkpoint lists only the deals open when it was read, so
  // one closed since the run's date reads as having no next step. Pages kept
  // part-way through a version 1 read are under the old key and aren't resumed
  // from, for the same reason; both keys are cleared once this step is saved.
  version: 2,
  partialKeys: ["next-steps-since", "next-steps"],
  async run(ctx) {
    const where = `(IsClosed = false${calibratedOpenStages(ctx)} OR LastModifiedDate >= ${soqlDateTime(ctx.now)}) AND NextStep != null AND ${soqlUpTo("CreatedDate", ctx.now)}`;
    const source: SourceInfo = { kind: "soql", api: "rest", query: `SELECT Id FROM Opportunity WHERE ${where}` };
    try {
      const rows = await readKeyset<{ Id: string }>(ctx, "next-steps-since", "Id", "Opportunity", where);
      return { status: "ok", data: rows.map((r) => r.Id), source, truncated: false };
    } catch (err) {
      return unavailable(source, err);
    }
  },
};

export type CrmHealth = {
  counts: Record<string, Sourced<number>>;
  staleLeadsBySource: Sourced<Array<{ s: string | null; c: number }>>;
  openLeadsBySource: Sourced<Array<{ s: string | null; c: number }>>;
  staleBefore: string;
};

const STALE_LEAD_DAYS = 90;

/** Open leads nobody has touched: counted for `dq.stale-leads`, and listed for its action list with the same filter. */
export function staleLeadFilter(now: Date): { where: string; before: Date } {
  const before = daysBefore(now, STALE_LEAD_DAYS);
  return { where: `IsConverted = false AND LastActivityDate = null AND CreatedDate < ${soqlDateTime(before)}`, before };
}

export const crmHealthExtractor: Extractor<CrmHealth> = {
  id: "crm-health",
  version: 1,
  async run(ctx) {
    const { where: stale, before: staleBefore } = staleLeadFilter(ctx.now);
    const queries: Record<string, string> = {
      openLeads: "SELECT COUNT() FROM Lead WHERE IsConverted = false",
      staleLeads: `SELECT COUNT() FROM Lead WHERE ${stale}`,
      contacts: "SELECT COUNT() FROM Contact",
      contactsNoAccount: "SELECT COUNT() FROM Contact WHERE AccountId = null",
      contactsNoEmail: "SELECT COUNT() FROM Contact WHERE Email = null",
    };
    const keys = Object.keys(queries);
    const soqls = keys.map((k) => queries[k]!);
    const counts: Record<string, Sourced<number>> = {};
    let results: Awaited<ReturnType<typeof ctx.client.queryBatch>>;
    try {
      results = await ctx.client.queryBatch(soqls);
    } catch (err) {
      // The whole call refused costs these counts' checks, never the run (DECISIONS.md 702).
      const reasons = batchRefused(err, soqls);
      results = [];
      keys.forEach((key, i) => (counts[key] = { status: "unavailable", reason: reasons[i]!, source: { kind: "soql", api: "rest", query: soqls[i]! } }));
    }
    results.forEach((result, i) => {
      const key = keys[i]!;
      const source: SourceInfo = { kind: "soql", api: "rest", query: queries[key]! };
      counts[key] = result.ok
        ? { status: "ok", data: result.result.totalSize, source, truncated: false }
        : { status: "unavailable", reason: refusalReason(result.error, readName(source)), source };
    });
    return {
      counts,
      staleLeadsBySource: await readSoql(ctx, `SELECT LeadSource s, COUNT(Id) c FROM Lead WHERE ${stale} GROUP BY LeadSource`),
      openLeadsBySource: await readSoql(ctx, "SELECT LeadSource s, COUNT(Id) c FROM Lead WHERE IsConverted = false GROUP BY LeadSource"),
      staleBefore: soqlDate(staleBefore),
    };
  },
};

export type WonAccountRow = { Id: string; OwnerId: string; LastActivityDate: string | null };

// Only accounts that have bought. The name isn't read, and no rule needs it.
export const wonAccountsExtractor: Extractor<Sourced<WonAccountRow[]>> = {
  id: "won-accounts",
  version: 2,
  partialKeys: ["won-accounts"],
  run: (ctx) => readCapped<WonAccountRow>(ctx, "won-accounts", "Id, OwnerId, LastActivityDate", "Account", "Id IN (SELECT AccountId FROM Opportunity WHERE IsWon = true)"),
};
