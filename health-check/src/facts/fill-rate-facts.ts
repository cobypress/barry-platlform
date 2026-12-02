import { CORE_OBJECTS } from "../extract/configuration.ts";
import type { Fact, FactOutcome } from "../extract/facts.ts";
import { countOf, FILL_RATE_BATCH, FILL_RATE_FIELDS_PER_QUERY, fillRateQuery, skipReason } from "../extract/inventory.ts";
import { BudgetStopError } from "../salesforce/budget.ts";
import { SalesforceError, type SalesforceClient } from "../salesforce/client.ts";

// The four readings the cheaper fill rates wait on (DECISIONS.md 802, KAN-77;
// QUESTIONS.md "Cheaper fill rates" a to d). `hc facts` alone makes them, after
// the facts step, so a run never sends them and stores nothing new. Counts
// only, never a record's value: every query is a COUNT, and the field list is
// a Tooling set-up read. A detail holds numbers, the core objects' names,
// standard field names and Salesforce's error codes: a field or object the
// org made is counted, never named. Each reading stands alone, so one that
// fails is "not checked" with its reason and the rest are still read.

/**
 * Composite batches read for (a): eight, so other traffic in the org can't
 * outvote the answer (DECISIONS.md 818). Three rounds on the first real org
 * moved the figure by 2, 1 and 0, which settled nothing.
 */
export const CHARGE_ROUNDS = 8;
/** The rounds read (a) needs before it says anything, and the share of them that must agree: three in four. */
export const CHARGE_MIN_READ = 4;
const CHARGE_AGREE = 3 / 4;
/** The counts in each of (a)'s batches: the fill-rate step's batch. */
const CHARGE_COUNTS = FILL_RATE_BATCH;
/** (b)'s sizes, before "all": fewer where the object has fewer. 50 is what the fill-rate step sends today. */
export const QUERY_SIZES = [50, 75, 100, 200] as const;
/** The fields (b) sends by themselves once, where a size is refused, to tell a refused size from a refused field (DECISIONS.md 818). */
export const GAP_MAX_FIELDS = 50;
/** The columns (c) reads beside the two the repo already reads from EntityParticle (metadata-tooling.ts). NOT VERIFIED on EntityParticle. */
export const TYPE_COLUMNS = ["DataType", "IsCalculated"] as const;
/** The pages (c) reads of one field list at most: 4,000 rows at Salesforce's 2,000 a page. More is said, not compared. */
export const FIELD_LIST_MAX_PAGES = 2;
/**
 * The calls (c) makes at most, whatever the page size and whatever is refused:
 * a refusal is one call, so the field list with both type columns, then with
 * each alone, then with neither, still leaves two pages for the one accepted.
 */
export const FIELD_LIST_MAX_CALLS = TYPE_COLUMNS.length + 1 + FIELD_LIST_MAX_PAGES;
/** (d)'s fields on one object at most: one query each, all four in one composite call. */
const REQUIRED_MAX_FIELDS = FILL_RATE_FIELDS_PER_QUERY;

/**
 * The most API calls the four readings charge to the budget, as the engine
 * charges them (a composite batch as one call for each count, DECISIONS.md 609):
 * the core four's describes, (a)'s eight batches of five, (b)'s five queries
 * (the four sizes and "all") and its one query of the fields between an
 * accepted and a refused size, (c)'s field list and its retries as
 * FIELD_LIST_MAX_CALLS allows, and (d)'s four counts: 59. Salesforce's /limits,
 * read before each of (a)'s batches, costs none. A busy answer (429 or 5xx)
 * sent again, or a request sent again after a token refresh, is charged and is
 * not in this bound.
 */
export const FILL_RATE_FACTS_MAX_CALLS = CORE_OBJECTS.length + CHARGE_ROUNDS * CHARGE_COUNTS + QUERY_SIZES.length + 1 + 1 + FIELD_LIST_MAX_CALLS + CORE_OBJECTS.length;

type DescribeField = { name: string; type: string; calculated: boolean; aggregatable: boolean; nillable?: boolean; custom?: boolean };

/**
 * A name Salesforce gives every org: letters and digits only. Anything the org
 * or a package made has "__" (Old_Code__c, ns__Field__c), and anything with an
 * underscore is treated the same, so a doubtful name is counted, never written.
 */
export const isStandardName = (name: string): boolean => /^[A-Za-z][A-Za-z0-9]*$/.test(name);

/** Salesforce's error code, never its message, which can quote a value (DECISIONS.md 702). */
function failure(err: unknown): string {
  if (err instanceof BudgetStopError) return "the API budget stopped it";
  if (err instanceof Error && (err.name === "TimeoutError" || err.name === "AbortError")) return "it timed out";
  if (err instanceof SalesforceError) return /^[A-Z][A-Z0-9_]{0,59}$/.test(err.code) ? `Salesforce answered ${err.code}` : "Salesforce answered with a code we don't recognise";
  if (err instanceof SyntaxError) return "the answer wasn't one we could read";
  return "it failed without a Salesforce error code";
}

const listed = (items: Array<string | number>): string => (items.length <= 1 ? String(items[0] ?? "") : `${items.slice(0, -1).join(", ")} and ${items.at(-1)}`);

const WORDS = ["no", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"];
/** A small count in words, so a sentence follows the constant it counts. */
const inWords = (n: number): string => WORDS[n] ?? String(n);

type Reading = { id: string; question: string; says: string };

const READINGS = {
  charge: { id: "fill-cost.batch-charge", question: "fill-cost.a", says: "Salesforce charges a composite batch of five queries as five calls against the daily API limit, as the engine charges it." },
  size: { id: "fill-cost.query-size", question: "fill-cost.b", says: `Salesforce accepts ${listed([...QUERY_SIZES])} and all of an object's countable fields' counts in one query sent as a composite subrequest.` },
  fieldList: { id: "fill-cost.field-list", question: "fill-cost.c", says: "Tooling's EntityParticle lists the same fields as the describe for the core objects, with the same type and formula flag." },
  required: { id: "fill-cost.required-fields", question: "fill-cost.d", says: "A field the describe marks not nillable is counted on every record." },
} satisfies Record<string, Reading>;

/** The readings as `npm run questions` knows them: each answers all of its item. */
export const FILL_RATE_READINGS: ReadonlyArray<Reading & { covers: "whole" }> = Object.values(READINGS).map((r) => ({ ...r, covers: "whole" as const }));

const fact = (r: Reading, outcome: FactOutcome, detail: string, observed: Fact["observed"] = {}): Fact => ({ id: r.id, question: r.question, covers: "whole", says: r.says, outcome, detail, observed, affects: [] });

/** The four readings, in order a to d. Never throws: a reading that fails is not checked, with why. */
export async function checkFillRateFacts(client: SalesforceClient): Promise<Fact[]> {
  const described = new Map<string, DescribeField[]>();
  const describeGaps: string[] = [];
  for (const object of CORE_OBJECTS) {
    try {
      described.set(object, (await client.describe<{ fields: DescribeField[] }>(object)).fields);
    } catch (err) {
      describeGaps.push(`${object}: ${failure(err)}`);
    }
  }
  const noDescribe = `None of ${listed([...CORE_OBJECTS])} could be described (${describeGaps.join("; ")}).`;
  const guarded = async (r: Reading, read: () => Promise<Fact>): Promise<Fact> => {
    try {
      return await read();
    } catch (err) {
      return fact(r, "not_checked", `The reading failed: ${failure(err)}.`);
    }
  };
  return [
    await guarded(READINGS.charge, () => batchCharge(client)),
    await guarded(READINGS.size, async () => (described.size ? querySize(client, described) : fact(READINGS.size, "not_checked", noDescribe))),
    await guarded(READINGS.fieldList, async () => (described.size ? fieldList(client, described) : fact(READINGS.fieldList, "not_checked", noDescribe))),
    await guarded(READINGS.required, async () => (described.size ? requiredFields(client, described) : fact(READINGS.required, "not_checked", noDescribe))),
  ];
}

/**
 * (a): Salesforce's usage figure from the header of /limits, then one batch of
 * five counts, then the figure on the batch's own answer. A round whose answer
 * isn't the very next header, as when the batch was sent again after a 5xx,
 * gives no difference.
 */
async function batchCharge(client: SalesforceClient): Promise<Fact> {
  const r = READINGS.charge;
  const counts = [...CORE_OBJECTS, CORE_OBJECTS[0]].slice(0, CHARGE_COUNTS).map((o) => fillRateQuery(o, []));
  const moved: Array<number | null> = [];
  const gaps: string[] = [];
  for (let round = 0; round < CHARGE_ROUNDS; round++) {
    try {
      // Free, and it resets the client's own refresh, so no /limits read falls between the two figures.
      await client.refreshLimits();
      const before = client.budget.reportedUsage;
      client.budget.assertCanSpend(counts.length);
      try {
        await client.queryBatch(counts);
      } finally {
        // Sent or not, charged as the fill-rate step charges a batch: the client recorded one call.
        client.budget.recordCall(counts.length - 1);
      }
      const after = client.budget.reportedUsage;
      moved.push(before.used !== null && after.used !== null && after.seen === before.seen + 1 ? after.used - before.used : null);
    } catch (err) {
      moved.push(null);
      gaps.push(failure(err));
    }
  }
  const observed = Object.fromEntries(moved.map((m, i) => [`round${i + 1}`, m]));
  const read = moved.filter((m): m is number => m !== null);
  const shown = moved.map((m) => (m === null ? "unread" : m));
  const why = gaps.length ? ` (${[...new Set(gaps)].join("; ")})` : "";
  const batches = `${inWords(moved.length)} batches of ${counts.length} counts`;
  if (read.length === 0) return fact(r, "not_checked", `No batch gave Salesforce's usage figure before and after it${why}.`, observed);
  if (read.length < CHARGE_MIN_READ) {
    return fact(r, "open", `Not settled: only ${read.length} of the ${batches} gave Salesforce's usage figure before and after, fewer than ${inWords(CHARGE_MIN_READ)}; ${read.length === 1 ? "that one" : `those ${read.length}`} moved it by ${listed(read)}${moved.length > read.length ? `, and ${inWords(moved.length - read.length)} gave no figure` : ""}${why}.`, observed);
  }
  // Exactly 1 or exactly five, in at least three of four rounds read: other traffic only ever adds, so the rest are said beside it.
  for (const [each, outcome, says] of [
    [1, "contradicted", `not ${counts.length}: one call a batch`],
    [counts.length, "confirmed", `${inWords(counts.length)} calls a batch`],
  ] as const) {
    const agreed = read.filter((m) => m === each).length;
    if (agreed < read.length * CHARGE_AGREE) continue;
    const others = read.filter((m) => m !== each);
    const unread = moved.length - read.length;
    const rest = `${others.length ? ` The other ${others.length === 1 ? "one" : others.length} read moved it by ${listed(others)}.` : ""}${unread ? ` ${unread} of the ${batches} gave no figure${why}.` : ""}`;
    return fact(r, outcome, `${agreed} of the ${read.length} batches of ${counts.length} counts read moved Salesforce's usage figure by ${each}, ${says}.${rest}`, observed);
  }
  // Neither answer the question allows, or too few agree: it settles nothing.
  const still = read.every((m) => m === 0) ? " Salesforce's usage figure did not move." : " Other traffic in the org moves it too.";
  return fact(r, "open", `Not settled: the ${batches} moved Salesforce's usage figure by ${listed(shown)}${why}, and no three in four of those read agreed on 1 or ${counts.length}.${still}`, observed);
}

/** (b): on the core object with the most countable fields, a query each of QUERY_SIZES and all of them, one per composite call, then the gap below the first refused. */
async function querySize(client: SalesforceClient, described: Map<string, DescribeField[]>): Promise<Fact> {
  const r = READINGS.size;
  const countable = [...described].map(([object, fields]) => ({ object, fields: fields.filter((f) => skipReason(f) === null).map((f) => f.name) }));
  const widest = countable.reduce((a, b) => (b.fields.length > a.fields.length ? b : a));
  const all = widest.fields.length;
  if (all === 0) return fact(r, "not_checked", `None of the core objects has a field we'd count.`);
  const sizes = [...new Set([...QUERY_SIZES, all].map((s) => Math.min(s, all)))].sort((a, b) => a - b);
  type Sent = { answer: string; accepted: boolean | null };
  const send = async (fields: string[]): Promise<Sent> => {
    try {
      client.budget.assertCanSpend(1);
      const [answer] = await client.queryBatch<Record<string, unknown>>([fillRateQuery(widest.object, fields)]);
      if (!answer) return { answer: "no answer", accepted: null };
      if (answer.ok) return { answer: "accepted", accepted: true };
      return { answer: `refused with ${/^[A-Z][A-Z0-9_]{0,59}$/.test(answer.error.code) ? answer.error.code : "a code we don't recognise"}`, accepted: false };
    } catch (err) {
      return { answer: failure(err), accepted: null };
    }
  };
  const results: Array<Sent & { size: number }> = [];
  for (const size of sizes) results.push({ size, ...(await send(widest.fields.slice(0, size))) });
  const code = (x: Sent): string | null => (x.accepted === null ? null : x.accepted ? "accepted" : x.answer.replace(/^refused with /, ""));
  // Where a size is refused, the fields it added over the largest size accepted
  // below it, at most GAP_MAX_FIELDS of them, sent once by themselves (DECISIONS.md 820).
  // Refused, a field among them is: that many counts were accepted in the size below.
  // Accepted, the size was refused only where the whole gap was sent; else not settled.
  // Where no size below was accepted, nothing more is sent: the same fields again
  // would be the refused query itself. Which fields is never said.
  const smallestRefused = results.find((x) => x.accepted === false);
  const from = smallestRefused ? Math.max(0, ...results.filter((x) => x.accepted && x.size < smallestRefused.size).map((x) => x.size)) : 0;
  let gap: (Sent & { from: number; to: number; of: number }) | null = null;
  if (smallestRefused && from > 0) {
    const to = Math.min(smallestRefused.size, from + GAP_MAX_FIELDS);
    gap = { from, to, of: smallestRefused.size - from, ...(await send(widest.fields.slice(from, to))) };
  }
  // Each query is the fill-rate step's own: COUNT(Id) for the records first, then the field counts.
  const observed = {
    object: widest.object,
    countable: all,
    withRecordCount: true,
    ...Object.fromEntries(results.map((x) => [`fieldCounts${x.size}`, code(x)])),
    ...(gap ? { gapFields: gap.to - gap.from, gapAfter: gap.from, gapAnswer: code(gap) } : {}),
  };
  const asked = all < QUERY_SIZES.at(-1)! ? ` ${widest.object} has ${all} countable fields, so ${listed(sizes)} were tried.` : "";
  let alone = "";
  if (gap && smallestRefused) {
    const sent = gap.to - gap.from;
    const part = sent < gap.of;
    const which = part ? `the first ${sent} of the ${gap.of} fields` : `the ${gap.of} fields`;
    const where = `${which} between ${gap.from} and ${smallestRefused.size}, sent by themselves with the record count,`;
    const meant =
      gap.accepted === true
        ? part
          ? `were accepted and the other ${gap.of - sent} were not sent, so whether the number of counts or a field was refused is not settled`
          : `were accepted, so it was the number of counts that was refused, not a field`
        : gap.accepted === false
          ? `were ${gap.answer} too, so a field among ${part ? "those sent" : "them"} is refused, whatever the number`
          : `gave no answer we could read (${gap.answer}), so we can't say whether the number or a field was refused`;
    alone = ` Then ${where} ${meant}.`;
  } else if (smallestRefused) {
    alone = ` Nothing more was sent: no smaller size was accepted, and the same fields again would be the refused query itself.`;
  }
  const detail = `${widest.object}, each query with the record count as well: ${results.map((x) => `${x.size} field counts ${x.answer}`).join("; ")}.${asked}${alone}`;
  if (results.every((x) => x.accepted === null)) return fact(r, "not_checked", detail, observed);
  if (results.some((x) => x.accepted === false)) return fact(r, "contradicted", detail, observed);
  return fact(r, results.every((x) => x.accepted) ? "confirmed" : "open", detail, observed);
}

/**
 * Setup's type names, as EntityParticle's DataType is said to give them, against
 * the describe's types (DECISIONS.md 802). NOT VERIFIED: the first test org's
 * answer settles them. A name not here is counted as not compared, never as a
 * difference.
 */
const DESCRIBE_TYPES: Record<string, readonly string[]> = {
  Text: ["string", "encryptedstring", "combobox"],
  "Text Area": ["textarea"],
  "Long Text Area": ["textarea"],
  "Rich Text Area": ["textarea"],
  "Text (Encrypted)": ["encryptedstring"],
  Picklist: ["picklist"],
  "Picklist (Multi-Select)": ["multipicklist"],
  Checkbox: ["boolean"],
  Number: ["double", "int", "long"],
  Currency: ["currency"],
  Percent: ["percent"],
  Date: ["date"],
  "Date/Time": ["datetime"],
  Time: ["time"],
  Email: ["email"],
  Phone: ["phone"],
  Fax: ["phone"],
  URL: ["url"],
  Lookup: ["reference", "id"],
  "Master-Detail": ["reference"],
  Hierarchy: ["reference"],
  "External Lookup": ["reference"],
  "Auto Number": ["string"],
  Name: ["string"],
  Address: ["address"],
  Geolocation: ["location"],
};

/**
 * The describe's own type names (the SOAP API's fieldType). On the first real
 * org none of 624 DataTypes was a Setup name above (DECISIONS.md 818), so a
 * DataType that is one of these, in any case, is compared directly.
 */
const DESCRIBE_TYPE_NAMES = new Set(
  ["string", "boolean", "int", "double", "long", "date", "datetime", "time", "base64", "id", "reference", "currency", "textarea", "percent", "phone", "url", "email", "combobox", "picklist", "multipicklist", "anytype", "location", "address", "encryptedstring", "complexvalue", "datacategorygroupreference", "json"],
);

/** The describe types a DataType stands for, or null when we don't know it. A formula's is its result's. */
function typesOf(dataType: unknown): readonly string[] | null {
  if (typeof dataType !== "string") return null;
  const formula = /^Formula\s*\(([^)]+)\)$/.exec(dataType.trim());
  const name = (formula ? formula[1]! : dataType).replace(/\(.*$/s, "").trim();
  if (DESCRIBE_TYPE_NAMES.has(name.toLowerCase())) return [name.toLowerCase()];
  return DESCRIBE_TYPES[name] ?? null;
}

/** Unknown DataTypes kept in `observed` at most; the rest are counted as other. */
export const UNKNOWN_TYPES_KEPT = 30;
/**
 * An unknown DataType as `observed` may hold it: anything from the first bracket
 * on removed (a bracket can hold the org's own object name, the name before it
 * can't), and only a name of letters, spaces, slashes and hyphens; else null.
 */
function unknownTypeName(dataType: unknown): string | null {
  if (typeof dataType !== "string") return null;
  const name = dataType.replace(/\(.*$/s, "").trim();
  return /^[A-Za-z][A-Za-z /-]{0,39}$/.test(name) ? name : null;
}

type TypeColumn = (typeof TYPE_COLUMNS)[number];

/** Which type columns were refused and what that leaves out, naming exactly those. */
function refusedSentence(refused: ReadonlySet<TypeColumn>): string {
  const names = TYPE_COLUMNS.filter((t) => refused.has(t));
  const lost = names.map((t) => (t === "DataType" ? "types" : "formula flags"));
  return `${listed(names)} ${names.length > 1 ? "were" : "was"} refused (INVALID_FIELD), so ${listed(lost)} weren't compared.`;
}

type Particle = { EntityDefinition?: { QualifiedApiName?: unknown } | null; QualifiedApiName?: unknown; DataType?: unknown; IsCalculated?: unknown };

/** (c): EntityParticle for the core objects, field for field against the describe. */
async function fieldList(client: SalesforceClient, described: Map<string, DescribeField[]>): Promise<Fact> {
  const r = READINGS.fieldList;
  const objects = [...described.keys()];
  const soql = (columns: readonly string[]): string =>
    `SELECT ${["EntityDefinition.QualifiedApiName", "QualifiedApiName", ...columns].join(", ")} FROM EntityParticle WHERE EntityDefinition.QualifiedApiName IN (${objects.map((o) => `'${o}'`).join(", ")})`;
  // A column we know only from memory may be refused: that is the answer. Each
  // is tried alone to find which, and the names are compared whatever happens.
  // The tries share FIELD_LIST_MAX_CALLS, counted on the budget, so no page
  // size or refusal takes (c) past it.
  const tries: Array<readonly TypeColumn[]> = [TYPE_COLUMNS, ["DataType"], ["IsCalculated"], []];
  const start = client.budget.callsMade;
  const refused = new Set<TypeColumn>();
  let bothRefused = false;
  let read: { rows: Particle[]; truncated: boolean; columns: readonly TypeColumn[] } | null = null;
  for (const columns of tries) {
    // A column already refused alone isn't asked for again; both refused alone leaves only the names.
    if (columns.some((c) => refused.has(c)) || (columns.length === 0 && refused.size < TYPE_COLUMNS.length)) continue;
    const left = FIELD_LIST_MAX_CALLS - (client.budget.callsMade - start);
    if (left <= 0) break;
    try {
      const answer = await client.query<Particle>(soql(columns), { api: "tooling", maxPages: Math.min(FIELD_LIST_MAX_PAGES, left) });
      read = { rows: answer.records, truncated: answer.truncated, columns };
      // Both refused together and this one taken alone: the other is the one refused.
      if (bothRefused && columns.length === 1) refused.add(TYPE_COLUMNS.find((t) => t !== columns[0])!);
      break;
    } catch (err) {
      if (!(err instanceof SalesforceError && err.code === "INVALID_FIELD")) {
        const said = refused.size ? `${refusedSentence(refused)} ` : "";
        return fact(r, "not_checked", `${said}Salesforce wouldn't give the field list: ${failure(err)}.`);
      }
      // Both together refused says only that one of them is; alone, it is that one.
      if (columns.length === TYPE_COLUMNS.length) bothRefused = true;
      if (columns.length === 1) refused.add(columns[0]!);
    }
  }
  if (!read) return fact(r, "not_checked", `${refused.size ? `${refusedSentence(refused)} ` : ""}The field list was refused on every try we could afford.`);
  const { rows, truncated } = read;
  const typeRead = read.columns.includes("DataType");
  const formulaRead = read.columns.includes("IsCalculated");
  const refusedColumns = refused.size ? refusedSentence(refused) : "";
  if (truncated) return fact(r, "open", `The field list for ${listed(objects)} was longer than we read (${rows.length} rows), so it wasn't compared.${refusedColumns ? ` ${refusedColumns}` : ""}`, { rows: rows.length });

  const tooling = new Map<string, Map<string, Particle>>(objects.map((o) => [o, new Map()]));
  let elsewhere = 0;
  for (const row of rows) {
    const own = tooling.get(String(row.EntityDefinition?.QualifiedApiName ?? ""));
    if (own && typeof row.QualifiedApiName === "string") own.set(row.QualifiedApiName, row);
    else elsewhere++;
  }
  const c = { onlyDescribe: 0, onlyTooling: 0, type: 0, typeUnknown: 0, formula: 0, same: 0, customDiffering: 0 };
  const named = new Set<string>();
  const unknownTypes = new Map<string, number>();
  let unknownOther = 0;
  const differs = (object: string, field: string): void => {
    if (isStandardName(field)) named.add(`${object}.${field}`);
    else c.customDiffering++;
  };
  for (const [object, fields] of described) {
    const particles = tooling.get(object)!;
    const inDescribe = new Set(fields.map((f) => f.name));
    for (const name of particles.keys()) {
      if (inDescribe.has(name)) continue;
      c.onlyTooling++;
      differs(object, name);
    }
    for (const f of fields) {
      const p = particles.get(f.name);
      if (!p) {
        c.onlyDescribe++;
        differs(object, f.name);
        continue;
      }
      if (!typeRead && !formulaRead) continue;
      let same = true;
      const types = typeRead ? typesOf(p.DataType) : [f.type.toLowerCase()];
      if (types === null) {
        // Not compared, so not a difference: the name is kept for the next guess.
        c.typeUnknown++;
        const name = unknownTypeName(p.DataType);
        if (name === null) unknownOther++;
        else unknownTypes.set(name, (unknownTypes.get(name) ?? 0) + 1);
      } else if (!types.includes(f.type.toLowerCase())) {
        c.type++;
        same = false;
      }
      if (formulaRead && (typeof p.IsCalculated !== "boolean" || p.IsCalculated !== f.calculated)) {
        c.formula++;
        same = false;
      }
      if (same) c.same++;
      else differs(object, f.name);
    }
  }
  const total = [...described.values()].reduce((n, f) => n + f.length, 0);
  const shown = [...named].sort();
  const standard = shown.length ? ` Standard fields differing: ${shown.slice(0, 10).join(", ")}${shown.length > 10 ? ` and ${shown.length - 10} more` : ""}.` : "";
  const parts = [
    `${c.onlyDescribe} only in the describe`,
    `${c.onlyTooling} only in EntityParticle`,
    ...(typeRead ? [`${c.type} of another type`] : []),
    ...(formulaRead ? [`${c.formula} with another formula flag`] : []),
    ...(typeRead ? [`${c.typeUnknown} whose type we couldn't compare`] : []),
  ];
  const detail = `Of ${total} fields the describe lists on ${listed([...described.keys()])}: ${parts.join(", ")}; ${c.customDiffering} of those differing are the org's own or a package's, counted and not named.${standard}${elsewhere ? ` ${elsewhere} rows named another object.` : ""} ${refusedColumns || "EntityParticle has no column we read for whether a field can be aggregated, so that stays the describe's."}`;
  // The most frequent first, so what is kept is what most needs a name.
  const kept = [...unknownTypes].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
  unknownOther += kept.slice(UNKNOWN_TYPES_KEPT).reduce((n, [, k]) => n + k, 0);
  const unknownObserved = typeRead && c.typeUnknown ? { ...Object.fromEntries(kept.slice(0, UNKNOWN_TYPES_KEPT).map(([name, k]) => [`unknownType ${name}`, k])), unknownTypeOther: unknownOther } : {};
  const observed = { fields: total, onlyInDescribe: c.onlyDescribe, onlyInTooling: c.onlyTooling, otherType: typeRead ? c.type : null, otherFormulaFlag: formulaRead ? c.formula : null, typeNotCompared: typeRead ? c.typeUnknown : null, customDiffering: c.customDiffering, columnsRefused: TYPE_COLUMNS.filter((t) => refused.has(t)).join(", ") || null, ...unknownObserved };
  const differed = c.onlyDescribe + c.onlyTooling + c.type + c.formula > 0;
  return fact(r, differed ? "contradicted" : refusedColumns || c.typeUnknown ? "open" : "confirmed", detail, observed);
}

/** (d): each countable field the describe marks not nillable, its COUNT against COUNT(Id), an object a query. */
async function requiredFields(client: SalesforceClient, described: Map<string, DescribeField[]>): Promise<Fact> {
  const r = READINGS.required;
  const plans = [...described].flatMap(([object, fields]) => {
    const required = fields.filter((f) => f.nillable === false && skipReason(f) === null).map((f) => f.name);
    return required.length ? [{ object, fields: required.slice(0, REQUIRED_MAX_FIELDS), left: Math.max(0, required.length - REQUIRED_MAX_FIELDS) }] : [];
  });
  if (plans.length === 0) return fact(r, "open", `The describe marks no field we'd count as not nillable on ${listed([...described.keys()])}, so there was nothing to compare.`, { compared: 0 });
  client.budget.assertCanSpend(plans.length);
  let answers: Awaited<ReturnType<typeof client.queryBatch<Record<string, unknown>>>>;
  try {
    answers = await client.queryBatch<Record<string, unknown>>(plans.map((p) => fillRateQuery(p.object, p.fields)));
  } finally {
    if (plans.length > 1) client.budget.recordCall(plans.length - 1);
  }
  let compared = 0;
  let differ = 0;
  let unread = plans.reduce((n, p) => n + p.left, 0);
  const refused: string[] = [];
  plans.forEach((p, i) => {
    const a = answers[i];
    if (!a?.ok) {
      unread += p.fields.length;
      refused.push(`${p.object}: ${a ? failure(a.error) : "no answer"}`);
      return;
    }
    const row = a.result.records[0] ?? {};
    const records = countOf(row.n);
    p.fields.forEach((_, j) => {
      const filled = countOf(row[`f${j}`]);
      if (records === null || filled === null) unread++;
      else {
        compared++;
        if (filled !== records) differ++;
      }
    });
  });
  const observed = { compared, differ, notCompared: unread };
  const tail = `${unread ? ` ${unread} not compared${refused.length ? ` (${refused.join("; ")})` : ""}.` : ""}`;
  if (compared === 0) return fact(r, "not_checked", `No required field's count came back.${tail}`, observed);
  if (differ === 0) return fact(r, "confirmed", `All ${compared} fields the describe marks not nillable were counted on every record.${tail}`, observed);
  return fact(r, "contradicted", `${differ} of ${compared} fields the describe marks not nillable were counted on fewer records than the object has.${tail}`, observed);
}
