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

/** Composite batches read for (a): three, so other traffic in the org shows as a disagreement. */
export const CHARGE_ROUNDS = 3;
/** The counts in each of (a)'s batches: the fill-rate step's batch. */
const CHARGE_COUNTS = FILL_RATE_BATCH;
/** (b)'s sizes, before "all": fewer where the object has fewer. */
export const QUERY_SIZES = [100, 200] as const;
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
 * the core four's describes, (a)'s three batches of five, (b)'s three queries,
 * (c)'s field list and its retries as FIELD_LIST_MAX_CALLS allows, and (d)'s
 * four counts. Salesforce's /limits, read before each of (a)'s batches, costs
 * none. A busy answer (429 or 5xx) sent again, or a request sent again after a
 * token refresh, is charged and is not in this bound.
 */
export const FILL_RATE_FACTS_MAX_CALLS = CORE_OBJECTS.length + CHARGE_ROUNDS * CHARGE_COUNTS + QUERY_SIZES.length + 1 + FIELD_LIST_MAX_CALLS + CORE_OBJECTS.length;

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

type Reading = { id: string; question: string; says: string };

const READINGS = {
  charge: { id: "fill-cost.batch-charge", question: "fill-cost.a", says: "Salesforce charges a composite batch of five queries as five calls against the daily API limit, as the engine charges it." },
  size: { id: "fill-cost.query-size", question: "fill-cost.b", says: "Salesforce accepts 100, 200 and all of an object's countable fields' counts in one query sent as a composite subrequest." },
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
  if (read.length === 0) return fact(r, "not_checked", `No batch gave Salesforce's usage figure before and after it${why}.`, observed);
  if (read.length < moved.length || new Set(read).size > 1) {
    return fact(r, "open", `Not settled: the three batches of ${counts.length} counts moved Salesforce's usage figure by ${listed(shown)}${why}. Other traffic in the org moves it too.`, observed);
  }
  const each = read[0]!;
  if (each === counts.length) return fact(r, "confirmed", `Each of three batches of ${counts.length} counts moved Salesforce's usage figure by ${each}: five calls a batch.`, observed);
  if (each === 1) return fact(r, "contradicted", `Each of three batches of ${counts.length} counts moved Salesforce's usage figure by 1, not ${counts.length}: one call a batch.`, observed);
  // Neither answer the question allows: the figure says something we don't understand yet, so it settles nothing.
  const moved0 = each === 0 ? " Salesforce's usage figure did not move." : "";
  return fact(r, "open", `Not settled: each of three batches of ${counts.length} counts moved Salesforce's usage figure by ${listed(shown)}, neither 1 nor ${counts.length}.${moved0}`, observed);
}

/** (b): on the core object with the most countable fields, a query each of 100, 200 and all of them, one per composite call. */
async function querySize(client: SalesforceClient, described: Map<string, DescribeField[]>): Promise<Fact> {
  const r = READINGS.size;
  const countable = [...described].map(([object, fields]) => ({ object, fields: fields.filter((f) => skipReason(f) === null).map((f) => f.name) }));
  const widest = countable.reduce((a, b) => (b.fields.length > a.fields.length ? b : a));
  const all = widest.fields.length;
  if (all === 0) return fact(r, "not_checked", `None of the core objects has a field we'd count.`);
  const sizes = [...new Set([...QUERY_SIZES, all].map((s) => Math.min(s, all)))].sort((a, b) => a - b);
  const results: Array<{ size: number; answer: string; accepted: boolean | null }> = [];
  for (const size of sizes) {
    try {
      client.budget.assertCanSpend(1);
      const [answer] = await client.queryBatch<Record<string, unknown>>([fillRateQuery(widest.object, widest.fields.slice(0, size))]);
      if (!answer) results.push({ size, answer: "no answer", accepted: null });
      else if (answer.ok) results.push({ size, answer: "accepted", accepted: true });
      else results.push({ size, answer: `refused with ${/^[A-Z][A-Z0-9_]{0,59}$/.test(answer.error.code) ? answer.error.code : "a code we don't recognise"}`, accepted: false });
    } catch (err) {
      results.push({ size, answer: failure(err), accepted: null });
    }
  }
  // Each query is the fill-rate step's own: COUNT(Id) for the records first, then the field counts.
  const observed = { object: widest.object, countable: all, withRecordCount: true, ...Object.fromEntries(results.map((x) => [`fieldCounts${x.size}`, x.accepted === null ? null : x.accepted ? "accepted" : x.answer.replace(/^refused with /, "")])) };
  const asked = all < QUERY_SIZES.at(-1)! ? ` ${widest.object} has ${all} countable fields, so ${listed(sizes)} were tried.` : "";
  const detail = `${widest.object}, each query with the record count as well: ${results.map((x) => `${x.size} field counts ${x.answer}`).join("; ")}.${asked}`;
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

/** The describe types a DataType stands for, or null when we don't know it. A formula's is its result's. */
function typesOf(dataType: unknown): readonly string[] | null {
  if (typeof dataType !== "string") return null;
  const formula = /^Formula\s*\(([^)]+)\)$/.exec(dataType.trim());
  const name = (formula ? formula[1]! : dataType).replace(/\(.*$/, "").trim();
  return DESCRIBE_TYPES[name] ?? null;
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
      const types = typeRead ? typesOf(p.DataType) : [f.type];
      if (types === null) c.typeUnknown++;
      else if (!types.includes(f.type)) {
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
  const observed = { fields: total, onlyInDescribe: c.onlyDescribe, onlyInTooling: c.onlyTooling, otherType: typeRead ? c.type : null, otherFormulaFlag: formulaRead ? c.formula : null, typeNotCompared: typeRead ? c.typeUnknown : null, customDiffering: c.customDiffering, columnsRefused: TYPE_COLUMNS.filter((t) => refused.has(t)).join(", ") || null };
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
