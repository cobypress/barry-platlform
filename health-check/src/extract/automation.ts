import { classifyError, isUnavailable, NotInOrgError, SalesforceError, type MetadataMember } from "../salesforce/client.ts";
import { APEX_POINTER } from "../salesforce/refusal-words.ts";
import { redactSecrets } from "../privacy/secrets.ts";
import { scanApex, type ApexScan } from "./apex-scan.ts";
import { selectApexSource, type SourceRow } from "./apex-source.ts";
import { APEX_READING, readTouches, type ApexTouches } from "./apex-touches.ts";
import { orgExtractor, recordCountsExtractor } from "./configuration.ts";
import { indexReferences, parseMetadataBundle, type MetadataBundle, type ReferenceIndex } from "./metadata-parse.ts";
import { readBundleThroughTooling, ToolingGapError, TOOLING_PARTIAL_KEYS } from "./metadata-tooling.ts";
import { readableReason, readSoql, refusalReason, unavailable, type ExtractContext, type Extractor, type Sourced, type SourceInfo } from "./types.ts";

// Salesforce's wildcard for CustomObject brings custom objects only, so a standard
// object's rules are read only where the retrieve names it (DECISIONS.md 455).
// Every org has these four, so every retrieve names them.
export const RETRIEVED_STANDARD_OBJECTS = ["Account", "Contact", "Lead", "Opportunity"] as const;

// More standard objects, read for their validation rules and nothing else
// (DECISIONS.md 460). One is named only when the org's record counts list it, so
// we never ask for an object the org may not have.
export const FURTHER_STANDARD_OBJECTS = ["Case", "Campaign", "CampaignMember", "Contract", "Order", "OrderItem", "Quote", "QuoteLineItem", "OpportunityLineItem", "Product2", "Pricebook2", "PricebookEntry", "Asset", "Task", "Event", "User"] as const;

// One retrieve costs a few calls however many flows there are. The Tooling route
// is one call per flow, because a query can only return Metadata one row at a time.
export function retrieveTypes(further: readonly string[] = []): MetadataMember[] {
  return [
    { name: "Flow", members: ["*"] },
    { name: "Workflow", members: ["*"] },
    { name: "CustomObject", members: ["*", ...RETRIEVED_STANDARD_OBJECTS, ...further] },
    { name: "ApprovalProcess", members: ["*"] },
    { name: "AssignmentRules", members: ["Lead", "Case"] },
  ];
}

/** The further standard objects the record counts list by name, in the list's order. None when the counts couldn't be read. */
export function furtherObjects(counts: Sourced<Array<{ name: string; count: number }>>): string[] {
  if (counts.status !== "ok") return [];
  const listed = new Set(counts.data.map((c) => c.name));
  return FURTHER_STANDARD_OBJECTS.filter((o) => listed.has(o));
}

export const TOOLING_SOURCE: SourceInfo = { kind: "metadata", path: "Tooling API: FlowDefinition, Flow, WorkflowRule and its actions, ValidationRule, FieldDefinition, EntityParticle, RecordType" };

// A connection holding only Barometer Read Only can't use the Metadata API at
// all, so it reads the same bundle through Tooling instead (DECISIONS.md 73).
const needsWritePermission = (err: unknown): boolean => isUnavailable(err) && err.code === "INSUFFICIENT_ACCESS";

/** A retrieve's failure that makes narrowing it to the four objects worth saving for good (DECISIONS.md 702). */
const narrows = (err: unknown): err is SalesforceError => isUnavailable(err) || (err instanceof SalesforceError && err.code === "RETRIEVE_TIMEOUT");

// Why a retrieve naming further objects failed, kept before the retrieve of the
// four starts, so a run stopped at the budget during that one doesn't make the
// failing retrieve again when it resumes. It holds the objects named and the
// Salesforce error, nothing read from the org.
const FALLBACK_PARTIAL = "metadata-retrieve-fallback";
type Fallback = NonNullable<MetadataBundle["retrieveFallback"]>;

export const metadataExtractor: Extractor<Sourced<MetadataBundle>> = {
  id: "metadata",
  // 8: each flow keeps every way it starts (DECISIONS.md 446).
  // 9: validation rules on the further standard objects the org has (DECISIONS.md 460).
  // 10: numeric character references decoded, as the named entities are (DECISIONS.md 471).
  version: 10,
  partialKeys: [...TOOLING_PARTIAL_KEYS, FALLBACK_PARTIAL],
  async run(ctx) {
    const further = furtherObjects(ctx.get(recordCountsExtractor));
    const source: SourceInfo = { kind: "metadata", path: retrieveTypes().map((t) => t.name).join(", ") };
    const retrieve = async (named: readonly string[]): Promise<Sourced<MetadataBundle> & { status: "ok" }> => {
      const files = await ctx.client.retrieveMetadata(retrieveTypes(named));
      return { status: "ok", data: parseMetadataBundle(files, RETRIEVED_STANDARD_OBJECTS, named), source, truncated: false };
    };
    let retrieveError: unknown;
    // A resumed run whose wider retrieve already failed goes straight to the four.
    let first: Fallback | undefined = ctx.partial.read<Fallback>(FALLBACK_PARTIAL)[0];
    if (!first) {
      try {
        return await retrieve(further);
      } catch (err) {
        retrieveError = err;
      }
    }
    // We can't tell from here what Salesforce does with a retrieve naming an
    // object it won't give us, so a failure there is tried once more with the four
    // only. A connection refused the Metadata API isn't about the objects named,
    // and goes straight to Tooling. Anything not from Salesforce is thrown as before.
    // Saved only for Salesforce's answer about this retrieve, or a retrieve that
    // ran out of time, where narrowing helps: an outage or a one-off fault is
    // thrown, and the next delivery tries the wide retrieve again (DECISIONS.md 702).
    if (!first && further.length > 0 && narrows(retrieveError) && !needsWritePermission(retrieveError)) {
      // The code and its class, for us: Salesforce's message is kept nowhere.
      first = { named: further, reason: `${retrieveError.code.replace(/[^A-Za-z0-9_]/g, "").slice(0, 60)} (${classifyError(retrieveError).replace(/_/g, " ")})` };
      ctx.partial.append(FALLBACK_PARTIAL, [first]);
    }
    if (first) {
      try {
        const fallback = await retrieve([]);
        fallback.data.retrieveFallback = first;
        return fallback;
      } catch (err) {
        retrieveError = err;
      }
    }
    if (!needsWritePermission(retrieveError)) return unavailable(source, retrieveError);
    try {
      return { status: "ok", data: await readBundleThroughTooling(ctx), source: TOOLING_SOURCE, truncated: false };
    } catch (err) {
      const why = err instanceof ToolingGapError ? err.message : isUnavailable(err) ? refusalReason(err, "The same set-up through the Tooling API") : null;
      if (why === null) throw err;
      // Salesforce's own words for the first refusal are kept for us alone (DECISIONS.md 702).
      if (isUnavailable(retrieveError)) refusalReason(retrieveError, "The org's set-up from the Metadata API");
      // Named `.reason`, so the words before it are known as ours and a refusal sentence after them is too (DECISIONS.md 702).
      const tooling = { reason: why };
      // An edition with no Metadata API was never asked, so nothing refused it (DECISIONS.md 710).
      if (retrieveError instanceof NotInOrgError) return { status: "unavailable", reason: `Professional Edition only opens the Metadata API to security-reviewed apps, and reading the same through the Tooling API didn't work either: ${tooling.reason}`, source: TOOLING_SOURCE };
      return { status: "unavailable", reason: `The Metadata API refused this connection, and reading the same through the Tooling API didn't work either: ${tooling.reason}`, source: TOOLING_SOURCE };
    }
  },
};

// The body isn't kept, so what rules need from it is worked out here: whether it
// has any comment, whether it's a test, what the scan finds, and what it touches
// for the org's documents (DECISIONS.md 456). Null when the body is hidden.
type CodeFacts = {
  commented: boolean | null;
  isTest: boolean;
  scan: ApexScan | null;
  /** Undefined in a checkpoint from before it was read, which says "not read", not "touches nothing". */
  touches?: ApexTouches | null;
};
export type ApexClassRow = { Id: string; Name: string; ApiVersion: number; Status: string; LengthWithoutComments: number } & CodeFacts;
/** When a trigger runs (Object Reference, API 68.0). Undefined in a checkpoint from before they were read. */
export type TriggerUsage = { UsageBeforeInsert?: boolean; UsageBeforeUpdate?: boolean; UsageBeforeDelete?: boolean; UsageAfterInsert?: boolean; UsageAfterUpdate?: boolean; UsageAfterDelete?: boolean; UsageAfterUndelete?: boolean };
export type ApexTriggerRow = { Id: string; Name: string; TableEnumOrId: string; ApiVersion: number; Status: string; LengthWithoutComments?: number } & TriggerUsage & CodeFacts;
export type ClassCoverage = { name: string; covered: number; uncovered: number };

/** When a class or trigger was last changed and by whom, as Salesforce held it when the step read (DECISIONS.md 473). */
export type LastChange = {
  /** LastModifiedDate, as Salesforce gives it. */
  at: string | null;
  byId: string | null;
  /** LastModifiedBy.Name: who changed it, for a user the run's user list doesn't hold. */
  byName: string | null;
};

/**
 * Each class's or trigger's last change, by its Id, or why it wasn't read:
 * Salesforce refused the read with these fields, and the step read once more
 * without them. The reason is Salesforce's, and stays in the run folder.
 */
export type LastChanged = { status: "read"; byRow: Record<string, LastChange> } | { status: "refused"; reason: string };

export type ApexData = {
  classes: Sourced<ApexClassRow[]>;
  triggers: Sourced<ApexTriggerRow[]>;
  orgCoverage: Sourced<Array<{ PercentCovered: number | null }>>;
  classCoverage: Sourced<ClassCoverage[]>;
  references: ReferenceIndex;
  /**
   * For the customer's own documents only. Kept apart from the rows, so no rule
   * can read a date or a name from what it scans. Undefined in a checkpoint
   * from before version 10.
   */
  lastChanged?: { classes: LastChanged; triggers: LastChanged };
  /**
   * Which reading of the code made what the org's handbook keeps of each class
   * and trigger (DECISIONS.md 484), stamped as the step reads. Undefined in a
   * checkpoint read before it was kept, which the handbook says as null.
   */
  handbookReading?: number;
};

// Bodies are scanned for references here and then dropped, so code never sits
// in a checkpoint. A comment is one outside a string, so a URL isn't one (DECISIONS.md 174).

function stripBodies<R extends { Name: string; Body?: string }>(rows: Sourced<R[]>, prefix: string, references: ReferenceIndex): Sourced<Array<Omit<R, "Body"> & CodeFacts>> {
  if (rows.status !== "ok") return rows;
  const data = rows.data.map(({ Body, ...row }) => {
    if (Body) indexReferences(references, redactSecrets(Body), `${prefix}/${row.Name}`);
    const readable = Boolean(Body) && Body !== "(hidden)";
    const scan = readable ? scanApex(Body!) : null;
    return { ...row, commented: scan ? scan.commented : null, isTest: readable && /@isTest/i.test(Body!), scan, touches: readTouches(Body) };
  });
  return { ...rows, data };
}

/** Each row's body beside the scan stripBodies made from it, row for row, for the code kept for Claude's summaries. */
function sourceRows(kind: SourceRow["kind"], read: Sourced<Array<{ Name: string; Body?: string; LengthWithoutComments?: number }>>, stripped: Sourced<Array<CodeFacts>>): SourceRow[] {
  if (read.status !== "ok" || stripped.status !== "ok") return [];
  return read.data.map((row, i) => ({ kind, name: row.Name, length: row.LengthWithoutComments, body: row.Body, scan: stripped.data[i]!.scan }));
}

const LAST_CHANGE_FIELDS = "LastModifiedDate, LastModifiedById, LastModifiedBy.Name";
type LastChangeFields = { LastModifiedDate?: string | null; LastModifiedById?: string | null; LastModifiedBy?: { Name?: string | null } | null };

// Which reads Salesforce refused with the last-changed fields, kept before the
// read without them starts, so a run stopped at the budget during that one
// doesn't make the refused read again when it resumes. It holds the object and
// Salesforce's reason, nothing read from the org.
const REFUSED_PARTIAL = "apex-last-changed-refused";
type Refused = { object: string; reason: string };

/** The rows as they were before the fields were read, so the rules and the scan see exactly what they did. */
function withoutLastChange<R extends LastChangeFields>(rows: Sourced<R[]>): Sourced<Array<Omit<R, keyof LastChangeFields>>> {
  if (rows.status !== "ok") return rows;
  return { ...rows, data: rows.data.map(({ LastModifiedDate: _at, LastModifiedById: _by, LastModifiedBy: _name, ...row }) => row) };
}

/**
 * Reads the classes or the triggers with when each was last changed and by
 * whom (DECISIONS.md 473), or once more without those if Salesforce refuses
 * them: the Apex findings must never be lost for a line in a document.
 * `fields` are the read's own, and Body comes last, as it always has.
 */
async function readApex<R extends { Id: string }>(ctx: ExtractContext, object: "ApexClass" | "ApexTrigger", fields: string): Promise<{ rows: Sourced<Array<R & { Body?: string }>>; lastChanged: LastChanged }> {
  const query = (withLastChange: boolean): string => `SELECT ${fields}${withLastChange ? `, ${LAST_CHANGE_FIELDS}` : ""}, Body FROM ${object} WHERE NamespacePrefix = null`;
  // A resumed run whose read was refused goes straight to the read without them.
  let refused = ctx.partial.read<Refused>(REFUSED_PARTIAL).find((r) => r.object === object);
  if (!refused) {
    const read = await readSoql<R & { Body?: string } & LastChangeFields>(ctx, query(true));
    if (read.status === "ok") {
      const byRow: Record<string, LastChange> = {};
      for (const row of read.data) byRow[row.Id] = { at: row.LastModifiedDate ?? null, byId: row.LastModifiedById ?? null, byName: row.LastModifiedBy?.Name ?? null };
      return { rows: withoutLastChange(read) as Sourced<Array<R & { Body?: string }>>, lastChanged: { status: "read", byRow } };
    }
    refused = { object, reason: read.reason };
    ctx.partial.append(REFUSED_PARTIAL, [refused]);
  }
  // Stripped here too, so the step's output is the same whatever a refusing org sends.
  const rows = withoutLastChange(await readSoql<R & { Body?: string } & LastChangeFields>(ctx, query(false))) as Sourced<Array<R & { Body?: string }>>;
  return { rows, lastChanged: { status: "refused", reason: refused.reason } };
}

/**
 * Whether a read of ApexClass or ApexTrigger was refused because the org's
 * edition has no Apex of its own: refused as not available, on an org read as
 * Professional Edition. The Apex step and the code-lint step both ask it (DECISIONS.md 710, 823).
 */
export const apexRefusedByEdition = <T>(edition: string | undefined, rows: Sourced<T>): rows is Extract<Sourced<T>, { status: "unavailable" }> =>
  rows.status === "unavailable" && edition === "Professional Edition" && /isn't available in this org/.test(rows.reason);

export const apexExtractor: Extractor<ApexData> = {
  id: "apex",
  // 9: queries in loops count the WithBinds forms and cursors (DECISIONS.md 470).
  // 10: when each class and trigger was last changed, and by whom (DECISIONS.md 473).
  version: 10,
  partialKeys: [REFUSED_PARTIAL],
  async run(ctx) {
    // With the switch on, a step that runs again never leaves an earlier read's code behind.
    ctx.apexSource?.clear();
    const references: ReferenceIndex = { users: {}, fields: {} };
    // Through REST, not Tooling: a user with View Setup but not Author Apex gets
    // INVALID_TYPE from Tooling's ApexClass, and reads REST's with the same
    // fields, body included (DECISIONS.md 73).
    const classes = await readApex<Omit<ApexClassRow, keyof CodeFacts>>(ctx, "ApexClass", "Id, Name, ApiVersion, Status, LengthWithoutComments");
    // Through REST, not Tooling: the Tooling reference doesn't list Name,
    // TableEnumOrId or NamespacePrefix on ApexTrigger, and the Object Reference does.
    const triggers = await readApex<Omit<ApexTriggerRow, keyof CodeFacts>>(
      ctx,
      "ApexTrigger",
      "Id, Name, TableEnumOrId, ApiVersion, Status, LengthWithoutComments, UsageBeforeInsert, UsageBeforeUpdate, UsageBeforeDelete, UsageAfterInsert, UsageAfterUpdate, UsageAfterDelete, UsageAfterUndelete",
    );
    const orgCoverage = await readSoql<{ PercentCovered: number | null }>(ctx, "SELECT PercentCovered FROM ApexOrgWideCoverage", { api: "tooling" });
    const rawCoverage = await readSoql<{ ApexClassOrTrigger: { Name: string } | null; NumLinesCovered: number; NumLinesUncovered: number }>(
      ctx,
      "SELECT ApexClassOrTrigger.Name, NumLinesCovered, NumLinesUncovered FROM ApexCodeCoverageAggregate",
      { api: "tooling" },
    );
    const classCoverage: Sourced<ClassCoverage[]> =
      rawCoverage.status === "ok"
        ? {
            ...rawCoverage,
            data: rawCoverage.data.map((r) => ({ name: r.ApexClassOrTrigger?.Name ?? "Unknown", covered: r.NumLinesCovered ?? 0, uncovered: r.NumLinesUncovered ?? 0 })),
          }
        : rawCoverage;
    // Professional Edition has no Apex, so "isn't available" is the answer, not a
    // gap. A real one read as if the check had failed.
    const org = ctx.get(orgExtractor);
    const edition = org?.status === "ok" ? org.data[0]?.OrganizationType : undefined;
    const noApex = <T>(rows: Sourced<T>): Sourced<T> => (apexRefusedByEdition(edition, rows) ? { ...rows, reason: APEX_POINTER } : rows);
    const classRows = stripBodies(classes.rows, "ApexClass", references);
    const triggerRows = stripBodies(triggers.rows, "ApexTrigger", references);
    // Kept only once every page of both is read, so a step stopped part way and
    // resumed keeps exactly what an unstopped one would (DECISIONS.md 491).
    ctx.apexSource?.keep(selectApexSource([...sourceRows("class", classes.rows, classRows), ...sourceRows("trigger", triggers.rows, triggerRows)]));
    return {
      classes: noApex(classRows) as Sourced<ApexClassRow[]>,
      triggers: noApex(triggerRows) as Sourced<ApexTriggerRow[]>,
      orgCoverage,
      classCoverage,
      references,
      lastChanged: { classes: classes.lastChanged, triggers: triggers.lastChanged },
      handbookReading: APEX_READING,
    };
  },
};

export type CronRow = { Id: string; OwnerId: string; State: string; CronJobDetail: { Name: string; JobType: string } | null };

export const scheduledJobsExtractor: Extractor<Sourced<CronRow[]>> = {
  id: "scheduled-jobs",
  version: 1,
  run: (ctx) => readSoql<CronRow>(ctx, "SELECT Id, OwnerId, State, CronJobDetail.Name, CronJobDetail.JobType FROM CronTrigger WHERE State NOT IN ('DELETED', 'COMPLETE')"),
};
