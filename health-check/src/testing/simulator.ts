import { XMLParser } from "fast-xml-parser";
import { strToU8, zipSync } from "fflate";
import type { Transport, TransportRequest, TransportResponse } from "../salesforce/transport.ts";
import { entityDecoder } from "../extract/metadata-parse.ts";
import * as org from "./synthetic-org.ts";

// Answers requests the way Salesforce would, from the synthetic org. It sits
// behind the real client and allowlist, so nothing about them is mocked. It's
// also strict: SOQL it doesn't recognise gets a 400, as a real org would give.

export type SimulatorOptions = {
  dailyLimit?: number;
  used?: number;
  /** Fail a query whose text matches, to imitate a permission or feature gap. */
  failQuery?: (soql: string) => { errorCode: string; message: string } | null;
  /** Fields this org doesn't have, by object. Describe leaves them out, and a query that names one fails as a real org would. */
  dropFields?: Record<string, string[]>;
  /**
   * Answers as Salesforce answered a user holding only Barometer Read Only on
   * bc-hc-dev (DECISIONS.md 60 and 68): no Metadata API, no Tooling ApexClass,
   * coverage or CustomObject, no AuthProvider, a COUNT() of every visible report
   * for the allPrivate scope and INVALID_QUERY_SCOPE for its rows, and no access
   * to custom objects' records.
   */
  readOnly?: boolean;
  /** Return a Tooling item with a null Metadata, for the single-row query that matches. */
  withholdMetadata?: (soql: string) => boolean;
  /** Refuse a Metadata API retrieve whose request body matches, with this SOAP fault. */
  failRetrieve?: (body: string) => { faultCode: string; message: string } | null;
  /** The day's async Apex allowance, as /limits reports it. The synthetic org's own by default, and null leaves it out. */
  asyncApex?: { Max: number; Remaining: number } | null;
  /** Data and file storage, as /limits reports them. The synthetic org's own by default. */
  storage?: typeof org.STORAGE_LIMITS;
  /** More /limits entries, beside the four the synthetic org reports: a test's own names, never claimed as Salesforce's. */
  extraLimits?: Record<string, unknown>;
  /**
   * Organization.OrganizationType as the org answers it (DECISIONS.md 710): the
   * synthetic org's "Enterprise Edition" by default, another edition's name, or
   * null for a row without the field.
   */
  organizationType?: string | null;
  /** False for an org without Salesforce CPQ: no SBQQ licence, and its objects can't be described. */
  cpq?: boolean;
  /** False for an org without Account Engagement: no pi licence, and none of its fields on Lead. */
  pardot?: boolean;
  /** Objects this org doesn't have, or the user can't see: describe-global leaves them out, and describing or querying one fails as Salesforce does. */
  missingObjects?: string[];
  /** Package namespaces whose PackageLicense row this org lacks, though their objects and fields are there. */
  unlicensed?: string[];
  /** The org's records, where they're many: the synthetic org's by default, or a bigger org's (scale-org.ts). */
  records?: OrgRecords;
  /**
   * Rows a query page holds, as Salesforce's 2,000: more come through
   * nextRecordsUrl, and a composite subrequest says there are more and stops.
   * Left out, every query is answered in one page, as the recordings were made.
   */
  pageSize?: number;
  /** The Setup Audit Trail's rows: the synthetic org's by default, or a test's own, such as a change no user made. */
  setupAudit?: Array<Record<string, unknown>>;
  /** The Apex classes: the synthetic org's by default, or a test's own, such as one changed by a user nobody can name. */
  apexClasses?: Array<Record<string, unknown>>;
  /**
   * Deals edited since in a field no history row tracks, such as a description,
   * by id, with when (in the synthetic org's "+0000" text). None by default.
   */
  editedAt?: Record<string, string>;
  /** The record types the data API lists: the synthetic org's by default, or a test's own. */
  recordTypes?: org.RecordTypeRecord[];
  /** Every object's records by type and when they were made, for a test. By default deals and cases are counted from their rows, and the rest from the synthetic org's groups. */
  recordTypeGroups?: Record<string, org.RecordTypeGroup[]>;
  /**
   * The connected user's (org.CONNECTED_USER's) access, for record-type use
   * (DECISIONS.md 498): View All Data, and the objects they hold View All
   * Records on. An admin's by default, or on readOnly Barometer Read Only's six
   * objects and no View All Data. Any other user has no assignments we can see.
   * `session` is one more set the user holds that has to be activated in a
   * session (DECISIONS.md 499): a read that doesn't leave out
   * HasActivationRequired sets gets its permissions too.
   */
  access?: { viewAllData: boolean; viewAllRecords: string[]; session?: { viewAllData: boolean; viewAllRecords: string[] } };
  /**
   * How the Connect REST API's Organization resource answers (DECISIONS.md 740).
   * NOT VERIFIED: the real shape is to be read off the first real run's log
   * (docs/QUESTIONS.md), so each variant is a shape we might meet, not one we
   * know. "top" by default. `multiCurrency` is the org's own: false where the
   * Organization query answers INVALID_FIELD (dropFields), true otherwise.
   */
  orgSettings?: OrgSettingsVariant;
  /** The code the settings name: the synthetic org's GBP by default. */
  orgSettingsCurrency?: string;
  /**
   * How far a composite batch moves the usage header, given its subrequests and
   * which composite call of the org's it is (1 first). One by default, as for
   * any call. `hc facts` reads it (DECISIONS.md 802): what Salesforce charges is
   * the question, so a test chooses.
   */
  compositeCharge?: (subrequests: number, call: number) => number;
  /** The most COUNT() expressions one query may hold, and the code past it. No limit by default. NOT VERIFIED: the real limit is the question (DECISIONS.md 802). */
  maxCountsPerQuery?: { limit: number; errorCode: string };
  /** Fields the describe marks not nillable, by object. None by default. */
  requiredFields?: Record<string, string[]>;
  /**
   * EntityParticle's rows with DataType and IsCalculated, for a test to change:
   * by default one for each field the describe lists, of the type the describe
   * gives. NOT VERIFIED: the real columns and their values are the question.
   */
  fieldList?: (rows: Json[]) => Json[];
};

/** A shape the Connect API's Organization answer might take (DECISIONS.md 740), or a way it might fail. */
export const ORG_SETTINGS_VARIANTS = ["top", "features", "both", "both_disagree", "multi_true", "multi_absent", "off_list", "404", "403", "500", "not_json", "hang"] as const;
export type OrgSettingsVariant = (typeof ORG_SETTINGS_VARIANTS)[number];

/** The parts of an org that grow with it. A scale test swaps them for a generated org's (src/testing/scale-org.ts). */
export type OrgRecords = {
  users: typeof org.usersTable;
  supportUsers: typeof org.supportUsers;
  loginHistory: typeof org.LOGIN_HISTORY;
  permissionAssignments: typeof org.PERMISSION_ASSIGNMENTS;
  pipeline: typeof org.pipeline;
  priorWins: typeof org.PRIOR_WINS;
  activity: typeof org.activity;
  wonAccounts: typeof org.WON_ACCOUNTS;
  leadFunnel: typeof org.leadFunnel;
  leads: typeof org.LEADS;
  staleLeadRows: typeof org.STALE_LEAD_ROWS;
  contacts: typeof org.CONTACTS;
  contactsNoAccount: typeof org.CONTACTS_NO_ACCOUNT;
  contactsNoEmail: typeof org.CONTACTS_NO_EMAIL;
  supportCases: typeof org.supportCases;
  cpqQuotes: typeof org.CPQ_QUOTES;
  cpqApprovals: typeof org.CPQ_APPROVALS;
  cpqContracts: typeof org.CPQ_CONTRACTS;
  pardotCounts: typeof org.PARDOT_COUNTS;
  pardotOpenLeads: typeof org.PARDOT_OPEN_LEADS;
  recordTotals: typeof org.RECORD_TOTALS;
  recordCounts: typeof org.RECORD_COUNTS;
  ownership: typeof org.OWNERSHIP;
  forecastItems: typeof org.FORECAST_ITEMS;
  forecastFacts: typeof org.FORECAST_FACTS;
  /** The org's case statuses, for a constructed case org (DECISIONS.md 776); absent, the synthetic org's own. */
  caseStatuses?: Array<{ ApiName: string; MasterLabel: string | null; IsClosed: boolean }>;
};

export const SYNTHETIC_RECORDS: OrgRecords = {
  users: org.usersTable,
  supportUsers: org.supportUsers,
  loginHistory: org.LOGIN_HISTORY,
  permissionAssignments: org.PERMISSION_ASSIGNMENTS,
  pipeline: org.pipeline,
  priorWins: org.PRIOR_WINS,
  activity: org.activity,
  wonAccounts: org.WON_ACCOUNTS,
  leadFunnel: org.leadFunnel,
  leads: org.LEADS,
  staleLeadRows: org.STALE_LEAD_ROWS,
  contacts: org.CONTACTS,
  contactsNoAccount: org.CONTACTS_NO_ACCOUNT,
  contactsNoEmail: org.CONTACTS_NO_EMAIL,
  supportCases: org.supportCases,
  cpqQuotes: org.CPQ_QUOTES,
  cpqApprovals: org.CPQ_APPROVALS,
  cpqContracts: org.CPQ_CONTRACTS,
  pardotCounts: org.PARDOT_COUNTS,
  pardotOpenLeads: org.PARDOT_OPEN_LEADS,
  recordTotals: org.RECORD_TOTALS,
  recordCounts: org.RECORD_COUNTS,
  ownership: org.OWNERSHIP,
  forecastItems: org.FORECAST_ITEMS,
  forecastFacts: org.FORECAST_FACTS,
};

type Json = Record<string, unknown>;

function jsonResponse(status: number, body: unknown, limitInfo: string): TransportResponse {
  return { status, header: (name) => (name.toLowerCase() === "sforce-limit-info" ? limitInfo : null), text: JSON.stringify(body) };
}

/** A describe type as EntityParticle's DataType might show it (DECISIONS.md 802). NOT VERIFIED: made to look like Setup's names. */
function dataTypeOf(f: Json): string {
  const shown: Record<string, string> = { string: "Text(255)", picklist: "Picklist", id: "Lookup()", reference: "Lookup(User)", email: "Email", currency: "Currency(16, 2)", boolean: "Checkbox", textarea: "Long Text Area(32000)", double: "Number(18, 0)", date: "Date", datetime: "Date/Time" };
  const type = shown[f.type as string] ?? "Text(255)";
  return f.calculated === true ? `Formula (${type.replace(/\(.*$/, "")})` : type;
}

function page(records: unknown[]): Json {
  return { totalSize: records.length, done: true, records };
}

const reject = (errorCode: string, message: string) => ({ error: { errorCode, message } });
const unsupported = (object: string) => reject("INVALID_TYPE", `sObject type '${object}' is not supported.`);

/** The instant a query's `field >= ...` asks from, as the "+0000" text the synthetic org stores. Empty when it asks from nothing. */
function since(soql: string, field: string): string {
  const value = new RegExp(`\\b${field}\\s*>=\\s*(\\S+?)\\)?(?:\\s|$)`).exec(soql)?.[1];
  return value ? new Date(value).toISOString().replace("Z", "+0000") : "";
}

/** The instant a query's `field <= ...` reads to, in the same text. Past every date when it gives no end. */
function until(soql: string, field: string): string {
  const value = new RegExp(`\\b${field}\\s*<=\\s*(\\S+?)\\)?(?:\\s|$)`).exec(soql)?.[1];
  return value ? new Date(value).toISOString().replace("Z", "+0000") : "\uffff";
}

/** Whether a stored date is inside the query's window on that field, at both ends (DECISIONS.md 480). */
const within = (value: string | null | undefined, soql: string, field: string): boolean => !!value && value >= since(soql, field) && value <= until(soql, field);

/**
 * Rows up to the query's end on a field, for reads the simulator doesn't filter
 * by their start: what Salesforce holds now can be later than the run, and a
 * read that ends at the run's date mustn't see it. A row without the field
 * passes, as the synthetic org leaves some dates out.
 */
const upTo = <T>(rows: T[], soql: string, field: string): T[] => {
  const end = until(soql, field);
  return rows.filter((r) => {
    const value = (r as Record<string, unknown>)[field];
    return typeof value !== "string" || value <= end;
  });
};

/** The quoted names in a SOQL list, unescaped. */
const quoted = (list: string | undefined): Set<string> => new Set([...(list ?? "").matchAll(/'((?:[^'\\]|\\.)*)'/g)].map((m) => m[1]!.replace(/\\(.)/g, "$1")));

const LONDON = new Intl.DateTimeFormat("en-GB", { timeZone: "Europe/London", year: "numeric", month: "numeric" });
/** Year and month in the synthetic org's zone, as CALENDAR_MONTH(convertTimezone(...)) gives them. */
function londonMonth(value: string): [number, number] {
  const parts = Object.fromEntries(LONDON.formatToParts(new Date(value.replace("+0000", "Z"))).map((p) => [p.type, p.value]));
  return [Number(parts.year), Number(parts.month)];
}

// The Tooling view of the synthetic org's metadata, built from the same files the
// retrieve returns, so the two routes can be compared. Values stay strings, as
// the XML parser gives them; real Tooling sends booleans and numbers, and the
// engine reads both. Character references decode with the retrieve parser's own
// decoder, so a value reads the same by either route (DECISIONS.md 476).
export const toolingParser = new XMLParser({
  ignoreAttributes: true,
  parseTagValue: false,
  isArray: (name) => ["rules", "actions", "workflowTimeTriggers", "validationRules", "fields", "recordCreates", "recordUpdates", "recordDeletes", "actionCalls", "loops", "recordTypes"].includes(name),
  entityDecoder,
});

type ToolingItem = { Id: string; FullName: string; Metadata: Json };

function buildToolingModel() {
  const items = new Map<string, ToolingItem>();
  const flowDefinitions: Json[] = [];
  const workflowRules: Json[] = [];
  const validationRules: Json[] = [];
  const fields: Json[] = [];
  const recordTypes: Json[] = [];
  const objectIds = new Map(org.CUSTOM_OBJECTS.map((o) => [`${o.DeveloperName}__c`, o.Id.slice(0, 15)]));
  let n = 0;
  for (const [path, xml] of Object.entries(org.METADATA_FILES).sort(([a], [b]) => a.localeCompare(b))) {
    const parsed = toolingParser.parse(xml) as Record<string, Json>;
    if (path.startsWith("flows/")) {
      const name = path.slice(6).replace(/\.flow$/, "");
      const flow = parsed.Flow!;
      const version = org.sfId("301", ++n);
      flowDefinitions.push({ Id: org.sfId("300", n), DeveloperName: name, ActiveVersionId: flow.status === "Active" ? version : null, LatestVersionId: version, NamespacePrefix: null });
      items.set(version, { Id: version, FullName: name, Metadata: flow });
    } else if (path.startsWith("workflows/")) {
      const object = path.slice(10).replace(/\.workflow$/, "");
      for (const rule of ((parsed.Workflow?.rules ?? []) as Json[])) {
        const id = org.sfId("01Q", ++n);
        workflowRules.push({ Id: id, Name: rule.fullName, TableEnumOrId: object, NamespacePrefix: null });
        items.set(id, { Id: id, FullName: `${object}.${String(rule.fullName)}`, Metadata: rule });
      }
    } else if (path.startsWith("objects/")) {
      const object = path.slice(8).replace(/\.object$/, "");
      const definition = parsed.CustomObject ?? {};
      for (const rule of ((definition.validationRules ?? []) as Json[])) {
        const id = org.sfId("03d", ++n);
        validationRules.push({ Id: id, ValidationName: rule.fullName, Active: rule.active === "true", Description: rule.description ?? null, EntityDefinitionId: objectIds.get(object) ?? object, NamespacePrefix: null });
        items.set(id, { Id: id, FullName: `${object}.${String(rule.fullName)}`, Metadata: rule });
      }
      for (const field of ((definition.fields ?? []) as Json[])) {
        fields.push({ EntityDefinition: { QualifiedApiName: object }, QualifiedApiName: field.fullName, Description: field.description ?? null, InlineHelpText: field.inlineHelpText ?? null, NamespacePrefix: null });
      }
      for (const type of ((definition.recordTypes ?? []) as Json[])) {
        recordTypes.push({ Id: org.sfId("012", ++n), Name: type.label, SobjectType: object, IsActive: type.active === "true", NamespacePrefix: null });
      }
    }
  }
  const entities = [
    ...["Account", "Contact", "Lead", "Opportunity", "Case", "Task", "Event"].map((name) => ({ DurableId: name, QualifiedApiName: name, NamespacePrefix: null })),
    ...org.CUSTOM_OBJECTS.map((o) => ({ DurableId: o.Id.slice(0, 15), QualifiedApiName: `${o.NamespacePrefix ? `${o.NamespacePrefix}__` : ""}${o.DeveloperName}__c`, NamespacePrefix: o.NamespacePrefix })),
    // Kinds the custom object list must leave out.
    { DurableId: org.sfId("01I", 90).slice(0, 15), QualifiedApiName: "Routing_Setting__mdt", NamespacePrefix: null },
    { DurableId: org.sfId("01I", 91).slice(0, 15), QualifiedApiName: "Order_Placed__e", NamespacePrefix: null },
  ];
  const approvals = Object.keys(org.METADATA_FILES).filter((p) => p.startsWith("approvalProcesses/")).map((_, i) => ({ Id: org.sfId("04a", i + 1) }));
  return { items, flowDefinitions, workflowRules, validationRules, fields, recordTypes, entities, approvals };
}

const TOOLING = buildToolingModel();

/** What a report's describe would say, from its retrieved definition. The report type offers fields the report doesn't use. */
function reportDescribe(id: string): Json | null {
  const report = org.REPORTS.find((r) => r.Id === id || r.Id.slice(0, 15) === id);
  const xml = report ? org.REPORT_FILES[`reports/${report.FolderName}/${report.DeveloperName}.report`] : undefined;
  if (!report || !xml) return null;
  const parsed = (toolingParser.parse(xml) as { Report: Json }).Report;
  const columns = [parsed.columns ?? []].flat() as Json[];
  const criteria = [((parsed.filter as Json | undefined)?.criteriaItems) ?? []].flat() as Json[];
  return {
    reportMetadata: { id: report.Id, name: parsed.name, detailColumns: columns.map((c) => c.field), reportFilters: criteria.map((c) => ({ column: c.column, operator: "equals", value: c.value })) },
    reportTypeMetadata: { categories: [{ label: "Opportunity", columns: { "Opportunity.Deal_Score__c": { label: "Deal Score" }, "Opportunity.Old_Region__c": { label: "Old Region" } } }] },
  };
}

/**
 * The files a retrieve gives for what it asked: as Salesforce's wildcard for
 * CustomObject brings custom objects only, a standard object's file comes back
 * only when the request names it.
 */
function namedObjectsOnly(files: Record<string, string>, body: string): Record<string, string> {
  const types = [...body.matchAll(/<met:types>(.*?)<met:name>([^<]+)<\/met:name><\/met:types>/g)];
  const objects = types.find((t) => t[2] === "CustomObject")?.[1] ?? "";
  const members = new Set([...objects.matchAll(/<met:members>([^<]+)<\/met:members>/g)].map((m) => m[1]));
  const wanted = (object: string): boolean => (/__c$/.test(object) ? members.has("*") : members.has(object));
  return Object.fromEntries(Object.entries(files).filter(([path]) => !path.startsWith("objects/") || wanted(path.slice(8).replace(/\.object$/, ""))));
}

/** Rows whose object is in the query's `EntityDefinition.QualifiedApiName IN (...)`. */
function inObjects(rows: Json[], soql: string): Json[] {
  const list = soql.match(/EntityDefinition\.QualifiedApiName IN \(([^)]*)\)/)?.[1] ?? "";
  const wanted = new Set([...list.matchAll(/'([^']+)'/g)].map((m) => m[1]));
  return rows.filter((r) => wanted.has(String((r.EntityDefinition as Json).QualifiedApiName)));
}

/**
 * Tooling's Flow and ValidationRule as the list queries with when each was
 * last changed see them (DECISIONS.md 482): every version of every flow,
 * managed ones too, each under its definition's id where the org has one.
 */
function componentChanges() {
  let n = 0;
  const flows = org.FLOW_VERSIONS.flatMap(({ name, namespace, versions }) => {
    const definition = namespace ? undefined : TOOLING.flowDefinitions.find((d) => d.DeveloperName === name);
    const definitionId = (definition?.Id as string | undefined) ?? org.sfId("300", 900 + ++n);
    return versions.map(({ VersionNumber, Status, ...changed }) => ({ Id: org.sfId("301", 900 + ++n), DefinitionId: definitionId, Definition: { DeveloperName: name, NamespacePrefix: namespace }, VersionNumber, Status, ...changed }));
  });
  const rules = org.VALIDATION_RULE_CHANGES.map(({ object, name, namespace, ...changed }) => ({ Id: org.sfId("03d", 900 + ++n), ValidationName: name, EntityDefinition: { QualifiedApiName: object }, NamespacePrefix: namespace, ...changed }));
  return { flows, rules };
}

const CHANGES = componentChanges();

export class Simulator implements Transport {
  readonly requests: TransportRequest[] = [];
  #used: number;
  #limit: number;
  #failQuery: SimulatorOptions["failQuery"];
  #dropFields: Record<string, string[]>;
  #readOnly: boolean;
  #withholdMetadata: SimulatorOptions["withholdMetadata"];
  #failRetrieve: SimulatorOptions["failRetrieve"];
  #asyncApex: { Max: number; Remaining: number } | null;
  #storage: typeof org.STORAGE_LIMITS;
  #extraLimits: Record<string, unknown>;
  #cpq: boolean;
  #pardot: boolean;
  #missing: Set<string>;
  #unlicensed: Set<string>;
  #retrieveChecks = 0;
  // Each retrieve gets its own id, so a recording's status polls tell them apart
  // when a replay runs a different set of modules.
  #retrieves = 0;
  #retrieving: Record<string, string> = org.METADATA_FILES;
  #d: OrgRecords;
  #pageSize: number | null;
  #setupAudit: Array<Record<string, unknown>>;
  #apexClasses: Array<Record<string, unknown>>;
  /** The rest of each query answered in pages, by its locator. */
  #cursors = new Map<string, Json[]>();
  /** Rows in Id order, sorted once per list: a big org's keyset reads would otherwise sort it on every page. */
  #sorted = new WeakMap<object, Array<{ Id: string }>>();
  /** Lists derived from the records for one kind of query, made once. */
  #derived = new Map<string, Array<{ Id: string }>>();
  /** Each deal's latest change, by id, and the facts as they stand: made once. */
  #modified: Map<string, string> | undefined;
  #closedFacts: typeof org.FORECAST_FACTS | undefined;
  #editedAt: Record<string, string>;
  #recordTypes: org.RecordTypeRecord[];
  #recordTypeGroups: Record<string, org.RecordTypeGroup[]> | undefined;
  #access: NonNullable<SimulatorOptions["access"]>;
  #organizationType: string | null;
  #orgSettings: OrgSettingsVariant;
  #orgSettingsCurrency: string;
  #compositeCharge: NonNullable<SimulatorOptions["compositeCharge"]>;
  #compositeCalls = 0;
  #maxCounts: SimulatorOptions["maxCountsPerQuery"];
  #required: Record<string, string[]>;
  #fieldList: SimulatorOptions["fieldList"];

  constructor(options: SimulatorOptions = {}) {
    this.#organizationType = options.organizationType === undefined ? "Enterprise Edition" : options.organizationType;
    this.#orgSettings = options.orgSettings ?? "top";
    this.#orgSettingsCurrency = options.orgSettingsCurrency ?? "GBP";
    this.#compositeCharge = options.compositeCharge ?? (() => 1);
    this.#maxCounts = options.maxCountsPerQuery;
    this.#required = options.requiredFields ?? {};
    this.#fieldList = options.fieldList;
    this.#used = options.used ?? 1000;
    this.#limit = options.dailyLimit ?? 100_000;
    this.#failQuery = options.failQuery;
    this.#dropFields = options.dropFields ?? {};
    this.#readOnly = options.readOnly ?? false;
    this.#withholdMetadata = options.withholdMetadata;
    this.#failRetrieve = options.failRetrieve;
    this.#asyncApex = options.asyncApex === undefined ? org.ASYNC_APEX_LIMIT : options.asyncApex;
    this.#storage = options.storage ?? org.STORAGE_LIMITS;
    this.#extraLimits = options.extraLimits ?? {};
    this.#cpq = options.cpq ?? true;
    this.#pardot = options.pardot ?? true;
    // A read-only connection can't see AuthProvider (DECISIONS.md 60).
    this.#d = options.records ?? SYNTHETIC_RECORDS;
    this.#pageSize = options.pageSize ?? null;
    this.#setupAudit = options.setupAudit ?? org.SETUP_AUDIT;
    this.#apexClasses = options.apexClasses ?? org.APEX_CLASSES;
    this.#editedAt = options.editedAt ?? {};
    this.#recordTypes = options.recordTypes ?? org.RECORD_TYPES;
    this.#recordTypeGroups = options.recordTypeGroups;
    this.#access = options.access ?? { viewAllData: !this.#readOnly, viewAllRecords: org.READ_ONLY_VIEW_ALL };
    this.#unlicensed = new Set(options.unlicensed ?? []);
    this.#missing = new Set([...(options.missingObjects ?? []), ...(this.#readOnly ? ["AuthProvider"] : [])]);
    if (!this.#pardot) this.#dropFields = { ...this.#dropFields, Lead: [...(this.#dropFields.Lead ?? []), "pi__url__c", "pi__score__c", "pi__grade__c"] };
  }

  get #limitInfo(): string {
    return `api-usage=${this.#used}/${this.#limit}`;
  }

  async send(request: TransportRequest): Promise<TransportResponse> {
    this.requests.push(request);
    const url = new URL(request.url);
    const path = url.pathname;

    if (path === "/services/data/") return jsonResponse(200, [{ version: "60.0" }, { version: org.API_VERSION }], this.#limitInfo);
    if (path.endsWith("/limits")) return jsonResponse(200, { DailyApiRequests: { Max: this.#limit, Remaining: this.#limit - this.#used }, ...(this.#asyncApex ? { DailyAsyncApexExecutions: this.#asyncApex } : {}), ...this.#storage, ...this.#extraLimits }, this.#limitInfo);

    this.#used++;
    if (path.endsWith("/composite/batch")) return this.#composite(request);
    if (path.endsWith("/composite")) return this.#compositeCall(request, url.origin);
    if (path.includes("/Soap/m/")) return this.#soap(request);
    return this.#read(url);
  }

  /** A GET, answered from the org: sent alone, or as one of a Composite call's subrequests. */
  async #read(url: URL): Promise<TransportResponse> {
    const path = url.pathname;
    if (path.endsWith("/limits/recordCount")) return jsonResponse(200, { sObjects: this.#d.recordCounts }, this.#limitInfo);
    if (/\/connect\/organization\/?$/.test(path)) return this.#orgSettingsAnswer();
    const report = path.match(/\/analytics\/reports\/([A-Za-z0-9]+)\/describe$/);
    if (report) {
      const body = reportDescribe(report[1]!);
      return body ? jsonResponse(200, body, this.#limitInfo) : jsonResponse(404, [{ errorCode: "NOT_FOUND", message: "The requested resource does not exist" }], this.#limitInfo);
    }
    if (/\/sobjects\/?$/.test(path)) {
      // The org's own custom objects are listed too, as Salesforce lists them, so each has its label.
      const names = [...org.SOBJECTS, ...org.CUSTOM_OBJECTS.map((o) => `${o.DeveloperName}__c`), ...(this.#cpq ? Object.keys(org.CPQ_DESCRIBES) : [])];
      return jsonResponse(200, { sobjects: [...new Set(names)].filter((n) => !this.#missing.has(n)).sort().map((name) => ({ name, label: org.apiLabel(name), queryable: true, custom: name.endsWith("__c") })) }, this.#limitInfo);
    }
    const describe = path.match(/\/sobjects\/([A-Za-z0-9_]+)\/describe$/);
    if (describe) {
      const name = describe[1]!;
      const d = this.#describeOf(name);
      if (!d) return jsonResponse(404, [{ errorCode: "NOT_FOUND", message: "The requested resource does not exist" }], this.#limitInfo);
      return jsonResponse(200, { name, ...d }, this.#limitInfo);
    }
    const more = path.match(/\/query\/([A-Za-z0-9]{15,18})-(\d+)$/);
    if (more) {
      const rows = this.#cursors.get(more[1]!);
      if (!rows) return jsonResponse(400, [{ errorCode: "INVALID_QUERY_LOCATOR", message: "invalid query locator" }], this.#limitInfo);
      return jsonResponse(200, this.#paged({ totalSize: rows.length, done: true, records: rows }, Number(more[2]), more[1]), this.#limitInfo);
    }
    if (path.endsWith("/query") || path.endsWith("/query/")) {
      const soql = url.searchParams.get("q") ?? "";
      const result = this.#answer(soql, path.includes("/tooling/"));
      if ("error" in result) return jsonResponse(400, [result.error], this.#limitInfo);
      return jsonResponse(200, this.#paged(result, 0), this.#limitInfo);
    }
    return jsonResponse(404, [{ errorCode: "NOT_FOUND", message: `No route for ${path}` }], this.#limitInfo);
  }

  /**
   * Salesforce's Composite call (DECISIONS.md 908): each subrequest answered by
   * the GET handlers above, so every fixture serves it unchanged, and 200 for
   * the call with each subrequest's own status. One call on the usage header,
   * whatever it holds. A subrequest that isn't a GET is refused, the call with it.
   */
  async #compositeCall(request: TransportRequest, origin: string): Promise<TransportResponse> {
    const { compositeRequest } = JSON.parse(request.body!) as { compositeRequest: Array<{ method: string; url: string; referenceId: string }> };
    if (compositeRequest.some((sub) => sub.method !== "GET")) return jsonResponse(400, [{ errorCode: "INVALID_OPERATION", message: "The simulator answers only GET subrequests." }], this.#limitInfo);
    const compositeResponse = [];
    for (const sub of compositeRequest) {
      const res = await this.#read(new URL(`${origin}${sub.url}`));
      compositeResponse.push({ body: JSON.parse(res.text) as unknown, httpHeaders: {}, httpStatusCode: res.status, referenceId: sub.referenceId });
    }
    return jsonResponse(200, { compositeResponse }, this.#limitInfo);
  }

  /**
   * The Connect API's Organization resource, in the variant asked for
   * (DECISIONS.md 740). The keys beside the two we read are made up to look like
   * settings: none is claimed as Salesforce's. NOT VERIFIED against a real org.
   */
  #orgSettingsAnswer(): Promise<TransportResponse> | TransportResponse {
    const v = this.#orgSettings;
    if (v === "hang") return new Promise(() => {});
    if (v === "404") return jsonResponse(404, [{ errorCode: "NOT_FOUND", message: "The requested resource does not exist" }], this.#limitInfo);
    if (v === "403") return jsonResponse(403, [{ errorCode: "FUNCTIONALITY_NOT_ENABLED", message: "Chatter is disabled for this organization." }], this.#limitInfo);
    if (v === "500") return jsonResponse(500, [{ errorCode: "UNKNOWN_EXCEPTION", message: "An unexpected error occurred." }], this.#limitInfo);
    if (v === "not_json") return { status: 200, header: (name) => (name.toLowerCase() === "sforce-limit-info" ? this.#limitInfo : null), text: "<html><body>Synthetic Co maintenance</body></html>" };
    const single = (this.#dropFields.Organization ?? []).includes("DefaultCurrencyIsoCode");
    const code = v === "off_list" ? "QQQ" : this.#orgSettingsCurrency;
    const currency = { defaultCurrencyIsoCode: code, ...(v === "multi_absent" ? {} : { multiCurrency: v === "multi_true" ? true : !single }) };
    const other = code === "EUR" ? "USD" : "EUR";
    const settings = { chatterEnabled: true, communitiesEnabled: false };
    const top = v === "top" || v === "both" || v === "both_disagree" || v === "multi_true" || v === "multi_absent" || v === "off_list";
    const inFeatures = v === "features" || v === "both" ? currency : v === "both_disagree" ? { ...currency, defaultCurrencyIsoCode: other } : {};
    return jsonResponse(200, { name: "Synthetic Co", orgId: org.ORG_ID, accessTimeout: 120, ...(top ? currency : {}), features: { ...settings, ...inFeatures }, userSettings: { userDefaultCurrencyIsoCode: "XXX" } }, this.#limitInfo);
  }

  /**
   * A page of a result from `offset`, as Salesforce gives it: up to the page
   * size, and a nextRecordsUrl for the rest. Without a page size, all of it.
   */
  #paged(result: Json, offset: number, locator?: string): Json {
    const records = result.records as Json[] | undefined;
    if (!this.#pageSize || !records || (offset === 0 && records.length <= this.#pageSize)) return result;
    const id = locator ?? org.sfId("01g", this.#cursors.size + 1).slice(0, 15);
    if (!locator) this.#cursors.set(id, records);
    const end = offset + this.#pageSize;
    const rest = end < records.length;
    return { totalSize: records.length, done: !rest, records: records.slice(offset, end), ...(rest ? { nextRecordsUrl: `/services/data/v${org.API_VERSION}/query/${id}-${end}` } : {}) };
  }

  /** An object's describe as this org gives it, fields it lacks left out, or undefined where it has none. */
  #describeOf(name: string): (Json & { fields: Json[] }) | undefined {
    const d = this.#missing.has(name) ? undefined : (org.DESCRIBES[name] ?? org.FIELD_DESCRIBES[name] ?? org.FACT_DESCRIBES[name] ?? org.INVENTORY_DESCRIBES[name] ?? (this.#cpq ? org.CPQ_DESCRIBES[name] : undefined));
    if (!d) return undefined;
    const dropped = new Set(this.#dropFields[name] ?? []);
    const required = new Set(this.#required[name] ?? []);
    const fields = (d.fields as Json[]).filter((f) => !dropped.has(f.name as string)).map((f) => (required.has(f.name as string) ? { ...f, nillable: false } : f));
    return { ...d, fields };
  }

  /** EntityParticle with its type columns: a row for each field the describe lists (DECISIONS.md 802). NOT VERIFIED against a real org. */
  #fieldParticles(soql: string): Json[] {
    const list = soql.match(/EntityDefinition\.QualifiedApiName IN \(([^)]*)\)/)?.[1] ?? "";
    const rows = [...list.matchAll(/'([^']+)'/g)].flatMap((m) =>
      (this.#describeOf(m[1]!)?.fields ?? []).map((f) => ({ EntityDefinition: { QualifiedApiName: m[1] }, QualifiedApiName: f.name, DataType: dataTypeOf(f), IsCalculated: f.calculated === true })),
    );
    return this.#fieldList ? this.#fieldList(rows) : rows;
  }

  #composite(request: TransportRequest): TransportResponse {
    const { batchRequests } = JSON.parse(request.body!) as { batchRequests: Array<{ url: string }> };
    // The call itself was counted on arrival; anything more the test says Salesforce charges.
    this.#used += this.#compositeCharge(batchRequests.length, ++this.#compositeCalls) - 1;
    const results = batchRequests.map((sub) => {
      // Imitates the platform behaviour: Tooling through composite comes back empty.
      if (sub.url.includes("/tooling/")) return { statusCode: 200, result: page([]) };
      const soql = new URLSearchParams(sub.url.split("?")[1]).get("q") ?? "";
      const result = this.#answer(soql, false);
      return "error" in result ? { statusCode: 400, result: [result.error] } : { statusCode: 200, result: this.#paged(result, 0) };
    });
    return jsonResponse(200, { hasErrors: false, results }, this.#limitInfo);
  }

  #soap(request: TransportRequest): TransportResponse {
    const body = request.body ?? "";
    const respond = (text: string): TransportResponse => ({ status: 200, header: () => null, text });
    if (this.#readOnly) {
      return {
        status: 500,
        header: () => null,
        text: `<?xml version="1.0"?><soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"><soapenv:Body><soapenv:Fault><faultcode>sf:INSUFFICIENT_ACCESS</faultcode><faultstring>INSUFFICIENT_ACCESS: use of the Metadata API requires a user with the ModifyAllData or ModifyMetadata permissions</faultstring></soapenv:Fault></soapenv:Body></soapenv:Envelope>`,
      };
    }
    const envelope = (operation: string, inner: string): string =>
      `<?xml version="1.0"?><soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"><soapenv:Body><${operation}Response xmlns="http://soap.sforce.com/2006/04/metadata"><result>${inner}</result></${operation}Response></soapenv:Body></soapenv:Envelope>`;
    if (body.includes("<met:retrieve>")) {
      const failure = this.#failRetrieve?.(body);
      if (failure) {
        return {
          status: 500,
          header: () => null,
          text: `<?xml version="1.0"?><soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"><soapenv:Body><soapenv:Fault><faultcode>sf:${failure.faultCode}</faultcode><faultstring>${failure.faultCode}: ${failure.message}</faultstring></soapenv:Fault></soapenv:Body></soapenv:Envelope>`,
        };
      }
      this.#retrieving = body.includes("<met:name>Report</met:name>") ? org.REPORT_FILES : body.includes("<met:name>EscalationRules</met:name>") ? org.ESCALATION_FILES : body.includes("<met:name>Settings</met:name>") ? org.SETTINGS_FILES : namedObjectsOnly(org.METADATA_FILES, body);
      return respond(envelope("retrieve", `<done>false</done><id>${org.sfId("09S", ++this.#retrieves)}</id><state>Queued</state>`));
    }
    // The first poll isn't ready, so the polling path is exercised.
    this.#retrieveChecks++;
    if (this.#retrieveChecks % 2 === 1) return respond(envelope("checkRetrieveStatus", `<done>false</done><status>InProgress</status>`));
    const zip = zipSync(Object.fromEntries(Object.entries(this.#retrieving).map(([path, text]) => [path, [strToU8(text), { mtime: new Date("2026-01-01T00:00:00Z") }]])) as never);
    return respond(envelope("checkRetrieveStatus", `<done>true</done><status>Succeeded</status><success>true</success><zipFile>${Buffer.from(zip).toString("base64")}</zipFile>`));
  }

  #answer(soql: string, tooling: boolean): Json | { error: { errorCode: string; message: string } } {
    const failure = this.#failQuery?.(soql);
    if (failure) return { error: failure };

    const object = soql.match(/\bFROM\s+([A-Za-z0-9_]+)/i)?.[1] ?? "";
    if (!tooling && this.#missing.has(object)) return unsupported(object);
    const dropped = this.#dropFields[object] ?? [];
    const named = dropped.find((f) => new RegExp(`\\b${f}\\b`).test(soql));
    if (named) return reject("INVALID_FIELD", `No such column '${named}' on entity '${object}'.`);
    const result = this.#answerKnown(soql, tooling, object);
    // Rows only carry fields the org has, as on a real org.
    if (dropped.length === 0 || "error" in result || !Array.isArray(result.records)) return result;
    return { ...result, records: (result.records as Json[]).map((r) => Object.fromEntries(Object.entries(r).filter(([k]) => !dropped.includes(k)))) };
  }

  #answerKnown(soql: string, tooling: boolean, object: string): Json | { error: { errorCode: string; message: string } } {
    const count = (n: number): Json => ({ totalSize: n, done: true, records: [] });
    const where = soql.match(/\bWHERE\b(.*)$/is)?.[1] ?? "";

    if (/^SELECT COUNT\(Id\) total,/i.test(soql)) return this.#fieldUsage(soql, object, where);
    if (/^SELECT COUNT\(Id\) n(,| FROM )/i.test(soql)) return this.#fillCounts(soql, object);
    if (/^SELECT OwnerId, COUNT\(Id\) c FROM/i.test(soql)) return this.#ownership(object);
    if (/^SELECT RecordTypeId, COUNT\(Id\) c FROM \w+ (WHERE .* )?GROUP BY RecordTypeId$/i.test(soql)) return this.#recordTypeCounts(soql, object);
    const readOnlyGap = this.#readOnly && (tooling ? ["ApexClass", "ApexTrigger", "ApexOrgWideCoverage", "ApexCodeCoverageAggregate", "CustomObject", "CustomField"] : ["ApexOrgWideCoverage", "ApexCodeCoverageAggregate", "AuthProvider"]).includes(object);
    if (readOnlyGap) return unsupported(object);
    // Tooling returns Metadata and FullName for one row per query.
    const single = /\bSELECT Id, FullName, Metadata FROM\b/i.test(soql);
    if (single) {
      const item = tooling ? this.#toolingItem(soql) : null;
      if (!item) return reject("MALFORMED_QUERY", "When retrieving results with Metadata or FullName fields, the query qualifications must specify no more than one row for retrieval.");
      return page([this.#withholdMetadata?.(soql) ? { ...item, Metadata: null } : item]);
    }

    switch (object) {
      case "Organization": {
        const edition = this.#organizationType;
        return page([{ Id: org.ORG_ID, Name: "Synthetic Co", ...(edition === null ? {} : { OrganizationType: edition }), IsSandbox: false, TimeZoneSidKey: "Europe/London", FiscalYearStartMonth: 1, ...org.SHARING_DEFAULTS }]);
      }
      case "User": {
        // The connected user, looked up by a username in a SOQL string literal.
        const username = /^SELECT Id FROM User WHERE Username = '((?:[^'\\]|\\.)*)'$/.exec(soql)?.[1];
        if (username !== undefined) return page(username.replace(/\\(.)/g, "$1") === org.CONNECTED_USER.username ? [{ Id: org.CONNECTED_USER.id }] : []);
        return page(/UserPermissionsSupportUser/.test(soql) ? this.#d.supportUsers : this.#d.users);
      }
      case "UserLicense":
        return page(org.USER_LICENSES);
      case "PermissionSetLicense":
        return page(org.PERMISSION_SET_LICENSES);
      case "InstalledSubscriberPackage":
      {
        if (!tooling) return unsupported(object);
        const installed = org.INSTALLED_PACKAGES.filter((p) => (this.#cpq || p.SubscriberPackage.NamespacePrefix !== "SBQQ") && (this.#pardot || p.SubscriberPackage.NamespacePrefix !== "pi"));
        // The version only when it's asked for, as the inventory asks (DECISIONS.md 603).
        if (!/\bSubscriberPackageVersion\./.test(soql)) return page(installed);
        return page(installed.map((p) => ({ SubscriberPackageId: org.sfId("033", org.INSTALLED_PACKAGES.indexOf(p) + 1), ...p, SubscriberPackageVersion: org.PACKAGE_VERSIONS[p.SubscriberPackage.NamespacePrefix] ?? null })));
      }
      case "PackageLicense":
        return page(org.PACKAGE_LICENSES.filter((p) => (this.#cpq || p.NamespacePrefix !== "SBQQ") && (this.#pardot || p.NamespacePrefix !== "pi") && !this.#unlicensed.has(p.NamespacePrefix ?? "")));
      case "SBQQ__PriceRule__c":
        return this.#cpq ? page(org.CPQ_PRICE_RULES) : unsupported(object);
      case "SBQQ__PriceAction__c":
        return this.#cpq ? page(org.CPQ_PRICE_ACTIONS) : unsupported(object);
      case "SBQQ__ProductRule__c":
        return this.#cpq ? page(org.CPQ_PRODUCT_RULES) : unsupported(object);
      case "SBQQ__Quote__c": {
        if (!this.#cpq) return unsupported(object);
        const after = /\bCreatedDate\s*>=\s*(\S+)/i.exec(where)?.[1];
        return this.#keyset(this.#derive(`quotes ${after} ${until(where, "CreatedDate")}`, () => upTo(this.#d.cpqQuotes.filter((q) => !after || new Date(q.CreatedDate.replace("+0000", "Z")) >= new Date(after)), where, "CreatedDate")), soql);
      }
      case "ProcessInstance": {
        const after = /\bCreatedDate\s*>=\s*(\S+)/i.exec(where)?.[1];
        return page(upTo(this.#d.cpqApprovals.filter((a) => !after || new Date(a.CreatedDate.replace("+0000", "Z")) >= new Date(after)), where, "CreatedDate").map(({ CreatedDate: _c, ...a }) => a));
      }
      case "Contract": {
        const from = /\bEndDate >= (\d{4}-\d{2}-\d{2})/.exec(where)?.[1] ?? "0000";
        const to = /\bEndDate <= (\d{4}-\d{2}-\d{2})/.exec(where)?.[1] ?? "9999";
        return page(this.#d.cpqContracts.filter((c) => c.EndDate >= from && c.EndDate <= to && /Status = 'Activated'/.test(where) === (c.Status === "Activated")));
      }
      case "LoginHistory": {
        if (/\b(Status|Application)\s*(=|!=|IN|LIKE)/i.test(where)) return reject("INVALID_FIELD", "field 'Status' can not be filtered in a query call");
        // LoginTime is filterable, and every read of it gives a start and an end.
        const since = /\bLoginTime\s*>=\s*(\S+)/i.exec(where)?.[1];
        return page(upTo(since ? this.#d.loginHistory.filter((r) => new Date(r.LoginTime.replace("+0000", "Z")) >= new Date(since)) : this.#d.loginHistory, where, "LoginTime"));
      }
      case "SetupAuditTrail": {
        if (/\b(Section|Display|Action)\s*(=|!=|IN|LIKE)/i.test(where)) return reject("INVALID_FIELD", "field 'Section' can not be filtered in a query call");
        // CreatedDate is filterable, at both ends.
        const from = /\bCreatedDate\s*>=\s*(\S+)/i.exec(where)?.[1];
        const to = /\bCreatedDate\s*<=\s*(\S+)/i.exec(where)?.[1];
        const at = (r: Record<string, unknown>) => new Date(String(r.CreatedDate).replace("+0000", "Z"));
        return page(this.#setupAudit.filter((r) => (!from || at(r) >= new Date(from)) && (!to || at(r) <= new Date(to))));
      }
      case "SecurityHealthCheck":
        return tooling ? page([{ Score: org.HEALTH_SCORE }]) : unsupported("SecurityHealthCheck");
      case "SecurityHealthCheckRisks":
        return tooling ? page(org.HEALTH_RISKS) : unsupported("SecurityHealthCheckRisks");
      case "PermissionSet":
        // The inventory's risky permissions: every set granting any permission the filter names.
        if (/^SELECT Id, Name, Label, IsOwnedByProfile, Profile\.Name, NamespacePrefix, Permissions/.test(soql)) {
          const asked = [...where.matchAll(/\b(Permissions[A-Za-z]+) = true/g)].map((m) => m[1]!);
          return page(org.RISKY_PERMISSION_SETS.filter((set) => asked.some((f) => (set as Record<string, unknown>)[f] === true)));
        }
        if (/IsOwnedByProfile = true/.test(where)) return page(org.PROFILE_SETS);
        if (/PermissionsApiUserOnly = true/.test(where)) return page(org.PERMISSION_SETS.filter((s) => s.PermissionsApiUserOnly));
        return page(/IsOwnedByProfile = false/.test(where) ? org.DOCUMENTED_PERMISSION_SETS : org.PERMISSION_SETS);
      case "ObjectPermissions": {
        if (!/PermissionsViewAllRecords = true/.test(where)) break;
        const session = /\bParent\.HasActivationRequired = false\b/.test(where) ? [] : (this.#access.session?.viewAllRecords ?? []);
        return page(this.#isConnected(where) ? [...this.#access.viewAllRecords, ...session].map((SobjectType) => ({ SobjectType })) : []);
      }
      case "PermissionSetGroupComponent":
        return page(org.PERMISSION_SET_GROUP_COMPONENTS);
      case "PermissionSetAssignment": {
        // The profile's own set and one more, as Barometer Read Only is held, and
        // a session-activated set unless the read leaves those out.
        if (/^SELECT PermissionSet\.PermissionsViewAllData FROM\b/.test(soql)) {
          const session = this.#access.session && !/\bPermissionSet\.HasActivationRequired = false\b/.test(where) ? [{ PermissionSet: { PermissionsViewAllData: this.#access.session.viewAllData } }] : [];
          return page(this.#isConnected(where) ? [{ PermissionSet: { PermissionsViewAllData: this.#access.viewAllData } }, { PermissionSet: { PermissionsViewAllData: false } }, ...session] : []);
        }
        if (/\bPermissionSetGroupId\b/.test(soql)) return page(org.ACCESS_ASSIGNMENTS);
        if (/PermissionsApiUserOnly = true/.test(where)) {
          const sets = new Set(org.PERMISSION_SETS.filter((s) => s.PermissionsApiUserOnly && !s.IsOwnedByProfile).map((s) => s.Id));
          const inactive = new Set(this.#d.users.filter((u) => !u.IsActive).map((u) => u.Id));
          return page(this.#d.permissionAssignments.filter((a) => sets.has(a.PermissionSetId) && !inactive.has(a.AssigneeId)));
        }
        return page(/IsOwnedByProfile = false/.test(where) ? org.DOCUMENTED_ASSIGNMENTS : this.#d.permissionAssignments);
      }
      case "WebLink":
        return page(org.WEB_LINKS.filter((l) => !/NamespacePrefix = null/.test(where) || l.NamespacePrefix === null));
      case "Scontrol":
        return page(org.SCONTROLS.filter((c) => !/NamespacePrefix = null/.test(where) || c.NamespacePrefix === null));
      case "ApexPage":
        return page(org.APEX_PAGES.filter((p) => !/NamespacePrefix = null/.test(where) || p.NamespacePrefix === null));
      case "AsyncApexJob": {
        const since = /\bCreatedDate\s*>=\s*(\S+)/i.exec(where)?.[1];
        return page(upTo(since ? org.ASYNC_JOBS.filter((j) => new Date(j.CreatedDate.replace("+0000", "Z")) >= new Date(since)) : org.ASYNC_JOBS, where, "CreatedDate"));
      }
      case "UserRole":
        return page(org.ROLES);
      case "ConnectedApplication":
        return page(org.CONNECTED_APPS);
      case "OauthToken":
        return page(org.OAUTH_TOKENS);
      case "NamedCredential":
        return page(org.NAMED_CREDENTIALS);
      case "RemoteProxy":
        return tooling ? page(org.REMOTE_SITES) : unsupported("RemoteProxy");
      case "Layout":
        return tooling ? page(org.LAYOUTS) : unsupported("Layout");
      case "CustomObject":
        return tooling ? page(org.CUSTOM_OBJECTS) : unsupported("CustomObject");
      case "EntityDefinition": {
        if (!/SharingModel/.test(soql)) return page(TOOLING.entities);
        const wanted = new Set([...(soql.match(/QualifiedApiName IN \(([^)]*)\)/)?.[1] ?? "").matchAll(/'([^']+)'/g)].map((m) => m[1]));
        return page(Object.entries(org.SHARING_MODELS).filter(([name]) => wanted.has(name)).map(([QualifiedApiName, [InternalSharingModel, ExternalSharingModel]]) => ({ QualifiedApiName, InternalSharingModel, ExternalSharingModel })));
      }
      case "FlowDefinition":
        return tooling ? page(TOOLING.flowDefinitions) : unsupported("FlowDefinition");
      case "WorkflowRule":
        return tooling ? page(TOOLING.workflowRules) : unsupported("WorkflowRule");
      case "WorkflowFieldUpdate":
      case "WorkflowAlert":
      case "WorkflowTask":
      case "WorkflowOutboundMessage":
        return tooling ? page([]) : unsupported(object);
      case "ValidationRule":
        if (!tooling) return unsupported("ValidationRule");
        return page(/\bLastModifiedDate\b/.test(soql) ? CHANGES.rules : TOOLING.validationRules);
      // Only the list with when each version was last changed: one flow's Metadata is the single-row read above.
      case "Flow":
        if (!tooling) return unsupported("Flow");
        return /\bLastModifiedDate\b/.test(soql) ? page(CHANGES.flows) : reject("MALFORMED_QUERY", `The synthetic org doesn't answer this Flow query: ${soql.slice(0, 120)}`);
      case "FieldDefinition":
        if (/\bReferenceTo\b/.test(soql)) return page(inObjects(org.RELATIONSHIP_FIELDS, soql));
        return page(inObjects(TOOLING.fields, soql).map(({ InlineHelpText, ...f }) => f));
      case "EntityParticle":
        // The help text read is the inventory's; any other is `hc facts`' field list, with only the columns it asks for.
        if (!/\bInlineHelpText\b/.test(soql)) return page(this.#fieldParticles(soql).map((r) => Object.fromEntries(Object.entries(r).filter(([k]) => !["DataType", "IsCalculated"].includes(k) || new RegExp(`\\b${k}\\b`).test(soql)))));
        return page(inObjects(TOOLING.fields, soql).map(({ Description, ...f }) => f));
      case "RecordType":
        if (tooling) return page(TOOLING.recordTypes);
        // The data API's list, with ids and when each was made, to its end if it has one (DECISIONS.md 497).
        return /^SELECT Id, DeveloperName, Name, SobjectType, IsActive, NamespacePrefix, CreatedDate FROM RecordType\b/.test(soql) ? page(upTo(this.#recordTypes, where, "CreatedDate")) : unsupported("RecordType");
      case "ProcessDefinition":
        return page(TOOLING.approvals);
      case "AssignmentRule":
        return page(/SobjectType = 'Case'/.test(soql) ? org.CASE_ASSIGNMENT_RULES : org.ASSIGNMENT_RULES);
      case "ProfileLayout":
        return tooling ? page(org.PROFILE_LAYOUTS) : unsupported("ProfileLayout");
      case "DuplicateRule":
        return page(org.DUPLICATE_RULES);
      case "ApexClass":
        return page(this.#apexClasses);
      case "ApexTrigger":
        return page(org.APEX_TRIGGERS);
      case "ApexOrgWideCoverage":
        return page(org.ORG_COVERAGE);
      case "ApexCodeCoverageAggregate":
        return page(org.CLASS_COVERAGE);
      case "CronTrigger":
        return page(org.CRON_TRIGGERS);
      case "Dashboard":
        return page(org.DASHBOARDS);
      case "EmailServicesAddress":
        return page(org.EMAIL_SERVICES);
      case "AuthProvider":
        return page(org.AUTH_PROVIDERS);
      case "Site":
        return unsupported("Site");
      case "PlatformEventSubscriberConfig":
        return this.#readOnly ? reject("INVALID_FIELD", "No such column 'UserId' on entity 'PlatformEventSubscriberConfig'.") : page([]);
      case "Report":
        if (/USING SCOPE allPrivate/i.test(soql)) {
          // Without Manage All Private Reports, the scope is ignored for a count
          // and refused for rows, as bc-hc-dev answered.
          if (/^SELECT COUNT\(\)/i.test(soql)) return count(this.#readOnly ? org.REPORTS.length : org.PRIVATE_REPORTS);
          if (this.#readOnly) return reject("INVALID_QUERY_SCOPE", "Invalid query scope: allPrivate");
          return page(org.PRIVATE_REPORTS > 0 ? [{ Id: org.sfId("00O", 900) }] : []);
        }
        return page(org.REPORTS);
      case "Folder":
        return page(org.REPORT_FOLDERS);
      case "ActivityUsrConnectionStatus":
        return page(org.ACTIVITY_CONNECTIONS);
      case "OpportunityStage":
        return page(org.STAGES);
      case "Opportunity":
        if (/IsWon = true/.test(soql) && /CloseDate < /.test(soql)) {
          const before = soql.match(/CloseDate < (\d{4}-\d{2}-\d{2})/)?.[1] ?? "";
          const earlier = () => [...this.#d.priorWins, ...this.#d.pipeline.opportunities.filter((o) => o.IsWon && o.CloseDate < before)];
          return this.#keyset(this.#derive(`prior ${before}`, () => earlier().map(({ Id, AccountId, CloseDate }) => ({ Id, AccountId, CloseDate }))), soql);
        }
        // Each ends on the deal's CreatedDate (DECISIONS.md 465). The deals scope's
        // OR isn't applied, as it never was: every synthetic deal is in it. The
        // next-steps read's and the closed-since read's are (DECISIONS.md 466).
        if (/NextStep != null/.test(soql)) {
          const changed = since(where, "LastModifiedDate");
          const open = quoted(/\bStageName IN \(([^)]*)\)/.exec(where)?.[1]);
          const listed = (o: org.SyntheticOpportunity): boolean => !o.IsClosed || open.has(o.StageName) || (changed !== "" && this.#lastModified(o) >= changed);
          return this.#keyset(this.#derive(`next steps ${[...open].join("|")} ${changed} to ${until(where, "CreatedDate")}`, () => upTo(this.#d.pipeline.opportunities, where, "CreatedDate").filter((o) => o.NextStep !== null && listed(o)).map((o) => ({ Id: o.Id }))), soql);
        }
        if (/^IsClosed = true\b/.test(where.trim())) {
          const changed = since(where, "LastModifiedDate");
          return this.#keyset(this.#derive(`closed since ${changed} to ${until(where, "CreatedDate")}`, () => upTo(this.#d.pipeline.opportunities, where, "CreatedDate").filter((o) => o.IsClosed && (changed === "" || this.#lastModified(o) >= changed)).map((o) => ({ Id: o.Id }))), soql);
        }
        // Free text the query didn't ask for mustn't come back, as on a real org.
        return this.#keyset(this.#derive(`opportunities to ${until(where, "CreatedDate")}`, () => upTo(this.#d.pipeline.opportunities, where, "CreatedDate").map(({ NextStep, ...o }) => ({ ...o, Name: org.dealName(o.Id) }))), soql);
      case "ForecastingType":
        return page(org.FORECAST_TYPES);
      case "ForecastingQuota":
        return page(org.QUOTAS);
      // Activity is read from its start without a filter here, as it always was, and to its end.
      case "Task":
        return this.#keyset(this.#upTo("tasks", this.#d.activity.tasks, where, "CreatedDate"), soql);
      case "Event":
        return this.#keyset(this.#upTo("events", this.#d.activity.events, where, "StartDateTime"), soql);
      case "EmailMessage":
        if (/\bParentId\b/.test(soql)) return this.#caseEmails(soql);
        return this.#keyset(this.#upTo("emails", this.#d.activity.emails, where, "MessageDate"), soql);
      case "Period":
        return page(org.PERIODS);
      case "ForecastingItem":
        return page(this.#d.forecastItems);
      case "ForecastingFact":
        return page(this.#facts());
      case "OpportunityHistory": {
        // The end is on the deal, in the subquery: a deal's rows are read whatever
        // their own date, as the later ones are how a change since is found.
        const end = until(where, "CreatedDate");
        if (end === "\uffff") return this.#keyset(this.#d.pipeline.history, soql);
        return this.#keyset(
          this.#derive(`history of deals to ${end}`, () => {
            const deals = new Set(upTo(this.#d.pipeline.opportunities, where, "CreatedDate").map((o) => o.Id));
            return this.#d.pipeline.history.filter((h) => deals.has(h.OpportunityId));
          }),
          soql,
        );
      }
      case "Account": {
        if (/GROUP BY Name/i.test(soql)) {
          const sizes = new Map<string, number>();
          for (const a of org.DUPLICATE_ACCOUNTS) sizes.set(a.Name, (sizes.get(a.Name) ?? 0) + 1);
          return page([...sizes].filter(([, c]) => c > 1).sort(([, a], [, b]) => b - a).map(([Name, c]) => ({ Name, c })));
        }
        const named = /\bName IN \(([^)]*)\)/.exec(soql)?.[1];
        if (named) {
          const names = new Set([...named.matchAll(/'((?:[^'\\]|\\.)*)'/g)].map((m) => m[1]!.replace(/\\(.)/g, "$1")));
          return page(org.DUPLICATE_ACCOUNTS.filter((a) => names.has(a.Name)));
        }
        return this.#keyset(this.#d.wonAccounts, soql);
      }
      case "LeadHistory":
        return this.#keyset(this.#upTo("lead status", this.#d.leadFunnel.statusChanges, where, "CreatedDate"), soql);
      case "Campaign":
        return page(org.CAMPAIGNS);
      case "CampaignMember":
        return this.#keyset(this.#upTo("campaign members", this.#d.leadFunnel.members, where, "CreatedDate"), soql);
      case "Lead":
        if (/\bpi__url__c\b/.test(soql)) {
          if (/^SELECT COUNT\(\)/i.test(soql)) return count(/pi__grade__c = null/.test(soql) ? this.#d.pardotCounts.ungraded : /pi__score__c = null/.test(soql) ? this.#d.pardotCounts.unscored : this.#d.pardotCounts.synced);
          const since = /\bCreatedDate\s*>=\s*(\S+)/i.exec(where)?.[1];
          return this.#keyset(this.#derive(`prospects ${since} ${until(where, "CreatedDate")}`, () => upTo(this.#d.pardotOpenLeads.filter((l) => !since || new Date(l.CreatedDate.replace("+0000", "Z")) >= new Date(since)), where, "CreatedDate")), soql);
        }
        if (/\bConvertedOpportunityId\b/.test(soql)) return this.#keyset(this.#upTo("leads", this.#d.leadFunnel.leads, where, "CreatedDate"), soql);
        if (/GROUP BY LeadSource/i.test(soql)) return page(/LastActivityDate/i.test(soql) ? this.#d.leads.staleBySource : this.#d.leads.openBySource);
        if (/^SELECT COUNT\(\)/i.test(soql)) return count(/LastActivityDate/i.test(soql) ? this.#d.leads.stale : this.#d.leads.open);
        if (/^SELECT Id, Name\b/i.test(soql) && /LastActivityDate = null/.test(soql)) return this.#keyset(this.#d.staleLeadRows, soql);
        break;
      case "Contact":
        if (/^SELECT COUNT\(\)/i.test(soql)) return count(/AccountId = null/.test(soql) ? this.#d.contacts.noAccount : /Email = null/.test(soql) ? this.#d.contacts.noEmail : this.#d.contacts.total);
        if (/^SELECT Id, Name\b/i.test(soql)) return this.#keyset(/AccountId = null/.test(soql) ? this.#d.contactsNoAccount : this.#d.contactsNoEmail, soql);
        break;
      case "Case":
        return this.#cases(soql);
      case "CaseHistory":
        return page(this.#d.supportCases.history.filter((h) => within(h.CreatedDate, soql, "CreatedDate")).map(({ Id: _id, Field: _f, ...h }) => h));
      case "CaseMilestone":
        return page(this.#d.supportCases.milestones.filter((m) => within(m.StartDate, soql, "StartDate")));
      case "CaseStatus":
        return page(this.#d.caseStatuses ?? org.CASE_STATUSES);
      case "CaseArticle": {
        const closed = new Set(this.#d.supportCases.cases.filter((c) => c.IsClosed && within(c.ClosedDate, soql, "ClosedDate")).map((c) => c.Id));
        // The link's own date ends the read too, as an article can be attached after its case closed (DECISIONS.md 481).
        return page(upTo(this.#d.supportCases.articles, soql, "CreatedDate").filter((a) => closed.has(a.CaseId)).map(({ CaseId }) => ({ CaseId })));
      }
      case "Group":
        if (!/Type = 'Queue'/.test(soql)) break;
        return page([...org.CASE_QUEUES, ...org.OTHER_QUEUES]);
      case "QueueSobject":
        return page(org.QUEUE_SOBJECTS.filter((q) => !/SobjectType = 'Case'/.test(soql) || q.SobjectType === "Case"));
      case "GroupMember":
        return page(org.QUEUE_MEMBERS);
      case "BusinessHours":
        return page(org.BUSINESS_HOURS);
      case "SlaProcess":
        return page(org.SLA_PROCESSES);
      case "MilestoneType":
        return page(org.MILESTONE_TYPES);
      case "ServiceChannel":
        return page(org.SERVICE_CHANNELS);
      case "QueueRoutingConfig":
        return page(org.ROUTING_CONFIGS);
      case "AgentWork":
        return page(this.#d.supportCases.work.filter((w) => within(w.RequestDateTime, soql, "RequestDateTime")).map(({ Id: _id, ...w }) => w));
      case "Macro":
        return page(org.MACROS);
      case "MacroUsage":
        return page(org.MACRO_USAGE);
      case "QuickText":
        return page(org.QUICK_TEXT);
      case "QuickTextUsage":
        return page(org.QUICK_TEXT_USAGE);
      // Agents aren't enabled in the synthetic org.
      case "BotDefinition":
        return unsupported(object);
      case "KnowledgeArticleVersion":
        return /PublishStatus = 'Online'/.test(soql) ? page(org.ARTICLES) : reject("MALFORMED_QUERY", "Implementation restriction: KnowledgeArticleVersion query must filter on PublishStatus or Id");
      case "KnowledgeArticleViewStat":
        return page(org.ARTICLE_VIEWS);
      // Messaging, chat and voice aren't set up in the synthetic org.
      case "MessagingSession":
      case "LiveChatTranscript":
      case "VoiceCall":
        return unsupported(object);
    }
    return reject("MALFORMED_QUERY", `The synthetic org doesn't answer this query: ${soql.slice(0, 120)}`);
  }

  /** Case reads: monthly and origin counts, open cases, and cases closed in the year. */
  #cases(soql: string): Json | { error: { errorCode: string; message: string } } {
    const all = this.#d.supportCases.cases;
    const month = (field: "CreatedDate" | "ClosedDate") => {
      const groups = new Map<string, { y: number; m: number; Priority: string | null; n: number }>();
      for (const c of all) {
        const value = c[field];
        if (!value || !within(value, soql, field) || (field === "ClosedDate" && !c.IsClosed)) continue;
        const [y, m] = londonMonth(value);
        const key = `${y}-${m}-${c.Priority}`;
        const g = groups.get(key) ?? { y, m, Priority: c.Priority, n: 0 };
        g.n++;
        groups.set(key, g);
      }
      return page([...groups.values()]);
    };
    if (/CALENDAR_YEAR\(convertTimezone\(CreatedDate\)\)/.test(soql)) return month("CreatedDate");
    if (/CALENDAR_YEAR\(convertTimezone\(ClosedDate\)\)/.test(soql)) return month("ClosedDate");
    if (/GROUP BY Origin/.test(soql)) {
      const counts = new Map<string | null, number>();
      for (const c of all.filter((x) => within(x.CreatedDate, soql, "CreatedDate"))) counts.set(c.Origin, (counts.get(c.Origin) ?? 0) + 1);
      return page([...counts].map(([Origin, n]) => ({ Origin, n })));
    }
    if (/WHERE IsClosed = false/.test(soql)) return page(upTo(all, soql, "CreatedDate").filter((c) => !c.IsClosed).map(({ Id, Status, Priority, Origin, OwnerId, CreatedDate, ContactId, AccountId }) => ({ Id, Status, Priority, Origin, OwnerId, CreatedDate, ContactId, AccountId })));
    if (/WHERE IsClosed = true AND ClosedDate >=/.test(soql)) {
      return page(all.filter((c) => c.IsClosed && within(c.ClosedDate, soql, "ClosedDate")).map(({ Id, CreatedDate, ClosedDate, Priority, Origin, OwnerId, Type, Reason }) => ({ Id, CreatedDate, ClosedDate, Priority, Origin, OwnerId, Type, Reason })));
    }
    return reject("MALFORMED_QUERY", `The synthetic org doesn't answer this case query: ${soql.slice(0, 120)}`);
  }

  /** Emails on cases: the first replies, or a count of those coming in, each to its own end as well as its case's. */
  #caseEmails(soql: string): Json {
    const recent = new Set(this.#d.supportCases.cases.filter((c) => within(c.CreatedDate, soql, "CreatedDate")).map((c) => c.Id));
    const incoming = /Incoming = true/.test(soql);
    const rows = upTo(this.#d.supportCases.replies, soql, "MessageDate").filter((r) => r.Incoming === incoming && recent.has(r.ParentId));
    if (/^SELECT COUNT\(\)/i.test(soql)) return { totalSize: rows.length, done: true, records: [] };
    return page(rows.map(({ ParentId, MessageDate }) => ({ ParentId, MessageDate })));
  }

  #toolingItem(soql: string): ToolingItem | null {
    const id = soql.match(/\bWHERE Id = '([A-Za-z0-9]+)'/)?.[1];
    return id ? (TOOLING.items.get(id) ?? null) : null;
  }

  #keyset(rows: Array<{ Id: string }>, soql: string): Json {
    const after = soql.match(/\bId > '([^']+)'/)?.[1];
    let sorted = this.#sorted.get(rows);
    if (!sorted) {
      sorted = [...rows].sort((a, b) => a.Id.localeCompare(b.Id));
      this.#sorted.set(rows, sorted);
    }
    const limit = Number(soql.match(/\bLIMIT (\d+)/)?.[1] ?? sorted.length);
    // The first row after `after`, found by halving.
    let low = 0;
    let high = sorted.length;
    while (after && low < high) {
      const mid = (low + high) >> 1;
      if (sorted[mid]!.Id.localeCompare(after) <= 0) low = mid + 1;
      else high = mid;
    }
    return page(sorted.slice(low, low + limit));
  }

  /** The rows a keyset read can see, to its end on `field`: derived once for each end, so its sorted copy is kept. */
  #upTo<T extends { Id: string }>(name: string, rows: T[], where: string, field: string): T[] {
    const end = until(where, field);
    return end === "\uffff" ? rows : this.#derive(`${name} to ${end}`, () => upTo(rows, where, field));
  }

  /**
   * A synthetic deal keeps no LastModifiedDate. A stage, amount or close date
   * change writes a history row, as in Salesforce, and any other edit is in
   * `editedAt`, so it's the latest of the deal's CreatedDate, its rows' and that.
   */
  #lastModified(o: org.SyntheticOpportunity): string {
    if (!this.#modified) {
      this.#modified = new Map(Object.entries(this.#editedAt));
      for (const h of this.#d.pipeline.history) if (h.CreatedDate > (this.#modified.get(h.OpportunityId) ?? "")) this.#modified.set(h.OpportunityId, h.CreatedDate);
    }
    const row = this.#modified.get(o.Id) ?? "";
    return row > o.CreatedDate ? row : o.CreatedDate;
  }

  /**
   * The facts as they stand: a deal closed in the pipeline the simulator holds
   * is in its closed category, as Salesforce moves it, never in the open one it
   * had. The synthetic org's facts are of open deals only, so it answers as it
   * always did; a test's later org with a deal closed since doesn't.
   */
  #facts(): typeof org.FORECAST_FACTS {
    if (!this.#closedFacts) {
      const closed = new Map(this.#d.pipeline.opportunities.filter((o) => o.IsClosed).map((o) => [o.Id, o.IsWon ? "Closed" : "Omitted"]));
      this.#closedFacts = closed.size === 0 ? this.#d.forecastFacts : this.#d.forecastFacts.map((f) => (closed.has(f.OpportunityId) ? { ...f, ForecastCategoryName: closed.get(f.OpportunityId)! } : f));
    }
    return this.#closedFacts;
  }

  /** A list derived from the records for one kind of query, made the first time it's asked for. */
  #derive<T extends { Id: string }>(key: string, make: () => T[]): T[] {
    let rows = this.#derived.get(key);
    if (!rows) {
      rows = make();
      this.#derived.set(key, rows);
    }
    return rows as T[];
  }

  #fieldUsage(soql: string, object: string, where: string): Json {
    const recent = /CreatedDate/.test(where);
    const totals = this.#d.recordTotals[object]!;
    const row: Record<string, number> = { total: recent ? totals.recent : totals.total };
    for (const match of soql.matchAll(/COUNT\(([A-Za-z0-9_]+__c)\) (f\d+)/g)) row[match[2]!] = org.fieldFilled(object, match[1]!, recent, this.#d.recordTotals);
    return page([row]);
  }

  /** The inventory's fill rates: records and each field's filled count, for one object (DECISIONS.md 604). */
  #fillCounts(soql: string, object: string): Json | { error: { errorCode: string; message: string } } {
    // The read-only user has no access to custom objects' records.
    if (this.#readOnly && object.endsWith("__c")) return unsupported(object);
    const counts = soql.match(/COUNT\(/g)?.length ?? 0;
    if (this.#maxCounts && counts > this.#maxCounts.limit) return reject(this.#maxCounts.errorCode, `Synthetic Co refuses a query of ${counts} counts.`);
    const total = org.inventoryTotal(object);
    const row: Record<string, number> = { n: total };
    for (const match of soql.matchAll(/COUNT\(([A-Za-z0-9_]+)\) (f\d+)/g)) row[match[2]!] = org.inventoryFilled(object, match[1]!, total);
    return page([row]);
  }

  /** Whether a query's filter names the connected user, and no one else. */
  #isConnected(where: string): boolean {
    const ids = [...where.matchAll(/AssigneeId = '([^']*)'/g)].map((m) => m[1]);
    return ids.length > 0 && ids.every((id) => id === org.CONNECTED_USER.id);
  }

  /** Records by record type in the query's window on CreatedDate, at both ends, as one group for each type and one for none. */
  #recordTypeCounts(soql: string, object: string): Json | { error: { errorCode: string; message: string } } {
    // The read-only user has no access to custom objects' records.
    if (this.#readOnly && object.endsWith("__c")) return unsupported(object);
    const rows: org.RecordTypeGroup[] = this.#recordTypeGroups
      ? (this.#recordTypeGroups[object] ?? [])
      : object === "Opportunity"
        ? this.#d.pipeline.opportunities.map((o) => ({ RecordTypeId: org.recordTypeOfDeal(o), CreatedDate: o.CreatedDate, n: 1 }))
        : object === "Case"
          ? this.#d.supportCases.cases.map((c) => ({ RecordTypeId: org.recordTypeOfCase(c), CreatedDate: c.CreatedDate, n: 1 }))
          : (org.RECORD_TYPE_GROUPS[object] ?? []);
    const counts = new Map<string | null, number>();
    for (const row of rows) if (within(row.CreatedDate, soql, "CreatedDate")) counts.set(row.RecordTypeId, (counts.get(row.RecordTypeId) ?? 0) + row.n);
    return page([...counts].sort(([a], [b]) => (a ?? "").localeCompare(b ?? "")).map(([RecordTypeId, c]) => ({ RecordTypeId, c })));
  }

  #ownership(object: string): Json | { error: { errorCode: string; message: string } } {
    if (object === "Opportunity") {
      const byOwner = new Map<string, number>();
      for (const o of this.#d.pipeline.opportunities) byOwner.set(o.OwnerId, (byOwner.get(o.OwnerId) ?? 0) + 1);
      return page([...byOwner].map(([OwnerId, c]) => ({ OwnerId, c })));
    }
    // The read-only user has no access to custom objects' records.
    if (this.#readOnly && object.endsWith("__c")) return unsupported(object);
    const rows = this.#d.ownership[object];
    if (rows) return page(rows.map(([n, c]) => ({ OwnerId: org.userId(n), c })));
    return { error: { errorCode: "INVALID_FIELD", message: "No such column 'OwnerId'" } };
  }
}
