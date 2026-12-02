import { XMLParser } from "fast-xml-parser";
import { EmailPattern } from "../privacy/email.ts";
import { redactSecrets } from "../privacy/secrets.ts";
import { flowDetail, METADATA_READING, validationRuleDetail } from "../handbook/detail.ts";
import type { HandbookFlow, HandbookValidationRule, ValidationRuleCoverage } from "../handbook/schema.ts";

export type FlowSummary = {
  name: string;
  label: string;
  status: string;
  processType: string;
  apiVersion: number;
  object: string | null;
  triggerType: string | null;
  scheduled: boolean;
  dmlOrActions: number;
  withFault: number;
  loops: number;
  hardcodedUserIds: number;
  hardcodedOtherIds: number;
  hardcodedEmails: number;
  /** Record updates that write back to the record that started the flow. */
  sameRecordUpdates: number;
  /** Has a description, the only place Salesforce keeps why a flow exists. */
  described: boolean;
  path: string;
};

export type WorkflowSummary = {
  object: string;
  path: string;
  rules: Array<{ name: string; active: boolean; timeTriggers: number; actions: number; described: boolean }>;
};

export type ValidationRuleSummary = { object: string; name: string; active: boolean; described: boolean };
// Own custom fields only. Help text is what a user sees, a description is for whoever maintains the field.
export type CustomFieldSummary = { object: string; name: string; described: boolean; helpText: boolean };
/** `name` is the developer name, `label` what Setup shows (DECISIONS.md 412). */
export type RecordTypeSummary = { object: string; name: string; label: string; active: boolean };

// Where a user or field is mentioned. Values are metadata paths. Raw XML isn't
// kept: what the rules and guards need is here, and less kept is less to leak.
export type ReferenceIndex = { users: Record<string, string[]>; fields: Record<string, string[]> };

export type UnreadKind = "workflowRules" | "validationRules";
export const UNREAD_LABELS: Record<UnreadKind, string> = { workflowRules: "Workflow Rules", validationRules: "Validation rules" };

/** Why a kind the caller needs wasn't read whole, or null when everything it needs was. */
export function unreadReason(bundle: MetadataBundle, needs: UnreadKind[]): string | null {
  const kind = needs.find((k) => bundle.unread?.[k]);
  if (!kind) return null;
  // A whole head of ours per kind, so the passed-on route knows it (DECISIONS.md 702, 743).
  const read = { reason: bundle.unread![kind]! };
  return kind === "workflowRules" ? `Workflow Rules couldn't be read: ${read.reason}` : `Validation rules couldn't be read: ${read.reason}`;
}

/**
 * What the handbook keeps of each flow and validation rule, beside the
 * summaries (DECISIONS.md 451), and which reading made it (484): undefined in
 * a checkpoint read before that was kept, which the handbook says as null.
 */
export type HandbookDetail = { flows: HandbookFlow[]; validationRules: HandbookValidationRule[]; validationRulesCover: ValidationRuleCoverage; handbookReading?: number };

export type MetadataBundle = {
  /** How it was read: one Metadata API retrieve, or Tooling item by item for a connection that can't use the Metadata API. */
  route?: "retrieve" | "tooling";
  /**
   * Kinds of metadata that exist but whose contents couldn't be searched, such as
   * assignment rules on the Tooling route. A clean reference search isn't proof
   * while this has anything in it.
   */
  unsearched?: string[];
  /**
   * Kinds the Tooling route couldn't read whole, with why. Unlike `unsearched`,
   * which only affects reference guards, any rule or metric that counts one of
   * these is not measurable while it's here (rule 5). Flows have no entry: if
   * they can't be read whole, the bundle is unavailable.
   */
  unread?: Partial<Record<UnreadKind, string>>;
  flows: FlowSummary[];
  workflows: WorkflowSummary[];
  validationRules: ValidationRuleSummary[];
  customFields: CustomFieldSummary[];
  recordTypes: RecordTypeSummary[];
  /** Every object with a definition in the retrieve, whatever it holds. */
  objects: string[];
  references: ReferenceIndex;
  filesRead: number;
  /** Undefined in a checkpoint from before version 7 of the step; version 7's flows have no paths. */
  handbook?: HandbookDetail;
  /**
   * When a retrieve that also named further standard objects failed and this
   * bundle is from one more naming only the four: the ones it named, and why it
   * failed (DECISIONS.md 460). Kept so the reason isn't lost.
   */
  retrieveFallback?: { named: string[]; reason: string };
};

// Arrays are forced so one child element parses the same as many.
const ARRAY_TAGS = new Set(["rules", "actions", "workflowTimeTriggers", "validationRules", "fields", "recordCreates", "recordUpdates", "recordDeletes", "actionCalls", "loops", "recordTypes"]);

// The parser's own decoder takes the five named entities and leaves a numeric
// reference such as &#34; as text, which would hide a quoted value from the
// handbook's redaction and from a formula's references (DECISIONS.md 471). This
// takes both in one pass, so each is decoded exactly once: &amp;#34; is the text
// &#34;, never a quote. HTML's names, such as &nbsp;, aren't XML's and stay as
// text, as does a reference to anything that isn't an XML character, such as
// &#0;. The parser hands it text outside CDATA only, as XML reads references.
// Entities a document declares for itself aren't taken: metadata declares none.
const NAMED: Record<string, string> = { lt: "<", gt: ">", amp: "&", quot: '"', apos: "'" };
const REFERENCE = /&(?:#(\d+)|#x([\dA-Fa-f]+)|(lt|gt|amp|quot|apos));/g;
const xmlCharacter = (n: number): boolean => n === 0x9 || n === 0xa || n === 0xd || (n >= 0x20 && n <= 0xd7ff) || (n >= 0xe000 && n <= 0xfffd) || (n >= 0x10000 && n <= 0x10ffff);
function decodeReferences(text: string): string {
  return text.replace(REFERENCE, (reference, decimal: string | undefined, hex: string | undefined, name: string | undefined) => {
    if (name) return NAMED[name]!;
    const code = decimal === undefined ? parseInt(hex!, 16) : Number(decimal);
    return xmlCharacter(code) ? String.fromCodePoint(code) : reference;
  });
}
/** Exported so the simulator's Tooling view decodes as a retrieve does (DECISIONS.md 476). */
export const entityDecoder = { decode: decodeReferences, reset() {}, setXmlVersion() {}, setExternalEntities() {}, addInputEntities() {} };
const parser = new XMLParser({ ignoreAttributes: true, parseTagValue: false, isArray: (name) => ARRAY_TAGS.has(name), entityDecoder });

const USER_ID = /\b005[A-Za-z0-9]{12}(?:[A-Za-z0-9]{3})?\b/g;
// The scrub's address pattern, scanned in linear time: raw org metadata can hold long runs (DECISIONS.md 850, 852).
const EMAIL: RegExp = new EmailPattern();
const CUSTOM_FIELD = /\b[A-Za-z][A-Za-z0-9_]*__c\b/g;
// A record id as a whole element value, which is how Flow stores a hardcoded one.
const ELEMENT_USER_ID = />005[A-Za-z0-9]{12,15}</g;
const ELEMENT_OTHER_ID = />(?:00G|00E|00e|012|701|0ML|00X|0D2)[A-Za-z0-9]{12,15}</g;
const ELEMENT_EMAIL = />[\w.%+-]+@[\w-]+(?:\.[\w-]+)+</g;

export const normaliseUserKey = (value: string): string => (/^005/.test(value) ? value.slice(0, 15) : value.toLowerCase());

function addRefs(index: Record<string, string[]>, values: Iterable<string>, path: string): void {
  for (const value of new Set(values)) (index[value] ??= []).push(path);
}

/** Indexes user ids, emails and custom field names mentioned in a piece of metadata or code. */
export function indexReferences(index: ReferenceIndex, text: string, path: string): void {
  const users = [...(text.match(USER_ID) ?? []), ...(text.match(EMAIL) ?? [])].map(normaliseUserKey);
  addRefs(index.users, users, path);
  addRefs(index.fields, text.match(CUSTOM_FIELD) ?? [], path);
}

const hasText = (value: unknown): boolean => typeof value === "string" ? value.trim().length > 0 : value !== undefined && value !== null && String(value).trim().length > 0;

const distinct = (text: string, re: RegExp): number => new Set(text.match(re) ?? []).size;

// A Process Builder keeps its object in processMetadataValues, not on start.
function flowObject(flow: Record<string, any>): string | null {
  if (flow.start?.object) return String(flow.start.object);
  const values = [flow.processMetadataValues ?? []].flat() as Array<{ name?: string; value?: { stringValue?: string } }>;
  return values.find((v) => v.name === "ObjectType")?.value?.stringValue ?? null;
}

// An update targets the triggering record through $Record, or as a lookup on the
// same object filtered to $Record.Id. A lookup with other filters updates siblings.
function isSameRecordUpdate(update: Record<string, any>, object: string | null): boolean {
  if (String(update.inputReference ?? "") === "$Record") return true;
  if (!object || update.object !== object) return false;
  const filters = [update.filters ?? []].flat() as Array<{ value?: { elementReference?: string } }>;
  return filters.length === 0 || filters.some((f) => f.value?.elementReference === "$Record.Id");
}

type IdCounts = Pick<FlowSummary, "hardcodedUserIds" | "hardcodedOtherIds" | "hardcodedEmails">;

// The retrieve gives XML and Tooling gives JSON with the same element names, so
// both go through one summary. Tooling sends null for an absent element, and
// typed values where the XML parser gives strings, hence the != null checks.
function summariseFlow(name: string, path: string, flow: Record<string, any>, ids: IdCounts): FlowSummary {
  const start = flow.start ?? {};
  const list = (value: unknown): Array<Record<string, any>> => (value == null ? [] : [value].flat());
  const risky = [...list(flow.recordCreates), ...list(flow.recordUpdates), ...list(flow.recordDeletes), ...list(flow.actionCalls)];
  return {
    name,
    label: String(flow.label ?? ""),
    status: String(flow.status ?? "Unknown"),
    processType: String(flow.processType ?? "Flow"),
    apiVersion: Number(flow.apiVersion ?? 0),
    object: flowObject(flow),
    triggerType: start.triggerType ? String(start.triggerType) : null,
    scheduled: Boolean(start.schedule),
    dmlOrActions: risky.length,
    withFault: risky.filter((e) => e.faultConnector != null).length,
    loops: list(flow.loops).length,
    ...ids,
    described: hasText(flow.description),
    sameRecordUpdates: list(flow.recordUpdates).filter((u) => isSameRecordUpdate(u, start.object ? String(start.object) : null)).length,
    path,
  };
}

function parseFlow(path: string, xml: string): { summary: FlowSummary; detail: HandbookFlow } {
  const flow = (parser.parse(xml) as { Flow: Record<string, any> }).Flow;
  const name = path.replace(/^flows\//, "").replace(/\.flow(-meta\.xml)?$/, "");
  const summary = summariseFlow(name, path, flow, {
    hardcodedUserIds: distinct(xml, ELEMENT_USER_ID),
    hardcodedOtherIds: distinct(xml, ELEMENT_OTHER_ID),
    hardcodedEmails: distinct(xml, ELEMENT_EMAIL),
  });
  return { summary, detail: flowDetailMetadata(name, flow) };
}

/** A flow's detail for the handbook, from either route: the one place both read it. */
export function flowDetailMetadata(name: string, flow: Record<string, any>): HandbookFlow {
  return flowDetail(name, flow, flowObject(flow));
}

/** Every string and number in a parsed document, which is what an XML element's text would be. */
function leafValues(value: unknown, out: string[] = []): string[] {
  if (value === null || value === undefined) return out;
  if (typeof value === "object") for (const child of Object.values(value)) leafValues(child, out);
  else out.push(String(value));
  return out;
}

const whole = (re: RegExp): RegExp => new RegExp(`^${re.source.slice(1, -1)}$`);
const LEAF_USER_ID = whole(ELEMENT_USER_ID);
const LEAF_OTHER_ID = whole(ELEMENT_OTHER_ID);
const LEAF_EMAIL = whole(ELEMENT_EMAIL);

/**
 * A flow from Tooling's `Flow.Metadata`, already redacted. Ids and emails are
 * counted over whole values, as the XML route counts whole elements.
 */
export function summariseFlowMetadata(name: string, metadata: Record<string, any>): FlowSummary {
  const values = leafValues(metadata);
  const count = (re: RegExp): number => new Set(values.filter((v) => re.test(v))).size;
  return summariseFlow(name, `flows/${name}.flow`, metadata, { hardcodedUserIds: count(LEAF_USER_ID), hardcodedOtherIds: count(LEAF_OTHER_ID), hardcodedEmails: count(LEAF_EMAIL) });
}

/** A Workflow Rule from Tooling's `WorkflowRule.Metadata`. */
export function summariseWorkflowRule(name: string, metadata: Record<string, any>): WorkflowSummary["rules"][number] {
  const count = (value: unknown): number => (value == null ? 0 : [value].flat().length);
  return { name, active: String(metadata.active) === "true", timeTriggers: count(metadata.workflowTimeTriggers), actions: count(metadata.actions), described: hasText(metadata.description) };
}

export { hasText };

function parseWorkflow(path: string, xml: string): WorkflowSummary {
  const workflow = (parser.parse(xml) as { Workflow?: Record<string, any> }).Workflow ?? {};
  return {
    object: path.replace(/^workflows\//, "").replace(/\.workflow(-meta\.xml)?$/, ""),
    path,
    rules: ((workflow.rules ?? []) as Array<Record<string, any>>).map((r) => ({
      name: String(r.fullName ?? ""),
      active: String(r.active) === "true",
      timeTriggers: (r.workflowTimeTriggers ?? []).length,
      actions: (r.actions ?? []).length,
      described: hasText(r.description),
    })),
  };
}

function parseObject(path: string, xml: string, index: ReferenceIndex): { object: string; validationRules: ValidationRuleSummary[]; ruleDetails: HandbookValidationRule[]; customFields: CustomFieldSummary[]; recordTypes: RecordTypeSummary[] } {
  const object = path.replace(/^objects\//, "").replace(/\.object(-meta\.xml)?$/, "");
  const parsed = (parser.parse(xml) as { CustomObject?: Record<string, any> }).CustomObject ?? {};
  const customFields = ((parsed.fields ?? []) as Array<Record<string, any>>)
    .map((f) => ({ object, name: String(f.fullName ?? ""), described: hasText(f.description), helpText: hasText(f.inlineHelpText) }))
    .filter((f) => /^[A-Za-z][A-Za-z0-9_]*__c$/.test(f.name) && !/__.*__c$/.test(f.name));
  const rules = (parsed.validationRules ?? []) as Array<Record<string, any>>;
  const ruleDetails = rules.map((rule) => validationRuleDetail(object, String(rule.fullName ?? ""), rule));
  const validationRules = rules.map((rule) => {
    const name = String(rule.fullName ?? "");
    // Only the formula: the whole file also defines every field on the object,
    // and a field defining itself isn't a reference to it.
    indexReferences(index, String(rule.errorConditionFormula ?? ""), `${path}#validationRules.${name}`);
    return { object, name, active: String(rule.active) === "true", described: hasText(rule.description) };
  });
  const recordTypes = ((parsed.recordTypes ?? []) as Array<Record<string, any>>).map((r) => ({ object, name: String(r.fullName ?? ""), label: String(r.label ?? r.fullName ?? ""), active: String(r.active) === "true" }));
  return { object, validationRules, ruleDetails, customFields, recordTypes };
}

/**
 * Turns the unzipped retrieve into summaries. A file that can't be parsed fails
 * the extractor. `standardObjects` are the ones the retrieve named in full: its
 * wildcard brings custom objects only, so theirs are the only standard objects'
 * rules it holds besides `rulesOnly` (DECISIONS.md 455). From a `rulesOnly`
 * object it keeps the validation rules, their detail and what their formulas
 * mention, and not the object, its fields or its record types, so nothing else
 * counts it (DECISIONS.md 460).
 */
export function parseMetadataBundle(files: Record<string, string>, standardObjects: readonly string[] = [], rulesOnly: readonly string[] = []): MetadataBundle {
  const validationRulesCover: ValidationRuleCoverage = { customObjects: "all", standardObjects: [...standardObjects, ...rulesOnly] };
  const bundle: MetadataBundle = { route: "retrieve", unsearched: [], flows: [], workflows: [], validationRules: [], customFields: [], recordTypes: [], objects: [], references: { users: {}, fields: {} }, filesRead: 0, handbook: { flows: [], validationRules: [], validationRulesCover, handbookReading: METADATA_READING } };
  const onlyRules = new Set(rulesOnly);
  for (const [path, raw] of Object.entries(files).sort(([a], [b]) => a.localeCompare(b))) {
    if (path === "package.xml") continue;
    const xml = redactSecrets(raw);
    bundle.filesRead++;
    if (path.startsWith("flows/")) {
      const { summary, detail } = parseFlow(path, xml);
      bundle.flows.push(summary);
      bundle.handbook!.flows.push(detail);
      indexReferences(bundle.references, xml, path);
    } else if (path.startsWith("workflows/")) {
      bundle.workflows.push(parseWorkflow(path, xml));
      indexReferences(bundle.references, xml, path);
    } else if (path.startsWith("objects/")) {
      const parsed = parseObject(path, xml, bundle.references);
      bundle.validationRules.push(...parsed.validationRules);
      bundle.handbook!.validationRules.push(...parsed.ruleDetails);
      if (onlyRules.has(parsed.object)) continue;
      bundle.customFields.push(...parsed.customFields);
      bundle.recordTypes.push(...parsed.recordTypes);
      bundle.objects.push(parsed.object);
    } else {
      indexReferences(bundle.references, xml, path);
    }
  }
  return bundle;
}
