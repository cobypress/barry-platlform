import { XMLParser } from "fast-xml-parser";
import { SF_DEFAULTS } from "../config.ts";
import { assertSafeSoql, UnfilterableFieldError } from "./soql.ts";

// The read-only boundary (rule 6). Every request is checked here immediately
// before it's sent, against the exact bytes that would go out.
//
// It's an allowlist of paths, not of HTTP methods, because the method tells you
// little in Salesforce: GET tooling/executeAnonymous runs Apex, a GET on an Apex
// REST class can do anything, and POST ?_HttpMethod=PATCH is an update. Metadata
// retrieve, composite batch and composite are POSTs that only read, so each is
// allowed by exact endpoint and has its body inspected.

export type SfRequest = {
  method: string;
  /** Path and query only. The client adds the instance URL. */
  path: string;
  headers?: Record<string, string>;
  body?: string;
};

export class ForbiddenOperationError extends Error {
  constructor(reason: string) {
    super(`Blocked by the read-only allowlist: ${reason}`);
    this.name = "ForbiddenOperationError";
  }
}

const VERSION = String.raw`v\d{2,3}\.\d`;
const LOCATOR = String.raw`[A-Za-z0-9]{15,18}-\d+`;

const GET_ROUTES: ReadonlyArray<{ id: string; pattern: RegExp; requiresSoql?: boolean }> = [
  { id: "rest.versions", pattern: /^\/services\/data\/?$/ },
  { id: "rest.limits", pattern: new RegExp(`^/services/data/${VERSION}/limits/?$`) },
  { id: "rest.recordCount", pattern: new RegExp(`^/services/data/${VERSION}/limits/recordCount/?$`) },
  { id: "rest.query", pattern: new RegExp(`^/services/data/${VERSION}/query/?$`), requiresSoql: true },
  { id: "rest.queryMore", pattern: new RegExp(`^/services/data/${VERSION}/query/${LOCATOR}$`) },
  { id: "rest.describeGlobal", pattern: new RegExp(`^/services/data/${VERSION}/sobjects/?$`) },
  { id: "rest.describe", pattern: new RegExp(`^/services/data/${VERSION}/sobjects/[A-Za-z0-9_]+/describe/?$`) },
  { id: "tooling.query", pattern: new RegExp(`^/services/data/${VERSION}/tooling/query/?$`), requiresSoql: true },
  { id: "tooling.queryMore", pattern: new RegExp(`^/services/data/${VERSION}/tooling/query/${LOCATOR}$`) },
  // A report's definition: columns, groupings and filters. Only /describe: a GET on
  // the report itself runs it and returns rows, and /instances starts a run.
  { id: "analytics.reportDescribe", pattern: new RegExp(`^/services/data/${VERSION}/analytics/reports/00O[A-Za-z0-9]{12}(?:[A-Za-z0-9]{3})?/describe/?$`) },
  // The Connect REST API's Organization resource: org-level settings only, no records and no people. Added with
  // the owner's approval of 25 November 2026 ("Fine with a new read for the currency"), for one purpose: the
  // currency of an org without multiple currencies, which no SOQL gives (DECISIONS.md 740). This exact path, GET,
  // no parameters: nothing under it (/connect/organization/...) and no other Connect resource.
  { id: "connect.organization", pattern: new RegExp(`^/services/data/${VERSION}/connect/organization/?$`) },
];

/**
 * Every operation `authorise` can return, so a test can hold each one to the
 * method and body checks. Adding a route here without a test fails the suite.
 */
export const ALLOWED_OPERATIONS: readonly string[] = [...GET_ROUTES.map((r) => r.id), "rest.compositeBatch", "rest.composite", "metadata.retrieve", "metadata.checkRetrieveStatus"];

const COMPOSITE_BATCH = new RegExp(`^/services/data/${VERSION}/composite/batch/?$`);
// Exactly the Composite resource: nothing under it (batch has its own rule; tree, sobjects and graph are refused).
const COMPOSITE = new RegExp(`^/services/data/(${VERSION})/composite$`);
/** Salesforce's own limits on one Composite call: 25 subrequests, of which at most 5 queries. */
export const COMPOSITE_MAX_SUBREQUESTS = 25;
export const COMPOSITE_MAX_QUERIES = 5;
/** The only GET routes a Composite subrequest may take (DECISIONS.md 908): a REST query and an sObject describe. */
const COMPOSITE_ROUTES: ReadonlySet<string> = new Set(["rest.query", "rest.describe"]);
const REFERENCE_ID = /^[A-Za-z0-9_]{1,40}$/;
const COMPOSITE_SUBREQUEST = new RegExp(`^(?:/services/data/)?${VERSION}/query/?\\?`);
const METADATA_SOAP = /^\/services\/Soap\/m\/\d{2,3}\.\d$/;

export const ALLOWED_SOAP_OPERATIONS: ReadonlySet<string> = new Set(["retrieve", "checkRetrieveStatus"]);

const soapParser = new XMLParser({ removeNSPrefix: true, ignoreAttributes: true, parseTagValue: false, processEntities: false });

function assertCleanPath(path: string): void {
  if (!path.startsWith("/")) throw new ForbiddenOperationError("path must be relative to the instance");
  if (path.startsWith("//") || path.includes("\\")) throw new ForbiddenOperationError("malformed path");
  // URL parsers drop tabs and newlines, so what we checked wouldn't be what's sent.
  // The client always percent-encodes, so raw whitespace is never legitimate.
  if (/[\s\u0000-\u001f\u007f]/.test(path)) throw new ForbiddenOperationError("raw whitespace or control characters in the path");
  const pathOnly = path.split("?")[0]!;
  // Encoded slashes and dots could reach a different route than the one matched.
  if (/%2e|%2f|%5c/i.test(pathOnly) || pathOnly.split("/").some((part) => part === ".." || part === ".")) {
    throw new ForbiddenOperationError("path traversal");
  }
}

function assertNoOverrideParam(params: URLSearchParams): void {
  for (const key of params.keys()) {
    if (key.toLowerCase() === "_httpmethod") throw new ForbiddenOperationError("method override parameter");
  }
}

/** Exactly one q and nothing else. A second q could be the one Salesforce reads. */
function soqlFrom(params: URLSearchParams): string {
  const keys = [...params.keys()];
  if (keys.length !== 1 || keys[0] !== "q") throw new ForbiddenOperationError("a query takes exactly one q parameter");
  return params.get("q") ?? "";
}

function assertNoMethodOverride(request: SfRequest, params: URLSearchParams): void {
  assertNoOverrideParam(params);
  for (const header of Object.keys(request.headers ?? {})) {
    if (header.toLowerCase() === "x-http-method-override") throw new ForbiddenOperationError("method override header");
  }
}

function assertSoql(soql: string): void {
  try {
    assertSafeSoql(soql);
  } catch (err) {
    // A bad filter is a code bug with its own message, so let it through as itself.
    if (err instanceof UnfilterableFieldError) throw err;
    throw new ForbiddenOperationError(err instanceof Error ? err.message : "unsafe query");
  }
}

/**
 * A Composite body, only in the plain form JSON.stringify writes. A duplicated
 * key is read as its last copy here, and Salesforce's parser may read another,
 * so a body that isn't exactly what it parses to could ask Salesforce for what
 * was never checked. Our client writes every body this way (DECISIONS.md 908).
 */
function plainJson(body: string | undefined): unknown {
  let parsed: unknown;
  try {
    parsed = JSON.parse(body ?? "");
  } catch {
    throw new ForbiddenOperationError("composite body is not JSON");
  }
  if (body !== JSON.stringify(parsed)) throw new ForbiddenOperationError("composite body isn't in its plain form");
  return parsed;
}

function authoriseComposite(body: string | undefined): string {
  const parsed = plainJson(body);
  const batch = parsed as { batchRequests?: unknown };
  const keys = Object.keys(batch ?? {});
  if (!Array.isArray(batch?.batchRequests) || keys.some((k) => k !== "batchRequests" && k !== "haltOnError")) {
    throw new ForbiddenOperationError("composite body has an unexpected shape");
  }
  if (batch.batchRequests.length === 0 || batch.batchRequests.length > SF_DEFAULTS.compositeBatchSize) {
    throw new ForbiddenOperationError("composite batch size out of range");
  }
  for (const sub of batch.batchRequests as Array<Record<string, unknown>>) {
    if (Object.keys(sub).some((k) => k !== "method" && k !== "url")) {
      throw new ForbiddenOperationError("composite subrequest has extra fields");
    }
    if (sub.method !== "GET" || typeof sub.url !== "string") throw new ForbiddenOperationError("composite subrequests must be GET");
    // Tooling is refused here as well as being read-only by route: some Tooling
    // queries come back empty through composite batch, which looks like "no data".
    if (!COMPOSITE_SUBREQUEST.test(sub.url)) throw new ForbiddenOperationError(`composite subrequest not allowed: ${sub.url.split("?")[0]}`);
    if (/[\s\u0000-\u001f\u007f]/.test(sub.url)) throw new ForbiddenOperationError("raw whitespace or control characters in a subrequest");
    const params = new URLSearchParams(sub.url.split("?").slice(1).join("?"));
    assertNoOverrideParam(params);
    assertSoql(soqlFrom(params));
  }
  return "rest.compositeBatch";
}

/**
 * The Composite resource, for reads only (DECISIONS.md 908). Each subrequest is
 * rebuilt as the GET it is and passed through `authorise` itself, so it meets
 * every check a direct GET meets, and then must be one of two routes. So a
 * Composite call can read only what direct GETs already may, and less.
 */
function authoriseCompositeCall(pathVersion: string, body: string | undefined): string {
  const parsed = plainJson(body);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new ForbiddenOperationError("composite body has an unexpected shape");
  const call = parsed as { compositeRequest?: unknown; allOrNone?: unknown };
  if (Object.keys(call).some((k) => k !== "compositeRequest" && k !== "allOrNone") || !Array.isArray(call.compositeRequest)) {
    throw new ForbiddenOperationError("composite body has an unexpected shape");
  }
  // All or none would let one failed read halt the rest: only false, or left out.
  if ("allOrNone" in call && call.allOrNone !== false) throw new ForbiddenOperationError("composite allOrNone must be false");
  const subrequests = call.compositeRequest as unknown[];
  if (subrequests.length === 0 || subrequests.length > COMPOSITE_MAX_SUBREQUESTS) throw new ForbiddenOperationError("composite size out of range");
  const seen = new Set<string>();
  let queries = 0;
  for (const sub of subrequests) {
    if (!sub || typeof sub !== "object" || Array.isArray(sub)) throw new ForbiddenOperationError("composite subrequest is not an object");
    const { method, url, referenceId } = sub as Record<string, unknown>;
    const keys = Object.keys(sub).sort();
    // No body, no headers, nothing else: a subrequest is a bare GET.
    if (keys.join(",") !== "method,referenceId,url") throw new ForbiddenOperationError("composite subrequest must have exactly method, url and referenceId");
    if (method !== "GET") throw new ForbiddenOperationError("composite subrequests must be GET");
    if (typeof referenceId !== "string" || !REFERENCE_ID.test(referenceId)) throw new ForbiddenOperationError("composite referenceId is not allowed");
    if (seen.has(referenceId)) throw new ForbiddenOperationError("composite referenceId repeated");
    seen.add(referenceId);
    if (typeof url !== "string") throw new ForbiddenOperationError("composite subrequest url is not a string");
    // No reference to another subrequest's answer, in either spelling: what is sent must be what was checked.
    if (url.includes("@{") || /%40%7b/i.test(url)) throw new ForbiddenOperationError("composite reference substitution");
    if (/[\s\u0000-\u001f\u007f]/.test(url)) throw new ForbiddenOperationError("raw whitespace or control characters in a subrequest");
    const route = authorise({ method: "GET", path: url });
    if (!COMPOSITE_ROUTES.has(route)) throw new ForbiddenOperationError(`composite subrequest not allowed: ${route}`);
    // Each subrequest on the call's own API version.
    if (!url.startsWith(`/services/data/${pathVersion}/`)) throw new ForbiddenOperationError("composite subrequest on another API version");
    if (route === "rest.query") queries++;
  }
  if (queries > COMPOSITE_MAX_QUERIES) throw new ForbiddenOperationError("composite holds more than 5 queries");
  return "rest.composite";
}

function authoriseSoap(request: SfRequest): string {
  const headers = Object.fromEntries(Object.entries(request.headers ?? {}).map(([k, v]) => [k.toLowerCase(), v]));
  let body: unknown;
  try {
    body = (soapParser.parse(request.body ?? "") as { Envelope?: { Body?: unknown } }).Envelope?.Body;
  } catch {
    throw new ForbiddenOperationError("SOAP body is not valid XML");
  }
  const operations = body && typeof body === "object" ? Object.keys(body) : [];
  if (operations.length !== 1) throw new ForbiddenOperationError("SOAP body must hold exactly one operation");
  const operation = operations[0]!;
  if (!ALLOWED_SOAP_OPERATIONS.has(operation)) throw new ForbiddenOperationError(`Metadata API operation ${operation}`);
  const action = headers["soapaction"]?.replace(/"/g, "");
  if (action !== operation) throw new ForbiddenOperationError("SOAPAction doesn't match the body");
  return `metadata.${operation}`;
}

/** Returns the operation id, or throws. Nothing is sent unless this returns. */
export function authorise(request: SfRequest): string {
  assertCleanPath(request.path);
  const [pathOnly, ...rest] = request.path.split("?");
  const params = new URLSearchParams(rest.join("?"));
  assertNoMethodOverride(request, params);

  if (request.method === "GET") {
    if (request.body) throw new ForbiddenOperationError("GET with a body");
    const route = GET_ROUTES.find((r) => r.pattern.test(pathOnly!));
    if (!route) throw new ForbiddenOperationError(`GET ${pathOnly}`);
    if (route.requiresSoql) assertSoql(soqlFrom(params));
    else if (params.size > 0) throw new ForbiddenOperationError(`${route.id} takes no parameters`);
    return route.id;
  }

  if (request.method === "POST") {
    if (params.size > 0) throw new ForbiddenOperationError("POST with a query string");
    if (COMPOSITE_BATCH.test(pathOnly!)) return authoriseComposite(request.body);
    const composite = COMPOSITE.exec(pathOnly!);
    if (composite) return authoriseCompositeCall(composite[1]!, request.body);
    if (METADATA_SOAP.test(pathOnly!)) return authoriseSoap(request);
    throw new ForbiddenOperationError(`POST ${pathOnly}`);
  }

  throw new ForbiddenOperationError(`${request.method} ${pathOnly}`);
}
