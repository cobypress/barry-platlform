import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ALLOWED_OPERATIONS, ALLOWED_SOAP_OPERATIONS, authorise, ForbiddenOperationError, type SfRequest } from "../allowlist.ts";
import { UnfilterableFieldError } from "../soql.ts";

const V = "/services/data/v66.0";
const q = (soql: string): string => `?q=${encodeURIComponent(soql)}`;

const soapBody = (operation: string, inner = ""): string =>
  `<?xml version="1.0"?><soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/" xmlns:met="http://soap.sforce.com/2006/04/metadata"><soapenv:Header><met:SessionHeader><met:sessionId>x</met:sessionId></met:SessionHeader></soapenv:Header><soapenv:Body><met:${operation}>${inner}</met:${operation}></soapenv:Body></soapenv:Envelope>`;

const soap = (operation: string, action = operation): SfRequest => ({
  method: "POST",
  path: "/services/Soap/m/66.0",
  headers: { "Content-Type": "text/xml", SOAPAction: `"${action}"` },
  body: soapBody(operation),
});

const composite = (requests: unknown[], extra: Record<string, unknown> = {}): SfRequest => ({
  method: "POST",
  path: `${V}/composite/batch`,
  body: JSON.stringify({ haltOnError: false, batchRequests: requests, ...extra }),
});

/** A Composite call (DECISIONS.md 908): reads only, each subrequest a bare GET. */
const compositeCall = (requests: unknown[], extra: Record<string, unknown> = {}): SfRequest => ({
  method: "POST",
  path: `${V}/composite`,
  body: JSON.stringify({ allOrNone: false, compositeRequest: requests, ...extra }),
});

const blocked = (request: SfRequest): void => assert.throws(() => authorise(request), ForbiddenOperationError, `${request.method} ${request.path}`);

const ALLOWED: Array<[string, SfRequest]> = [
  ["rest.versions", { method: "GET", path: "/services/data/" }],
  ["rest.limits", { method: "GET", path: `${V}/limits` }],
  ["rest.recordCount", { method: "GET", path: `${V}/limits/recordCount` }],
  ["rest.query", { method: "GET", path: `${V}/query${q("SELECT Id FROM Account")}` }],
  ["rest.queryMore", { method: "GET", path: `${V}/query/01g000000000001AAA-2000` }],
  ["rest.describeGlobal", { method: "GET", path: `${V}/sobjects` }],
  ["rest.describe", { method: "GET", path: `${V}/sobjects/Account/describe` }],
  ["tooling.query", { method: "GET", path: `${V}/tooling/query${q("SELECT Id FROM ApexClass")}` }],
  ["tooling.queryMore", { method: "GET", path: `${V}/tooling/query/01g000000000001AAA-200` }],
  ["analytics.reportDescribe", { method: "GET", path: `${V}/analytics/reports/00O000000000001AAA/describe` }],
  ["connect.organization", { method: "GET", path: `${V}/connect/organization` }],
  ["rest.compositeBatch", composite([{ method: "GET", url: `v66.0/query${q("SELECT Id FROM Account")}` }])],
  ["rest.composite", compositeCall([{ method: "GET", url: `${V}/query${q("SELECT COUNT(Id) n FROM Account")}`, referenceId: "count0" }, { method: "GET", url: `${V}/sobjects/Account/describe`, referenceId: "describe0" }])],
  ["metadata.retrieve", soap("retrieve")],
  ["metadata.checkRetrieveStatus", soap("checkRetrieveStatus")],
];

describe("what the allowlist permits", () => {
  // The guarantee rests on this list alone, whoever signs in (DECISIONS 151), so
  // a route can't be added without joining the method checks below.
  test("every operation it can return is listed here, and nothing else", () => {
    assert.deepEqual(ALLOWED.map(([id]) => id).sort(), [...ALLOWED_OPERATIONS].sort());
    assert.deepEqual(ALLOWED_OPERATIONS.filter((id) => id.startsWith("metadata.")).sort(), [...ALLOWED_SOAP_OPERATIONS].map((o) => `metadata.${o}`).sort());
  });

  for (const [id, request] of ALLOWED) {
    test(id, () => assert.equal(authorise(request), id));
  }

  test("every allowed path refuses every other HTTP method", () => {
    for (const [, request] of ALLOWED) {
      for (const method of ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]) {
        if (method === request.method) continue;
        blocked({ ...request, method });
      }
    }
  });
});

describe("writes are refused", () => {
  const cases: Array<[string, SfRequest]> = [
    ["create a record", { method: "POST", path: `${V}/sobjects/Account`, body: "{}" }],
    ["update a record", { method: "PATCH", path: `${V}/sobjects/Account/001000000000001AAA`, body: "{}" }],
    ["delete a record", { method: "DELETE", path: `${V}/sobjects/Account/001000000000001AAA` }],
    ["upsert by external id", { method: "PATCH", path: `${V}/sobjects/Account/Ext__c/1`, body: "{}" }],
    ["sObject collections", { method: "POST", path: `${V}/composite/sobjects`, body: "{}" }],
    ["a composite call with no subrequests", { method: "POST", path: `${V}/composite`, body: "{}" }],
    ["composite graph", { method: "POST", path: `${V}/composite/graph`, body: "{}" }],
    ["composite tree", { method: "POST", path: `${V}/composite/tree/Account`, body: "{}" }],
    ["Tooling create", { method: "POST", path: `${V}/tooling/sobjects/ApexClass`, body: "{}" }],
    ["Tooling composite", { method: "POST", path: `${V}/tooling/composite/batch`, body: "{}" }],
    ["bulk ingest", { method: "POST", path: `${V}/jobs/ingest`, body: "{}" }],
    ["bulk query job", { method: "POST", path: `${V}/jobs/query`, body: "{}" }],
    ["legacy bulk", { method: "POST", path: "/services/async/66.0/job", body: "" }],
    ["partner SOAP", { method: "POST", path: "/services/Soap/u/66.0", body: "" }],
    ["Tooling SOAP", { method: "POST", path: "/services/Soap/T/66.0", body: "" }],
    ["REST deploy", { method: "POST", path: `${V}/metadata/deployRequest`, body: "" }],
    ["invocable action", { method: "POST", path: `${V}/actions/standard/emailSimple`, body: "{}" }],
    ["flow interview", { method: "POST", path: `${V}/actions/custom/flow/Do_Thing`, body: "{}" }],
    ["Tooling update", { method: "PATCH", path: `${V}/tooling/sobjects/ApexClass/01p000000000001AAA`, body: "{}" }],
    ["Tooling delete", { method: "DELETE", path: `${V}/tooling/sobjects/ApexClass/01p000000000001AAA` }],
    ["Tooling run tests", { method: "POST", path: `${V}/tooling/runTestsAsynchronous`, body: "{}" }],
    ["Tooling query by POST", { method: "POST", path: `${V}/tooling/query`, body: "{}" }],
    ["REST metadata retrieve", { method: "POST", path: `${V}/metadata/retrieveRequest`, body: "{}" }],
    ["dashboard refresh", { method: "PUT", path: `${V}/analytics/dashboards/01Z000000000001AAA`, body: "" }],
    ["report create", { method: "POST", path: `${V}/analytics/reports`, body: "{}" }],
  ];
  for (const [name, request] of cases) test(name, () => blocked(request));
});

describe("GET is not automatically safe", () => {
  // These are why the allowlist is by path. Each is a GET that changes the org
  // or reaches code we can't vouch for.
  const cases: Array<[string, string]> = [
    ["anonymous Apex", `${V}/tooling/executeAnonymous/?anonymousBody=delete%20[select%20id%20from%20account];`],
    ["run tests", `${V}/tooling/runTestsSynchronous/?classnames=Foo`],
    ["custom Apex REST", "/services/apexrest/barry/close-case"],
    ["a single record", `${V}/sobjects/Account/001000000000001AAA`],
    ["recent items", `${V}/recent`],
    ["search", `${V}/search?q=FIND%20%7Bx%7D`],
    ["queryAll", `${V}/queryAll${q("SELECT Id FROM Account")}`],
    ["user password", `${V}/sobjects/User/005000000000001AAA/password`],
    ["describe layouts", `${V}/sobjects/Account/describe/layouts`],
    ["OAuth endpoint", "/services/oauth2/userinfo"],
    ["a page", "/apex/SomePage"],
    ["a Tooling record", `${V}/tooling/sobjects/ApexClass/01p000000000001AAA`],
    ["a Tooling describe", `${V}/tooling/sobjects/ApexClass/describe`],
    ["Tooling completions", `${V}/tooling/completions?type=apex`],
    ["a Tooling queryAll", `${V}/tooling/queryAll${q("SELECT Id FROM ApexClass")}`],
  ];
  for (const [name, path] of cases) test(name, () => blocked({ method: "GET", path }));
});

// DECISIONS.md 73: report definitions through the Analytics API, for a
// connection that can't use the Metadata API. Only a report's describe.
describe("the Analytics API", () => {
  const report = `${V}/analytics/reports/00O000000000001AAA`;
  test("a 15-character report id", () => assert.equal(authorise({ method: "GET", path: `${V}/analytics/reports/00O000000000001/describe` }), "analytics.reportDescribe"));
  test("running a report, which returns its rows", () => blocked({ method: "GET", path: report }));
  test("running a report asynchronously", () => blocked({ method: "POST", path: `${report}/instances`, body: "{}" }));
  test("a report run's results", () => blocked({ method: "GET", path: `${report}/instances/0LG000000000001AAA` }));
  test("saving or deleting a report", () => {
    blocked({ method: "PATCH", path: report, body: "{}" });
    blocked({ method: "DELETE", path: report });
    blocked({ method: "POST", path: `${V}/analytics/reports`, body: "{}" });
  });
  test("the report list and dashboards", () => {
    blocked({ method: "GET", path: `${V}/analytics/reports` });
    blocked({ method: "GET", path: `${V}/analytics/dashboards/01Z000000000001AAA/describe` });
  });
  test("a describe with parameters, or of something that isn't a report", () => {
    blocked({ method: "GET", path: `${report}/describe?includeDetails=true` });
    blocked({ method: "GET", path: `${V}/analytics/reports/001000000000001AAA/describe` });
    blocked({ method: "GET", path: `${V}/analytics/reports/00O000000000001AAA/describe/x` });
  });
});

// DECISIONS.md 740: the Connect REST API's Organization resource, approved by the owner on 25 November 2026 for the
// currency of a single-currency org. That one resource, GET, with no parameters: nothing else in Connect.
describe("the Connect REST API", () => {
  const org = `${V}/connect/organization`;
  test("with a trailing slash", () => assert.equal(authorise({ method: "GET", path: `${org}/` }), "connect.organization"));
  test("any write to it", () => {
    for (const method of ["POST", "PUT", "PATCH", "DELETE"]) blocked({ method, path: org, body: "{}" });
  });
  test("parameters, a body, or anything under it", () => {
    blocked({ method: "GET", path: `${org}?x=1` });
    blocked({ method: "GET", path: `${org}?_HttpMethod=PATCH` });
    blocked({ method: "GET", path: org, body: "{}" });
    blocked({ method: "GET", path: `${org}/x` });
    blocked({ method: "GET", path: `${org}/../users/me` });
    blocked({ method: "GET", path: `${V}/connect/organization%2Fx` });
  });
  test("every other Connect resource: people, feeds, files, communities, the root", () => {
    for (const rest of ["", "/", "/users/me", "/users/005000000000001AAA", "/communities", "/files/users/me", "/feeds/news/me", "/chatter/users/me", "/organizations"]) {
      blocked({ method: "GET", path: `${V}/connect${rest}` });
    }
    blocked({ method: "GET", path: `${V}/chatter/users/me` });
    blocked({ method: "GET", path: "/services/data/connect/organization" });
  });
});

describe("tricks are refused", () => {
  test("_HttpMethod override on a POST", () => blocked({ ...composite([]), path: `${V}/composite/batch?_HttpMethod=PATCH` }));
  test("_HttpMethod override in any case on a GET", () => blocked({ method: "GET", path: `${V}/limits?_httpmethod=DELETE` }));
  test("X-HTTP-Method-Override header", () => blocked({ method: "GET", path: `${V}/limits`, headers: { "x-http-method-override": "PATCH" } }));
  test("path traversal into a write route", () => blocked({ method: "GET", path: `${V}/query/../sobjects/Account/001` }));
  test("encoded path traversal", () => blocked({ method: "GET", path: `${V}/query/%2e%2e/sobjects/Account` }));
  test("encoded slash", () => blocked({ method: "GET", path: `${V}/sobjects/Account%2Fdescribe` }));
  test("a full URL to another host", () => blocked({ method: "GET", path: "https://evil.example.com/services/data/v66.0/limits" }));
  test("a protocol-relative URL", () => blocked({ method: "GET", path: "//evil.example.com/services/data/v66.0/limits" }));
  test("a GET with a body", () => blocked({ method: "GET", path: `${V}/limits`, body: "{}" }));
  test("a second q, which might be the one Salesforce reads", () => {
    blocked({ method: "GET", path: `${V}/query${q("SELECT Id FROM Account")}&q=${encodeURIComponent("SELECT Id FROM Account FOR UPDATE")}` });
  });
  test("a tab that a URL parser would drop", () => blocked({ method: "GET", path: `${V}/query?q=SELECT%20Id%20FROM%20Account%20FO\tR%20VIEW` }));
  test("a raw newline", () => blocked({ method: "GET", path: `${V}/query?q=SELECT\nId` }));
  test("an extra parameter on a query", () => blocked({ method: "GET", path: `${V}/query${q("SELECT Id FROM Account")}&x=1` }));
  test("a parameter on a route that takes none", () => blocked({ method: "GET", path: `${V}/limits?x=1` }));
  test("a lower-case method isn't assumed to be GET", () => blocked({ method: "get", path: `${V}/limits` }));
});

describe("SOQL through the allowed routes", () => {
  test("a query with no q parameter", () => blocked({ method: "GET", path: `${V}/query` }));
  test("FOR VIEW writes LastViewedDate", () => blocked({ method: "GET", path: `${V}/query${q("SELECT Id FROM Account LIMIT 1 FOR VIEW")}` }));
  test("FOR REFERENCE writes LastReferencedDate", () => blocked({ method: "GET", path: `${V}/query${q("SELECT Id FROM Account FOR REFERENCE")}` }));
  test("FOR UPDATE locks records", () => blocked({ method: "GET", path: `${V}/query${q("SELECT Id FROM Account FOR UPDATE")}` }));
  test("the same through Tooling", () => blocked({ method: "GET", path: `${V}/tooling/query${q("SELECT Id FROM ApexClass FOR VIEW")}` }));
  test("an unfilterable field is stopped before it costs a call", () => {
    assert.throws(() => authorise({ method: "GET", path: `${V}/query${q("SELECT Id FROM LoginHistory WHERE Status = 'Success'")}` }), UnfilterableFieldError);
  });
});

describe("composite batch", () => {
  const sub = (url: string, method = "GET") => ({ method, url });
  const select = `v66.0/query${q("SELECT Id FROM Account")}`;

  test("a write subrequest", () => blocked(composite([sub("v66.0/sobjects/Account", "POST")])));
  test("a PATCH subrequest", () => blocked(composite([sub("v66.0/sobjects/Account/001000000000001AAA", "PATCH")])));
  test("a GET to a path that isn't a query", () => blocked(composite([sub("v66.0/sobjects/Account/001000000000001AAA")])));
  test("Tooling, which can come back empty through composite", () => blocked(composite([sub(`v66.0/tooling/query${q("SELECT Id FROM ApexClass")}`)])));
  test("one bad subrequest among good ones", () => blocked(composite([sub(select), sub("v66.0/sobjects/Account", "POST")])));
  test("unsafe SOQL inside a subrequest", () => blocked(composite([sub(`v66.0/query${q("SELECT Id FROM Account FOR VIEW")}`)])));
  test("a subrequest that smuggles a body", () => blocked(composite([{ ...sub(select), richInput: { Name: "x" } }])));
  test("an override inside a subrequest", () => blocked(composite([sub(`${select}&_HttpMethod=DELETE`)])));
  test("an override in another case", () => blocked(composite([sub(`${select}&_HTTPMETHOD=DELETE`)])));
  test("a second q inside a subrequest", () => blocked(composite([sub(`${select}&q=${encodeURIComponent("SELECT Id FROM Account FOR VIEW")}`)])));
  test("a raw tab inside a subrequest", () => blocked(composite([sub(`v66.0/query?q=SELECT%20Id%20FROM%20Account%20FO\tR%20VIEW`)])));
  test("more than 25 subrequests", () => blocked(composite(Array.from({ length: 26 }, () => sub(select)))));
  test("an empty batch", () => blocked(composite([])));
  test("an unexpected top-level key", () => blocked(composite([sub(select)], { allOrNone: true })));
  test("a body that isn't JSON", () => blocked({ method: "POST", path: `${V}/composite/batch`, body: "not json" }));
  // A key given twice is read as its last copy here; Salesforce's parser may take another. Only the plain
  // form JSON.stringify writes is let through (DECISIONS.md 908), and this route's rule changed with it.
  describe("a body only in its plain form", () => {
    const raw = (body: string): SfRequest => ({ method: "POST", path: `${V}/composite/batch`, body });
    const url = JSON.stringify(select);
    test("the plain form passes", () => assert.equal(authorise(raw(`{"haltOnError":false,"batchRequests":[{"method":"GET","url":${url}}]}`)), "rest.compositeBatch"));
    test("a duplicate method", () => blocked(raw(`{"haltOnError":false,"batchRequests":[{"method":"POST","method":"GET","url":${url}}]}`)));
    test("a duplicate url", () => blocked(raw(`{"haltOnError":false,"batchRequests":[{"method":"GET","url":"v66.0/sobjects/Account","url":${url}}]}`)));
    test("a duplicate batchRequests", () => blocked(raw(`{"haltOnError":false,"batchRequests":[{"method":"POST","url":"v66.0/sobjects/Account"}],"batchRequests":[{"method":"GET","url":${url}}]}`)));
    test("insignificant whitespace", () => {
      blocked(raw(`{"haltOnError": false,"batchRequests":[{"method":"GET","url":${url}}]}`));
      blocked(raw(`${JSON.stringify({ haltOnError: false, batchRequests: [sub(select)] })}\n`));
      blocked(raw(JSON.stringify({ haltOnError: false, batchRequests: [sub(select)] }, null, 2)));
    });
  });
});

// DECISIONS.md 908: Salesforce's Composite call, for the fill-rate step's counts and describes. Each
// subrequest is rebuilt as a GET and passed through authorise itself, then must be a REST query or a
// describe: a strict subset of what a direct GET may read.
describe("composite", () => {
  const sub = (url: string, referenceId = "r0", method = "GET") => ({ method, url, referenceId });
  const select = `${V}/query${q("SELECT COUNT(Id) n FROM Account")}`;
  const describeAccount = `${V}/sobjects/Account/describe`;
  const subs = (n: number, url = describeAccount) => Array.from({ length: n }, (_, i) => sub(url, `r${i}`));

  test("allOrNone may be left out, or false", () => {
    assert.equal(authorise({ method: "POST", path: `${V}/composite`, body: JSON.stringify({ compositeRequest: [sub(select)] }) }), "rest.composite");
    assert.equal(authorise(compositeCall([sub(select)])), "rest.composite");
  });
  test("25 subrequests, 5 of them queries", () => assert.equal(authorise(compositeCall([...subs(5, select), ...subs(20).map((s, i) => ({ ...s, referenceId: `d${i}` }))])), "rest.composite"));

  // The composite batch cases, each in this route's shape.
  test("a write subrequest", () => blocked(compositeCall([sub(`${V}/sobjects/Account`, "r0", "POST")])));
  test("a PATCH subrequest", () => blocked(compositeCall([sub(`${V}/sobjects/Account/001000000000001AAA`, "r0", "PATCH")])));
  test("a DELETE subrequest", () => blocked(compositeCall([sub(`${V}/sobjects/Account/001000000000001AAA`, "r0", "DELETE")])));
  test("a POST to the query route", () => blocked(compositeCall([sub(select, "r0", "POST")])));
  test("a lower-case get", () => blocked(compositeCall([sub(select, "r0", "get")])));
  test("a GET to a path that isn't a query or a describe", () => blocked(compositeCall([sub(`${V}/sobjects/Account/001000000000001AAA`)])));
  test("Tooling", () => {
    blocked(compositeCall([sub(`${V}/tooling/query${q("SELECT Id FROM ApexClass")}`)]));
    blocked(compositeCall([sub(`${V}/tooling/sobjects/ApexClass/describe`)]));
  });
  test("routes a direct GET may take, but not inside composite", () => {
    for (const url of [`${V}/limits`, `${V}/limits/recordCount`, "/services/data/", `${V}/sobjects`, `${V}/query/01g000000000001AAA-2000`, `${V}/analytics/reports/00O000000000001AAA/describe`, `${V}/connect/organization`]) blocked(compositeCall([sub(url)]));
  });
  test("composite inside composite", () => {
    blocked(compositeCall([sub(`${V}/composite`)]));
    blocked(compositeCall([sub(`${V}/composite/batch`)]));
  });
  test("one bad subrequest among good ones", () => blocked(compositeCall([sub(select, "r0"), sub(`${V}/sobjects/Account`, "r1", "POST")])));
  test("unsafe SOQL inside a subrequest", () => {
    for (const soql of ["SELECT Id FROM Account FOR VIEW", "SELECT Id FROM Account FOR REFERENCE", "SELECT Id FROM Account FOR UPDATE", "DELETE FROM Account"]) blocked(compositeCall([sub(`${V}/query${q(soql)}`)]));
  });
  test("an unfilterable field is stopped as a direct GET's is", () => {
    assert.throws(() => authorise(compositeCall([sub(`${V}/query${q("SELECT Id FROM LoginHistory WHERE Status = 'Success'")}`)])), UnfilterableFieldError);
  });
  test("a subrequest that smuggles a body", () => {
    blocked(compositeCall([{ ...sub(select), body: { Name: "x" } }]));
    blocked(compositeCall([{ ...sub(select), richInput: { Name: "x" } }]));
  });
  test("a subrequest with headers", () => blocked(compositeCall([{ ...sub(select), httpHeaders: { "X-HTTP-Method-Override": "PATCH" } }])));
  test("a subrequest with any other key, or without one of its three", () => {
    blocked(compositeCall([{ ...sub(select), x: 1 }]));
    blocked(compositeCall([{ method: "GET", url: select }]));
    blocked(compositeCall([{ url: select, referenceId: "r0" }]));
    blocked(compositeCall([{ method: "GET", referenceId: "r0" }]));
  });
  test("a subrequest that isn't an object", () => {
    blocked(compositeCall([select]));
    blocked(compositeCall([null]));
    blocked(compositeCall([[sub(select)]]));
  });
  test("an override inside a subrequest", () => blocked(compositeCall([sub(`${select}&_HttpMethod=DELETE`)])));
  test("an override in another case", () => blocked(compositeCall([sub(`${select}&_HTTPMETHOD=DELETE`)])));
  test("an override on a describe", () => blocked(compositeCall([sub(`${describeAccount}?_HttpMethod=DELETE`)])));
  test("a parameter on a describe", () => blocked(compositeCall([sub(`${describeAccount}?x=1`)])));
  test("a second q inside a subrequest", () => blocked(compositeCall([sub(`${select}&q=${encodeURIComponent("SELECT Id FROM Account FOR VIEW")}`)])));
  test("a query with no q", () => blocked(compositeCall([sub(`${V}/query`)])));
  test("a raw tab or newline inside a subrequest", () => {
    blocked(compositeCall([sub(`${V}/query?q=SELECT%20Id%20FROM%20Account%20FO\tR%20VIEW`)]));
    blocked(compositeCall([sub(`${V}/query?q=SELECT\nId%20FROM%20Account`)]));
    blocked(compositeCall([sub(`${V}/sobjects/Account/describe\u0000`)]));
  });
  test("a reference to another subrequest's answer", () => {
    blocked(compositeCall([sub(`${V}/sobjects/@{r0.name}/describe`, "r1")]));
    blocked(compositeCall([sub(`${V}/query?q=SELECT%20Id%20FROM%20@{r0.name}`, "r1")]));
    blocked(compositeCall([sub(`${V}/query?q=SELECT%20Id%20FROM%20%40%7Br0.name%7D`, "r1")]));
  });
  test("a repeated or bad referenceId", () => {
    blocked(compositeCall([sub(select, "r0"), sub(describeAccount, "r0")]));
    for (const id of ["", "a b", "a-b", "a.b", "@{x}", "x".repeat(41), "é"]) blocked(compositeCall([sub(select, id)]));
    blocked(compositeCall([{ method: "GET", url: select, referenceId: 1 }]));
  });
  // As on composite batch: only the plain form JSON.stringify writes, so no key is read one way here and another by Salesforce.
  describe("a body only in its plain form", () => {
    const raw = (body: string): SfRequest => ({ method: "POST", path: `${V}/composite`, body });
    const url = JSON.stringify(select);
    test("the plain form passes", () => assert.equal(authorise(raw(`{"allOrNone":false,"compositeRequest":[{"method":"GET","url":${url},"referenceId":"r0"}]}`)), "rest.composite"));
    test("a duplicate method", () => blocked(raw(`{"allOrNone":false,"compositeRequest":[{"method":"PATCH","method":"GET","url":${url},"referenceId":"r0"}]}`)));
    test("a duplicate url", () => blocked(raw(`{"allOrNone":false,"compositeRequest":[{"method":"GET","url":"${V}/sobjects/Account/001000000000001AAA","url":${url},"referenceId":"r0"}]}`)));
    test("a duplicate compositeRequest", () => blocked(raw(`{"allOrNone":false,"compositeRequest":[{"method":"POST","url":"${V}/sobjects/Account","referenceId":"r0"}],"compositeRequest":[{"method":"GET","url":${url},"referenceId":"r0"}]}`)));
    test("insignificant whitespace", () => {
      blocked(raw(`{"allOrNone":false, "compositeRequest":[{"method":"GET","url":${url},"referenceId":"r0"}]}`));
      blocked(raw(`${JSON.stringify({ allOrNone: false, compositeRequest: [sub(select)] })}\n`));
      blocked(raw(JSON.stringify({ allOrNone: false, compositeRequest: [sub(select)] }, null, 2)));
    });
  });
  test("6 queries", () => blocked(compositeCall(subs(6, select))));
  test("26 subrequests", () => blocked(compositeCall(subs(26))));
  test("an empty call", () => blocked(compositeCall([])));
  test("allOrNone true, or anything but false", () => {
    for (const value of [true, "false", 0, null]) blocked(compositeCall([sub(select)], { allOrNone: value }));
  });
  test("an unexpected top-level key", () => {
    blocked(compositeCall([sub(select)], { collateSubrequests: true }));
    blocked(compositeCall([sub(select)], { batchRequests: [] }));
    blocked({ method: "POST", path: `${V}/composite`, body: JSON.stringify({ batchRequests: [{ method: "GET", url: `v66.0/query${q("SELECT Id FROM Account")}` }] }) });
  });
  test("a body that isn't JSON, or isn't an object", () => {
    blocked({ method: "POST", path: `${V}/composite`, body: "not json" });
    blocked({ method: "POST", path: `${V}/composite` });
    for (const body of ["null", "[]", "1", JSON.stringify([{ compositeRequest: [sub(select)] }]), JSON.stringify({ compositeRequest: {} })]) blocked({ method: "POST", path: `${V}/composite`, body });
  });
  test("a query string on the POST itself", () => {
    blocked({ ...compositeCall([sub(select)]), path: `${V}/composite?x=1` });
    blocked({ ...compositeCall([sub(select)]), path: `${V}/composite?_HttpMethod=PATCH` });
  });
  test("a describe of a path with .., %2f, // or a backslash", () => {
    for (const url of [`${V}/sobjects/../sobjects/Account/describe`, `${V}/sobjects/Account/../describe`, `${V}/sobjects/Account%2fdescribe`, `${V}/sobjects/Account%2Fx/describe`, `${V}/sobjects/%2e%2e/describe`, `//evil.example.com${V}/sobjects/Account/describe`, `${V}//sobjects/Account/describe`, `${V}/sobjects/Account\\describe`, `${V}/sobjects/Acc\\ount/describe`]) {
      blocked(compositeCall([sub(url)]));
    }
  });
  test("a url that isn't a path on the instance", () => {
    for (const url of [`https://evil.example.com${V}/sobjects/Account/describe`, `v66.0/query${q("SELECT Id FROM Account")}`, `services/data/v66.0/sobjects/Account/describe`]) blocked(compositeCall([sub(url)]));
  });
  test("a url on a version form the allowlist doesn't accept, or another version than the call's", () => {
    for (const url of ["/services/data/66.0/sobjects/Account/describe", "/services/data/v66/sobjects/Account/describe", "/services/data/vXX.X/sobjects/Account/describe", "/services/data/v66.0.1/sobjects/Account/describe", "/services/data/v65.0/sobjects/Account/describe"]) {
      blocked(compositeCall([sub(url)]));
    }
  });
  test("only the exact path: a trailing slash or anything under composite is not this route", () => {
    blocked({ ...compositeCall([sub(select)]), path: `${V}/composite/` });
    blocked({ ...compositeCall([sub(select)]), path: `${V}/composite/x` });
    blocked({ ...compositeCall([sub(select)]), path: `${V}/tooling/composite` });
    blocked({ ...compositeCall([sub(select)]), path: "/services/data/66.0/composite" });
  });
});

describe("Metadata API", () => {
  const writes = ["deploy", "deployRecentValidation", "cancelDeploy", "createMetadata", "updateMetadata", "upsertMetadata", "deleteMetadata", "renameMetadata"];
  for (const operation of writes) test(operation, () => blocked(soap(operation)));

  test("reads we don't use are refused too", () => {
    for (const operation of ["listMetadata", "readMetadata", "describeMetadata"]) blocked(soap(operation));
  });
  test("a SOAPAction that doesn't match the body", () => blocked(soap("deploy", "retrieve")));
  test("no SOAPAction", () => blocked({ ...soap("retrieve"), headers: {} }));
  test("two operations in one body", () => {
    const body = soapBody("retrieve").replace("</soapenv:Body>", "<met:deploy></met:deploy></soapenv:Body>");
    blocked({ ...soap("retrieve"), body });
  });
  test("a body that isn't SOAP", () => blocked({ ...soap("retrieve"), body: "hello" }));
  test("a POST with a query string", () => blocked({ ...soap("retrieve"), path: "/services/Soap/m/66.0?x=1" }));
});
