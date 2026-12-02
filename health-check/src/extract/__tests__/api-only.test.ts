import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { SalesforceError } from "../../salesforce/client.ts";
import { API_ONLY_FIELD, apiOnlyExtractor, apiOnlyOf } from "../integrations.ts";
import type { UserRow } from "../users.ts";

// The API-only step describes PermissionSet before it asks who is API only (DECISIONS.md 827):
// an org whose PermissionSet has no PermissionsApiUserOnly field refuses both queries whole,
// so they aren't sent, and nobody is API only, which is true.

const SETS = "SELECT Id, IsOwnedByProfile, Profile.Name FROM PermissionSet WHERE PermissionsApiUserOnly = true";
const ASSIGNMENTS =
  "SELECT AssigneeId, PermissionSetId FROM PermissionSetAssignment WHERE PermissionSet.PermissionsApiUserOnly = true AND PermissionSet.IsOwnedByProfile = false AND Assignee.IsActive = true";

/** A stub client that records every call, with a describe given by the test. */
function stub(describe: () => Promise<unknown>) {
  const calls: string[] = [];
  const client = {
    describe: async (object: string) => {
      calls.push(`describe ${object}`);
      return describe();
    },
    query: async (soql: string) => {
      calls.push(soql);
      return { records: [{ Id: "0PS000000000009AAA", AssigneeId: "005000000000009AAA", PermissionSetId: "0PS000000000009AAA", IsOwnedByProfile: true, Profile: { Name: "API Only" } }], totalSize: 1, truncated: false };
    },
  };
  return { calls, ctx: { client } as never };
}

const fields = (...names: string[]) => ({ fields: names.map((name) => ({ name, label: name })) });

describe("the API-only step describes PermissionSet first (decision 827)", () => {
  test("without the field it sends neither query, both reads are ok and empty, and the mark is set", async () => {
    const { calls, ctx } = stub(async () => fields("Id", "Name", "PermissionsModifyAllData"));
    const out = await apiOnlyExtractor.run(ctx);
    assert.deepEqual(calls, ["describe PermissionSet"]);
    assert.ok(out.sets.status === "ok" && out.assignments.status === "ok");
    assert.deepEqual(out.sets.data, []);
    assert.deepEqual(out.assignments.data, []);
    assert.equal(out.noApiOnlyPermission, true);
    // apiOnlyOf answers "nobody", for the licences check and the inventory's holders alike.
    const isApiOnly = apiOnlyOf(out);
    assert.ok(isApiOnly);
    assert.equal(isApiOnly({ Id: "005000000000009AAA", Profile: { Name: "API Only" } } as UserRow), false);
  });

  test("with the field it sends today's two queries, byte for byte, and the mark is unset", async () => {
    const { calls, ctx } = stub(async () => fields("Id", API_ONLY_FIELD));
    const out = await apiOnlyExtractor.run(ctx);
    assert.deepEqual(calls, ["describe PermissionSet", SETS, ASSIGNMENTS]);
    assert.equal(out.noApiOnlyPermission, undefined);
    assert.ok(out.sets.status === "ok" && out.sets.data.length === 1);
    assert.ok(!("noApiOnlyPermission" in out));
  });

  test("with the describe refused it does what it did before: both queries, no mark", async () => {
    const { calls, ctx } = stub(async () => {
      throw new SalesforceError(403, "INSUFFICIENT_ACCESS", "no");
    });
    const out = await apiOnlyExtractor.run(ctx);
    assert.deepEqual(calls, ["describe PermissionSet", SETS, ASSIGNMENTS]);
    assert.ok(!("noApiOnlyPermission" in out));
    assert.ok(out.sets.status === "ok" && out.assignments.status === "ok");
  });

  test("a fault that isn't one read's own still stops the step, as every read's does", async () => {
    const { ctx } = stub(async () => {
      throw new SalesforceError(401, "INVALID_SESSION_ID", "no");
    });
    await assert.rejects(apiOnlyExtractor.run(ctx));
  });

  test("the step's version is raised, so a step kept at version 1 is read again", () => {
    assert.equal(apiOnlyExtractor.version, 2);
  });
});
