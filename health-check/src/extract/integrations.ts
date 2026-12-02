import { isUnavailable, type OrgLimit } from "../salesforce/client.ts";
import type { UserRow } from "./users.ts";
import { daysBefore, limitsReadingOf, readSoql, soqlWindow, type Extractor, type Sourced, type SourceInfo } from "./types.ts";

// What the integrations area reads beyond what security and "Your org,
// documented" already hold: who is API-only, the org's API and async Apex use,
// and the async jobs that ran this week. None of it is a CRM record.

export type ApiOnlySet = { Id: string; IsOwnedByProfile: boolean; Profile: { Name: string } | null };
export type ApiOnlyData = {
  sets: Sourced<ApiOnlySet[]>;
  assignments: Sourced<Array<{ AssigneeId: string; PermissionSetId: string }>>;
  /**
   * Set when the org's PermissionSet has no PermissionsApiUserOnly field, so the
   * org has no API Only User permission and nobody can be API only (DECISIONS.md 827).
   * Absent in a step kept before version 2.
   */
  noApiOnlyPermission?: true;
};

/** The field both reads filter on. One unknown column refuses a whole query, so it is looked for first. */
export const API_ONLY_FIELD = "PermissionsApiUserOnly";

/**
 * Who is API only: on a profile with API Only User, or assigned a set with it.
 * Null when either read failed. Shared by the integration checks and the
 * inventory's holders (DECISIONS.md 735).
 */
export function apiOnlyOf(data: ApiOnlyData): ((u: UserRow) => boolean) | null {
  const { sets, assignments } = data;
  if (sets.status !== "ok" || assignments.status !== "ok") return null;
  const profiles = new Set(sets.data.flatMap((s) => (s.IsOwnedByProfile && s.Profile ? [s.Profile.Name] : [])));
  const assigned = new Set(assignments.data.map((a) => a.AssigneeId));
  return (u: UserRow): boolean => profiles.has(u.Profile?.Name ?? "") || assigned.has(u.Id);
}

// Profiles and permission sets apart, as for Modify All Data: a profile's grant
// reaches its users through the profile, a permission set's through assignment.
export const apiOnlyExtractor: Extractor<ApiOnlyData> = {
  id: "api-only",
  // 2: PermissionSet is described first, and an org without the field isn't asked (DECISIONS.md 827).
  version: 2,
  async run(ctx) {
    // Described first, as the inventory's risky permissions step does. A describe that
    // can't be read leaves the step as it was before 827: both queries are sent.
    const source: SourceInfo = { kind: "rest", path: "sobjects/PermissionSet/describe" };
    let fields: Array<{ name: string }> | null = null;
    try {
      fields = (await ctx.client.describe<{ fields: Array<{ name: string }> }>("PermissionSet")).fields;
    } catch (err) {
      if (!isUnavailable(err)) throw err;
    }
    // A System Administrator's describe lists every permission field the org has (taken from one org, DECISIONS.md 827),
    // so a field that isn't there is a permission the org doesn't have: nobody holds it, which is true.
    if (fields && !fields.some((f) => f.name === API_ONLY_FIELD)) {
      return {
        sets: { status: "ok", data: [], source, truncated: false },
        assignments: { status: "ok", data: [], source, truncated: false },
        noApiOnlyPermission: true,
      };
    }
    return {
      sets: await readSoql<ApiOnlySet>(ctx, "SELECT Id, IsOwnedByProfile, Profile.Name FROM PermissionSet WHERE PermissionsApiUserOnly = true"),
      assignments: await readSoql(ctx, "SELECT AssigneeId, PermissionSetId FROM PermissionSetAssignment WHERE PermissionSet.PermissionsApiUserOnly = true AND PermissionSet.IsOwnedByProfile = false AND Assignee.IsActive = true"),
    };
  },
};

/** The org's use of its daily allocations, as the connection first read them. */
export const apiLimitsExtractor: Extractor<Sourced<Record<string, OrgLimit>>> = {
  id: "api-limits",
  version: 1,
  run(ctx) {
    const source = { kind: "rest", path: `/services/data/v${ctx.client.apiVersion}/limits` } as const;
    // The run's first reading, before its own calls (DECISIONS.md 726).
    const { reported: limits, unread } = limitsReadingOf(ctx);
    // Refused at connect, it says why in our words (DECISIONS.md 702).
    if (unread) return Promise.resolve({ status: "unavailable", reason: unread, source });
    if (Object.keys(limits).length === 0) return Promise.resolve({ status: "unavailable", reason: "The org reported none of the daily limits we read.", source });
    return Promise.resolve({ status: "ok", data: limits, source, truncated: false });
  },
};

/** How far back jobs are read. We haven't confirmed how long Salesforce keeps them (QUESTIONS.md), so a week. */
export const ASYNC_JOB_DAYS = 7;
const ASYNC_JOB_MAX_ROWS = 10_000;

export type AsyncJobRow = { Id: string; JobType: string; Status: string; NumberOfErrors: number | null; ApexClass: { Name: string } | null; CreatedDate: string };

// The error text (ExtendedStatus) isn't read: it can quote a record.
export const asyncJobsExtractor: Extractor<Sourced<AsyncJobRow[]>> = {
  id: "async-jobs",
  version: 1,
  run: (ctx) =>
    readSoql<AsyncJobRow>(ctx, `SELECT Id, JobType, Status, NumberOfErrors, ApexClass.Name, CreatedDate FROM AsyncApexJob WHERE ${soqlWindow("CreatedDate", daysBefore(ctx.now, ASYNC_JOB_DAYS), ctx.now)}`, { maxRecords: ASYNC_JOB_MAX_ROWS }),
};
