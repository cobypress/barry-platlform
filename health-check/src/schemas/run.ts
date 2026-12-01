import { z } from "zod";
import { DateRange, Timestamp } from "./common.ts";

export const RunStatus = z.enum([
  "extracting",
  "stopped_budget",
  "analysing",
  "awaiting_manual",
  "in_review",
  "released",
  "failed",
]);
export type RunStatus = z.infer<typeof RunStatus>;

// One step maps to one BullMQ job in Milestone 5.
export const RunStep = z.object({
  id: z.string().min(1),
  version: z.number().int().positive(),
  status: z.enum(["pending", "done", "failed"]),
  calls: z.number().int().nonnegative(),
  finishedAt: Timestamp.nullable(),
  error: z.string().nullable(),
});
export type RunStep = z.infer<typeof RunStep>;

export const RunBudget = z.object({
  stopAtShare: z.number().gt(0).lte(1),
  dailyLimit: z.number().int().nonnegative().nullable(),
  usedAtStart: z.number().int().nonnegative().nullable(),
  usedAtLastCheck: z.number().int().nonnegative().nullable(),
  callsMade: z.number().int().nonnegative(),
  stoppedReason: z.string().nullable(),
});
export type RunBudget = z.infer<typeof RunBudget>;

/** Complete reads set-up, records and usage. Essentials, the set-up review, never reads CRM records (roadmap 2.2). */
export const RunScope = z.enum(["complete", "essentials"]);
export type RunScope = z.infer<typeof RunScope>;

/**
 * The wider metadata retrieve failed and the four standard objects were read
 * instead (DECISIONS.md 460): the objects it also named, and Salesforce's
 * reason. Object API names and an error, never a record, so the raw notes can
 * say so (DECISIONS.md 425).
 */
export const RetrieveFallback = z.object({ named: z.array(z.string()), reason: z.string() });
export type RetrieveFallback = z.infer<typeof RetrieveFallback>;

/**
 * A read Salesforce refused, so its checks were not measurable and the run
 * went on (DECISIONS.md 702): the step, what was read, and Salesforce's code
 * and status. For us, never the customer, who reads only the plain reason.
 * Salesforce's message isn't kept: it can quote a record's id or a value.
 * `lost`: Salesforce didn't answer the read (an outage, a timeout, an answer
 * we couldn't read), so it may pass; absent for a refusal.
 */
export const RefusedRead = z.object({ step: z.string().min(1), read: z.string().min(1), code: z.string().min(1), status: z.number().int(), field: z.string().regex(/^[A-Za-z][A-Za-z0-9_]{0,79}$/).optional(), lost: z.literal(true).optional() });
export type RefusedRead = z.infer<typeof RefusedRead>;

/**
 * What the engine knew about the org before reading it (DECISIONS.md 710):
 * its edition as Salesforce names it, and for each capability the reads
 * depend on whether the org has it, and how that was learned. Absent is only
 * ever a fact from Salesforce's documentation about the edition, or a field
 * only orgs with the feature have; anything less certain is unknown, and its
 * reads are made. `skipped`: each read the run didn't make because of it.
 * Salesforce's names and our words only, never a record.
 */
export const CapabilityStatus = z.enum(["present", "absent", "unknown"]);
export type CapabilityStatus = z.infer<typeof CapabilityStatus>;
export const OrgCapability = z.object({ id: z.string().min(1), status: CapabilityStatus, from: z.string().min(1) });
export type OrgCapability = z.infer<typeof OrgCapability>;
export const SkippedRead = z.object({ step: z.string().min(1), read: z.string().min(1), capability: z.string().min(1) });
export type SkippedRead = z.infer<typeof SkippedRead>;
export const OrgProfile = z.object({
  edition: z.string().nullable(),
  capabilities: z.array(OrgCapability),
  skipped: z.array(SkippedRead).default([]),
});
export type OrgProfile = z.infer<typeof OrgProfile>;

/**
 * Who stands behind what the customer reads (DECISIONS.md 688). Consultant: a
 * person approves every section and releases. Automatic: the machine checks
 * decide, and no person's name is ever recorded for them. Releasing an
 * automatic run isn't built: rule 10 holds until the owner rewords it.
 */
export const ReviewMode = z.enum(["consultant", "automatic"]);
export type ReviewMode = z.infer<typeof ReviewMode>;

export const Run = z.object({
  id: z.string().min(1),
  // A scan is the free set-up teaser (roadmap Stage 5): never reviewed, released or made into documents.
  // A pulse is Barometer Ongoing's monthly re-check against its baseline: never reviewed, drafted or made into documents (DECISIONS.md 135).
  product: z.enum(["barometer", "scan", "pulse"]).default("barometer"),
  customerRef: z.string().nullable(),
  orgId: z.string().min(15).max(18),
  isSandbox: z.boolean(),
  connectionKind: z.enum(["sf-cli", "oauth"]),
  status: RunStatus,
  modules: z.array(z.string()).min(1),
  // Runs from before scopes existed were all complete.
  scope: RunScope.default("complete"),
  ruleSetVersion: z.string().min(1),
  calibrationHash: z.string().min(1),
  baselineRunId: z.string().nullable(),
  asOf: Timestamp,
  analysisWindow: DateRange,
  apiVersion: z.string().min(1),
  budget: RunBudget,
  steps: z.array(RunStep),
  benchmarkOptIn: z.boolean(),
  createdBy: z.string().min(1),
  startedAt: Timestamp,
  finishedAt: Timestamp.nullable(),
  // Absent when the wider retrieve worked, or wasn't tried.
  retrieveFallback: RetrieveFallback.optional(),
  // Absent when Salesforce refused no read.
  readsRefused: z.array(RefusedRead).optional(),
  // Every run stored before decision 688 was consultant-led, so absent reads as that.
  reviewMode: ReviewMode.default("consultant"),
  // A pulse shown through an automatic check's gate (DECISIONS.md 746): its digest is checked by code, as an automatic
  // run's is (756). Set only then, so every other run.json is as before.
  gated: z.literal(true).optional(),
  // Analysed with the areas' own reasons (DECISIONS.md 769), so its documents print each unscored area's reason whole.
  // Every analysis sets it since 781; a run analysed before without it renders as it did.
  areaReasons: z.literal(true).optional(),
  // Absent on a run stored before decision 710.
  orgProfile: OrgProfile.optional(),
});
export type Run = z.infer<typeof Run>;

/** Whether code checks this run's digest (DECISIONS.md 693, 746, 756): an automatic run, or a pulse shown through an automatic check's gate. */
export const checkedByCode = (run: Pick<Run, "reviewMode" | "gated">): boolean => run.reviewMode === "automatic" || run.gated === true;

