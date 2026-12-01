import { z } from "zod";
import { Timestamp } from "../schemas/common.ts";
import { FAILED_WORD, MAX_SHADOW_OWNERS, OTHER_OWNER, OWNER, OWNER_ID_MAX, STRICT_KINDS, type StrictKind } from "../digest/strict-ids.ts";

// The strict trace's shadow on the run's own row (DECISIONS.md 812), so the
// watching period 768 and 775 ask for can be read beside each real run. Exactly
// what the two log lines say and no more: ids and counts, never a figure as
// written, a word of the org's, a name or a sentence. The run folder's file
// keeps the figures and is not copied. The console reads this column with this
// schema, through HC_ENGINE_ROOT.

/** A whole number the record can hold: never negative, never fractional, and printed in at most 16 digits. */
const Count = z.int().min(0);

/** One of our ids (a rule, metric or block), or "other": never a figure-like string, never longer than OWNER_ID_MAX. */
export const ShadowOwnerId = z
  .string()
  .max(OWNER_ID_MAX)
  .refine((id) => id === OTHER_OWNER || (OWNER.test(id) && !/\d/.test(id)), "one of our ids, or other");

const KindCounts = z.object({ checked: Count, untraced: Count }).strict();
const byKindShape = Object.fromEntries(STRICT_KINDS.map((k) => [k, KindCounts.optional()])) as Record<StrictKind, z.ZodOptional<typeof KindCounts>>;

/** The time, as an ISO time no longer than a nanosecond's precision writes it. */
const At = Timestamp.refine((t) => t.length <= 35, "an ISO time");

/** The shadow worked out: the counts, by kind and by owner, the current check's masks and whether the run would be held. */
export const StrictShadowCounts = z
  .object({
    version: z.literal(1),
    at: At,
    checked: Count,
    untraced: Count,
    byKind: z.object(byKindShape).strict(),
    byOwner: z.array(z.object({ id: ShadowOwnerId, untraced: Count.min(1) }).strict()).max(MAX_SHADOW_OWNERS),
    currentMasks: Count.nullable(),
    wouldHold: z.boolean().nullable(),
  })
  .strict();

/** The shadow failed: the word its log line gives (an error's name, "timeout"). */
export const StrictShadowFailed = z
  .object({
    version: z.literal(1),
    at: At,
    failed: z.string().regex(FAILED_WORD),
  })
  .strict();

/** The "strictShadow" JSON column on HealthCheckRun (the console's migration 20261223). One form or the other, no other key. */
export const StrictShadowAtRun = z.union([StrictShadowCounts, StrictShadowFailed]);
export type StrictShadowAtRun = z.infer<typeof StrictShadowAtRun>;

/** The longest record a run can make, in characters, held under the column's 16,000 by a test. */
export const STRICT_SHADOW_COLUMN_MAX = 16_000;
