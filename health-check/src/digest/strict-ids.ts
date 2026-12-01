// The strict shadow's ids and words, as its log lines and the run's row both
// say them (DECISIONS.md 775, 812). No imports: the console's test reads the
// record's schema through HC_ENGINE_ROOT, and the schema reads these.

/** The strict check's kinds of text, in the order its log line lists them. */
export const STRICT_KINDS = [
  "title", "summary", "recommendation", "notMeasurableReason", "valueTexts", "hoursBasis", "fixPrompt",
  "metricLabel", "metricDefinition", "metricAssumptions", "metricExclusions", "metricReason",
  "readiness", "paths", "plan", "score", "value", "other",
] as const;
export type StrictKind = (typeof STRICT_KINDS)[number];

/** A rule id, metric id or block owner as the shadow records it: ours, and never a figure or a word of the org's. */
export const OWNER = /^[a-z]+(?:[.:#][a-z0-9_-]+)+$/;
/**
 * The longest owner id named. The longest of ours today is 39 characters, the
 * metric "historic.win_rate_including_no_decision"; a test measures every owner
 * the strict check can name (rule, metric, readiness, area and run-wide block)
 * and pins that one.
 */
export const OWNER_ID_MAX = 64;
/** The owner every id that isn't one of ours is counted under, never named. */
export const OTHER_OWNER = "other";
/** The most owners the record and the line name; the rest are counted under "other" (DECISIONS.md 812). */
export const MAX_SHADOW_OWNERS = 100;

/**
 * An owner as it is named: one of our ids (OWNER's shape, no digit, so nothing
 * figure-like, and no longer than OWNER_ID_MAX), or "other". The log line and
 * the record both name owners through this, so they can't differ.
 */
export const shadowOwner = (id: string): string => (OWNER.test(id) && id.length <= OWNER_ID_MAX && !/\d/.test(id) ? id : OTHER_OWNER);

/** A failure's word: an error's name or a type, letters only. */
export const FAILED_WORD = /^[A-Za-z]{1,40}$/;
/** The shadow's failure as it is said: its error's name ("timeout", "RangeError") where that is a word, otherwise "other". */
export const shadowFailedWord = (name: string): string => (FAILED_WORD.test(name) ? name : OTHER_OWNER);
