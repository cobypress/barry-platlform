import { scrubMarked } from "../fix/marked.ts";
import { FINDING_IDENTIFIERS, oursIn, type Pseudonymiser } from "../privacy/pseudonymiser.ts";
import type { Finding, FindingOrgWords } from "../schemas/index.ts";
import { markSentence, spansIfCurrent, type MarkedSentence } from "./org-words.ts";

// A finding stored before decision 824 can hold a user's name joined in an API
// name (Jane_Doe_Sync), which the scrub of its day let through. Wherever a
// document is built from stored findings the run's names are at hand, so each
// finding is scrubbed again there, with today's scrub (DECISIONS.md 824). One
// stored since is unchanged by it: what it would take out is already gone.

/** A stored sentence's marks carried through the scrub, or none where they can't be carried exactly. */
function carried(before: string, after: string, marked: MarkedSentence | undefined, pseudonyms: Pseudonymiser): MarkedSentence | undefined {
  if (before === after) return marked;
  const spans = spansIfCurrent(before, marked);
  if (!spans) return undefined;
  const out = scrubMarked({ text: before, spans }, pseudonyms);
  return out.text === after && out.spans ? (markSentence(after, out.spans) ?? undefined) : undefined;
}

/** A stored finding scrubbed again, its marks carried where they can be. The marks themselves are hashes, never scrubbed. */
export function rescrubFinding(finding: Finding, pseudonyms: Pseudonymiser): Finding {
  const { orgWords, ...rest } = finding;
  const after = pseudonyms.scrubDeep(rest, oursIn(FINDING_IDENTIFIERS)) as Omit<Finding, "orgWords">;
  if (JSON.stringify(after) === JSON.stringify(rest)) return finding;
  if (!orgWords) return after as Finding;
  const marks: FindingOrgWords = {};
  const keep = (key: keyof FindingOrgWords, before: string | undefined, now: string | undefined): void => {
    const mark = orgWords[key] as MarkedSentence | undefined;
    if (!mark || before === undefined || now === undefined) return;
    const made = carried(before, now, mark, pseudonyms);
    if (made) (marks as Record<string, MarkedSentence>)[key] = made;
  };
  for (const key of ["title", "summary", "recommendation", "fixPrompt"] as const) keep(key, rest[key] ?? undefined, after[key] ?? undefined);
  keep("notMeasurableReason", rest.notMeasurableReason ?? undefined, after.notMeasurableReason ?? undefined);
  keep("hoursBasis", rest.effortHours?.basis, after.effortHours?.basis);
  if (rest.value.kind === "not_sized" && after.value.kind === "not_sized") keep("valueReason", rest.value.reason, after.value.reason);
  if (rest.value.kind !== "not_sized" && after.value.kind !== "not_sized") {
    keep("valuePeriod", rest.value.period, after.value.period);
    // All together or none, as they were made (DECISIONS.md 663).
    const was = rest.value.assumptions;
    const now = after.value.assumptions;
    const each = orgWords.valueAssumptions?.map((m, i) => carried(was[i]!, now[i]!, m, pseudonyms));
    if (each && each.length === now.length && each.every((m) => m !== undefined)) marks.valueAssumptions = each as MarkedSentence[];
  }
  return { ...after, ...(Object.keys(marks).length > 0 ? { orgWords: marks } : {}) } as Finding;
}
