import { pulseOfAutomaticCheck } from "./run-job.ts";
import type { WorkerStore } from "./types.ts";

// A person's Show of an automatic customer's held monthly scan (DECISIONS.md
// 746): what the console's "Show to customer" does for a held pulse. The pulse
// must be one whose baselines lead back to an automatic check of its own org,
// held only for checks a person may judge past (score_moved, reads_lost,
// mostly_unmeasured), with its would-be result kept; then that result is
// published as the pulse's, the flags are cleared by the person and an audit
// row says so, in one transaction (the store's showHeldPulse). Once shown, the
// next month's pulse is measured against it.

export async function showHeldPulse(store: WorkerStore, runId: string, by: string, at: string): Promise<{ ok: true; flagsCleared: string[] } | { ok: false; why: string }> {
  if (!addressShaped(by)) return { ok: false, why: "A Show names the person who chose it." };
  const self = await store.runLineage(runId);
  if (!self || self.product !== "pulse") return { ok: false, why: "Only an automatic customer's monthly scan is shown this way." };
  if (!(await pulseOfAutomaticCheck({ id: runId, orgId: self.orgId, baselineRunId: self.baselineRunId }, { store }))) return { ok: false, why: "Only an automatic customer's monthly scan is shown this way." };
  return store.showHeldPulse(runId, by, at);
}

/**
 * Where /\S+@\S+/ first matches, as [start, end), or null, without its
 * backtracking (DECISIONS.md 852): a run of characters that aren't spaces,
 * whole, when it holds an "@" after its first character and before its last.
 * Greedy both sides of the "@", the pattern takes the whole run or nothing.
 */
export function addressShaped(text: string): readonly [number, number] | null {
  let i = 0;
  while (i < text.length) {
    if (/\s/.test(text[i]!)) {
      i++;
      continue;
    }
    let end = i + 1;
    while (end < text.length && !/\s/.test(text[end]!)) end++;
    if (text.slice(i + 1, end - 1).includes("@")) return [i, end];
    i = end;
  }
  return null;
}
