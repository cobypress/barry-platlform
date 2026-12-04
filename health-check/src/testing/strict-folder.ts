import { loadRun } from "../render/render-run.ts";
import { namedValuesOf, notFiguresOf } from "../worker/run-job.ts";

// What the worker gives checkedDigest from a run folder for the strict trace
// (DECISIONS.md 768, 773, 909): its named values and its not-figures. A test
// that checks a run folder's digest as the worker does passes these, since the
// strict trace now holds a check (909) and reads every value as a figure
// untraced without them.

export function strictFromFolder(dir: string): { named: ReturnType<typeof namedValuesOf>; notFigures: ReturnType<typeof notFiguresOf> } {
  return { named: namedValuesOf(dir), notFigures: notFiguresOf(dir) };
}

/** A run folder loaded as loadRun loads it, with what the worker gives the strict trace from it: `checkedDigest({ ..., ...loaded.strict })`. */
export function loadWithStrict(dir: string, options?: Parameters<typeof loadRun>[1]): ReturnType<typeof loadRun> & { strict: ReturnType<typeof strictFromFolder> } {
  return { ...loadRun(dir, options), strict: strictFromFolder(dir) };
}

/** What the worker would give the strict trace for an analysis made in memory: its own named values and not-figures (909). */
export function strictOfAnalysis(a: { named?: ReturnType<typeof namedValuesOf>; notFigures?: ReturnType<typeof notFiguresOf> }): ReturnType<typeof strictFromFolder> {
  return { named: a.named ?? {}, notFigures: a.notFigures ?? {} };
}
