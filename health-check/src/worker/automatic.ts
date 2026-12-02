import type { Run } from "../schemas/index.ts";

// The worker's switch for automatic runs (DECISIONS.md 688). An automatic run
// is one no person reviews before the customer reads it, so it reads an org
// only with the switch on: with it off, its connect is refused and its run
// fails at its claim. With it on, it connects, is calibrated from the org's
// settings and queued (692), and its run is read, checked and released or held
// by code (693). Any org: the list of allowed orgs is gone (821), since only
// staff create automatic runs. A consultant-led run never looks here.

export type AutomaticSwitch = {
  /** HC_AUTOMATIC is exactly "on". */
  on: boolean;
};

export const AUTOMATIC_SWITCHED_OFF = "Automatic runs are switched off on this worker, so nothing was read from Salesforce.";

/** Why the switch won't let this run go on, or null: every consultant-led run, and an automatic one with the switch on. */
export function automaticRefusal(run: Pick<Run, "reviewMode">, automatic: AutomaticSwitch | undefined): string | null {
  if (run.reviewMode === "consultant") return null;
  if (!automatic?.on) return AUTOMATIC_SWITCHED_OFF;
  return null;
}

/** The one line the worker logs at start, so a deploy that changes the switch shows in the log. */
export function automaticStartLine(automatic: AutomaticSwitch): string {
  if (!automatic.on) return "Automatic runs are off: HC_AUTOMATIC isn't on, so an automatic run's connect is refused and its run fails at its claim.";
  return "Automatic runs are switched on: one connects, is calibrated and queued, and its run is checked and released or held by code.";
}
