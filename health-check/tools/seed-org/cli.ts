// node tools/seed-org/cli.ts <plan|setup|seed|tick|status|wipe> --org hc-seed --state <dir> [--date YYYY-MM-DD] [--yes]
// See README.md. Writes only to the pinned org (pin.ts); nothing overrides it.

import { parseArgs } from "node:util";
import { buildPlan, summarise } from "./plan.ts";
import { PinRefused, assertAlias } from "./pin.ts";
import { realRunner, Sf, type SfRunner } from "./sf.ts";
import { seed, Stop, type Refusals } from "./seed.ts";
import { stateDir } from "./state.ts";
import { UnsafeId } from "./ids.ts";
import { status, wipe } from "./status.ts";
import { tick } from "./tick.ts";
import { setup } from "./setup.ts";

const USAGE = "usage: node tools/seed-org/cli.ts <plan|setup|seed|tick|status|wipe> --org hc-seed --state <dir> [--date YYYY-MM-DD] [--yes]";
const today = (): string => new Date().toISOString().slice(0, 10);

function printRefusals(log: (s: string) => void, refusals: Refusals): void {
  if (!refusals.size) return log("The org refused nothing.");
  log("What the org refused (count, then its words):");
  for (const [line, n] of refusals) log(`  ${n} x ${line}`);
}

/** Returns the exit code. `runner` is the fake `sf` in tests. */
export function main(argv: string[], runner: SfRunner = realRunner, print: (s: string) => void = console.log): number {
  // Everything printed passes through the client's scrub, so the signed-in username never appears.
  let sf: Sf | undefined;
  const log = (s: string) => print(sf ? sf.scrub(s) : s);
  let parsed;
  try {
    parsed = parseArgs({ args: argv, allowPositionals: true, options: { org: { type: "string" }, state: { type: "string" }, date: { type: "string" }, yes: { type: "boolean" } } });
  } catch (e) {
    log(`${(e as Error).message}\n${USAGE}`);
    return 2;
  }
  const [command] = parsed.positionals;
  const { org, date } = parsed.values;
  try {
    if (command === "plan") {
      if (org !== undefined) assertAlias(org);
      const plan = buildPlan(date ?? today());
      const s = summarise(plan);
      log("Planned records (nothing is written):");
      for (const [sobject, n] of Object.entries(s.creates)) log(`  ${sobject.padEnd(16)}${String(n).padStart(5)}`);
      log(`Stage and status updates after insert: ${s.updates}`);
      log(`Closed opportunities walked through two or more stages, by outcome and path:`);
      for (const [k, n] of Object.entries(s.walkedClosed)) log(`  ${k.padEnd(20)}${String(n).padStart(5)}`);
      log(`Leads to convert: ${s.conversions}`);
      log(`Estimated sf calls for a full seed: about ${s.estimatedCalls}`);
      return 0;
    }
    if (!["setup", "seed", "tick", "status", "wipe"].includes(command ?? "")) {
      log(USAGE);
      return 2;
    }
    assertAlias(org);
    const dir = stateDir(parsed.values.state);
    sf = new Sf(runner, org);
    if (command === "setup") {
      const r = setup(sf, dir, date ?? today(), log);
      log(`sf calls made: ${r.calls}`);
      return 0;
    }
    if (command === "seed") {
      const r = seed(sf, dir, date ?? today(), log);
      log(`Made this run: ${JSON.stringify(r.made)}; updates ${r.updates}; leads converted ${r.converted}; campaign costs set ${r.costed}.`);
      printRefusals(log, r.refusals);
      log(`sf calls made: ${r.calls}`);
      return r.refusals.size ? 1 : 0;
    }
    if (command === "tick") {
      const r = tick(sf, dir, date ?? today(), log);
      printRefusals(log, r.refusals);
      log(`sf calls made: ${r.calls}`);
      return r.refusals.size ? 1 : 0;
    }
    if (command === "status") {
      const r = status(sf, dir, log);
      log(`sf calls made: ${r.calls}`);
      return 0;
    }
    if (!parsed.values.yes) {
      log("wipe deletes every record in the state from the org. Run it again with --yes to go ahead.");
      return 2;
    }
    const r = wipe(sf, dir, log);
    printRefusals(log, r.refusals);
    log(`sf calls made: ${r.calls}`);
    return r.refusals.size ? 1 : 0;
  } catch (e) {
    if (e instanceof PinRefused || e instanceof Stop || e instanceof UnsafeId) {
      log(e.message);
      return 3;
    }
    log(`Stopped: ${(e as Error).message}`);
    return 1;
  }
}

if (import.meta.main) process.exitCode = main(process.argv.slice(2));
