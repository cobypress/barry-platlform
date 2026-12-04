import { test } from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";

// Every call to eng (DECISIONS.md 655), by file and what it's given. eng
// vouches that a string the types can't see as literal holds only the engine's
// words; a value read from the org must go through org instead. A new call, or
// a changed argument, fails here until review signs it off by adding it below.

const SIGNED_OFF: string[] = [
  "src/domains/automation/index.ts: [...set].sort().join(\", \")",
  "src/domains/automation/index.ts: g.kind",
  "src/domains/automation/index.ts: plural(active.length, \"active flow\")",
  "src/domains/automation/index.ts: plural(active.length, \"active flow\")",
  "src/domains/automation/index.ts: plural(active.length, \"active Process Builder\")",
  "src/domains/automation/index.ts: plural(active.length, \"active Workflow Rule\")",
  "src/domains/automation/index.ts: plural(missing, \"element\")",
  "src/domains/automation/index.ts: plural(objects, \"object\")",
  // The end-of-support day, from SUPPORT_ENDED_ON, the module's own constant, in fixed month names (DECISIONS.md 772).
  "src/domains/automation/notes.ts: onDay(SUPPORT_ENDED_ON)",
  "src/domains/automation/shared.ts: plural(count, \"active Apex trigger\")",
  // plural's own words: its first overload holds both nouns to literal types, so nothing here is the org's (DECISIONS.md 657).
  "src/engine/rule.ts: `${n} ${n === 1 ? one : many}`",
  // A number the engine formats: digits, commas and a point.
  "src/engine/said-forms.ts: n.toLocaleString(\"en-GB\")",
  // The quarter's first day, which quarterBounds works out from the run's date and the fiscal start month, a number.
  "src/domains/current-pipeline/index.ts: quarter.from",
  // The quarter's first day again, in the two reasons for quotas that can't be a real figure (DECISIONS.md 919): our date, read in review.
  "src/domains/current-pipeline/index.ts: quarter.from",
  "src/domains/current-pipeline/index.ts: quarter.from",
  // cur.stuck-in-stage 3 (DECISIONS.md 777): the day the read starts, from the run's window, and the day of a stage's
  // last entry, from the history read; each an ISO day the engine makes, none of the org's words.
  // A phrase from USER_GUARD_BLOCKERS, our own table of the guards' words; an id it doesn't know goes through org.
  "src/domains/utilisation/index.ts: phrase",
  // The analysis window's two dates, which the engine works out from the run's date: digits and dashes (DECISIONS.md 663).
  "src/domains/historic-pipeline/potential.ts: `${ctx.window.from} to ${ctx.window.to}`",
  // The same dates, and a quarter's first day, in the value periods said since DECISIONS.md 756.
  "src/domains/cpq/quoting.ts: ctx.window.from",
  "src/domains/cpq/quoting.ts: ctx.window.to",
  "src/domains/current-pipeline/index.ts: result.quarter.from",
  "src/domains/historic-pipeline/index.ts: ctx.window.from",
  "src/domains/historic-pipeline/index.ts: ctx.window.to",
  // A list price's plan, figure, billing, link and date, all from our own table in list-prices.ts (DECISIONS.md 663).
  "src/money/seat-cost.ts: `${p.plan} (${p.monthly} ${p.currency} a user a month, ${p.billing.toLowerCase()}; ${p.url}, read on ${p.checked})`",
  // Decision 743. The drivers' factor labels, our own table, alone and as the note that lists them.
  "src/domains/historic-pipeline/drivers.ts: FACTOR_NOTE",
  "src/domains/historic-pipeline/drivers.ts: factor.label",
  // The latest month end in the stage history, a date the engine works out: digits and dashes.
  "src/domains/historic-pipeline/metrics.ts: range.to",
  // DECISIONS.md 924: dates the engine works out, once marked as the org's words, now ours and each filed as a named date.
  // The login history's first whole month's first day, from the months the engine counts (both sentences).
  "src/domains/adoption/index.ts: firstDay",
  "src/domains/adoption/index.ts: firstDay",
  // The earliest end among the contracts with no renewal, only when it is a day in digits and nothing else (otherwise org()).
  "src/domains/cpq/quoting.ts: firstDay",
  // The stale-lead cut-off, the run's date less STALE_LEAD_DAYS, written by our extractor.
  "src/domains/data-quality/index.ts: health.staleBefore",
  // The day the login read starts, the run's date less the longer of 90 days and the dormant period, written by our extractor.
  "src/domains/integrations/index.ts: logins.data.from",
  "src/domains/integrations/index.ts: logins.data.from",
  "src/domains/integrations/index.ts: logins.data.from",
  "src/domains/integrations/index.ts: logins.data.from",
  // A metric's id, the engine's own, for one a rule reads that wasn't calculated.
  "src/domains/value.ts: id",
];

const ROOT = join(import.meta.dirname, "../../..");

function sources(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((e) => {
    const path = join(dir, e.name);
    if (e.isDirectory()) return e.name === "__tests__" ? [] : sources(path);
    return e.name.endsWith(".ts") ? [path] : [];
  });
}

/** The argument of each eng( call, to its matching bracket. */
function calls(text: string): string[] {
  const out: string[] = [];
  for (const m of text.matchAll(/\beng\(/g)) {
    let depth = 1;
    let i = m.index + m[0].length;
    const start = i;
    for (; i < text.length && depth > 0; i++) depth += text[i] === "(" ? 1 : text[i] === ")" ? -1 : 0;
    out.push(text.slice(start, i - 1));
  }
  return out;
}

test("every call to eng is one review signed off", () => {
  const found = sources(join(ROOT, "src"))
    .filter((p) => !p.endsWith(join("engine", "org-words.ts")))
    .flatMap((p) => calls(readFileSync(p, "utf8")).map((arg) => `${relative(ROOT, p)}: ${arg}`))
    .sort();
  assert.deepEqual(found, [...SIGNED_OFF].sort());
});
