import { mkdirSync, writeFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { BUDGET_DEFAULTS } from "../config.ts";
import { assertOutsideGit } from "../engine/run.ts";
import { checkFacts, FACTS_FILE, type Facts } from "../extract/facts.ts";
import { ApiBudget } from "../salesforce/budget.ts";
import { SalesforceClient } from "../salesforce/client.ts";
import type { ConnectionProvider } from "../salesforce/connection.ts";
import type { Transport } from "../salesforce/transport.ts";
import { checkFillRateFacts } from "./fill-rate-facts.ts";

// `hc facts`: the facts step on its own, for Black Cloud's own development org
// (DECISIONS.md 292). The provider holds the org gate: an alias or connection
// must be in HC_APPROVED_ORG_ALIASES, as for a run. It reads no records and
// retrieves no metadata, so the settings facts are left unchecked. Then the
// four fill-rate readings (DECISIONS.md 802), which a run never makes.

export type FactsRunOptions = { provider: ConnectionProvider; outDir: string; transport?: Transport; apiVersion?: string; now?: Date; stopAtShare?: number };

export async function runFacts(options: FactsRunOptions): Promise<{ dir: string; facts: Facts }> {
  assertOutsideGit(options.outDir);
  const now = options.now ?? new Date();
  const budget = new ApiBudget({ stopAtShare: options.stopAtShare ?? BUDGET_DEFAULTS.stopAtShare });
  const client = await SalesforceClient.connect(options.provider, { budget, transport: options.transport, apiVersion: options.apiVersion, sleep: options.transport ? async () => {} : undefined });
  const facts = await checkFacts(client, now, { ai: null, pardot: null });
  const before = client.budget.callsMade;
  facts.facts.push(...(await checkFillRateFacts(client)));
  facts.fillRateCalls = client.budget.callsMade - before;
  facts.calls += facts.fillRateCalls;
  // A folder per check, so `npm run questions` reads these as it reads run folders.
  const dir = join(options.outDir, `facts-${now.toISOString().slice(0, 10)}-${randomUUID().slice(0, 8)}`);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  writeFileSync(join(dir, FACTS_FILE), `${JSON.stringify(facts, null, 2)}\n`, { mode: 0o600 });
  return { dir, facts };
}

/** What `hc facts` prints: the counts, each fact that differed, and the four fill-rate readings whatever they found. */
export function factsLines(facts: Facts, dir: string): string[] {
  const count = (outcome: string): number => facts.facts.filter((f) => f.outcome === outcome).length;
  const lines = [
    `${facts.facts.length} facts in ${facts.calls} calls (${facts.fillRateCalls ?? 0} of them for the fill-rate readings): ${count("confirmed")} as expected, ${count("contradicted")} different, ${count("open")} not seen yet, ${count("not_checked")} not checked.`,
  ];
  for (const f of facts.facts.filter((x) => x.outcome === "contradicted" && !x.question.startsWith("fill-cost."))) lines.push(`  ${f.id} (${f.question}): ${f.detail}`);
  const words: Record<string, string> = { confirmed: "as expected", contradicted: "different", open: "not settled", not_checked: "not checked" };
  for (const f of facts.facts.filter((x) => x.question.startsWith("fill-cost."))) lines.push(`  ${f.id} (${f.question}), ${words[f.outcome]}: ${f.detail}`);
  lines.push(`Written to ${dir}`, `npm run questions -- ${dir}`);
  return lines;
}
