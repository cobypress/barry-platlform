import { z } from "zod";
import { MODELS } from "../config.ts";
import { CURRENCY_SIGNS, CURRENCY_WORDS } from "../engine/currency.ts";
import { checkNumbers, scopeDataset, type FigureSet } from "../numbercheck/index.ts";
import { tokenSource, type Pseudonymiser } from "../privacy/pseudonymiser.ts";
import type { NarrativeClient } from "./client.ts";
import { guardDeep, holdsNameOrSecret, PromptRefused, sendPrompt } from "./guard.ts";
import { AUTOMATIC_SYSTEM_PROMPT, claimsAPerson, buildPrompt, DRAFT_SCHEMA, PROMPT_MAX_CHARS, PROMPT_SEGMENTS, SYSTEM_PROMPT, type PromptSource } from "./prompt.ts";
import { cutSegmentsOf, segmentRankProblems, steeringProblems } from "./steering.ts";

/** Sent back to Claude, and kept as the reason if no draft passes. */
export const AUTOMATIC_CLAIM = "Nobody reviews this report before the customer reads it, so don't mention a consultant, a review of this report, or walking anyone through it.";

// Claude explains and code calculates. A draft is only accepted if every
// paragraph's figures trace to the sources that paragraph cites. Anything else
// is rejected, and the section keeps the engine's own text.

const Draft = z.object({
  paragraphs: z.array(z.object({ text: z.string().min(1), sources: z.array(z.string()) })).min(1),
});

export type SectionBrief = {
  title: string;
  purpose: string;
  sources: PromptSource[];
  /** The most words the section's page has room for, said in the prompt and checked on the reply (DECISIONS.md 440). */
  maxWords: number;
  model?: string;
  /** The engine has only a placeholder for this section, so an accepted draft means it no longer needs a person's input. */
  fillsPlaceholder?: boolean;
  /** People appear by role only: a draft that keeps a person's token is refused (DECISIONS.md 184). */
  rolesOnly?: boolean;
  /** An automatic run's (DECISIONS.md 693): its own system prompt, and a draft claiming a consultant or a review is sent back. */
  automatic?: boolean;
  /**
   * An automatic run whose currency isn't known by name (DECISIONS.md 700): a
   * draft naming a currency, by code or symbol, is sent back, and so is one that
   * leaves out `amountsNote` where the engine's text carries it.
   */
  noCurrencyCode?: boolean;
  amountsNote?: string;
  /** The section's own text before any draft: a verdict on the whole org a draft gives must be one this gives (DECISIONS.md 915). None, none allowed. */
  engineText?: string;
};

/** Sent back to Claude when it names a currency that nobody has named (DECISIONS.md 700). */
export const NO_CURRENCY_CODE = "This org's currency isn't known by name: write every amount as a plain number, with no currency symbol, code or name.";
/** What Claude is told up front on such a run. */
export const PLAIN_AMOUNTS = "Amounts are in the org's own currency, which we don't know by name: write amounts as plain numbers with no symbol or code.";
export const keepAmountsNote = (note: string): string => `Keep this sentence word for word, as its own sentence: "${note}"`;

export type DraftResult =
  | { status: "accepted"; body: string; model: string; attempts: number; words: number }
  | { status: "rejected"; reasons: string[]; attempts: number; unavailable?: true };

export const DRAFT_DEFAULTS = {
  effort: "high",
  maxTokens: 16_000,
  // One redraft with the failures listed. After that a person is better value.
  maxAttempts: 2,
} as const;

/**
 * How far over its target a draft may run before it's sent back. A quarter, so
 * a draft a sentence over isn't asked for again: the carry-over step protects
 * the page from what gets through (DECISIONS.md 440).
 */
export const LENGTH_TOLERANCE = 1.25;

/** Sent back, and kept as the reason, when a section's sources make a prompt longer than we send (DECISIONS.md 915). Never Claude being unavailable. */
export const PROMPT_TOO_LONG = "The sources for this section are too long to send in one prompt, so the section keeps our own text.";

/**
 * The longest paragraph checked, in characters. A section is a few hundred
 * words, and every check below reads the whole paragraph, so a longer one is
 * refused before any of them runs on it.
 */
export const PARAGRAPH_MAX_CHARS = 20_000;
export const PARAGRAPH_TOO_LONG = "A paragraph is far longer than a section can hold. Write short paragraphs within the word limit.";

/** Words as a reader counts them: every run of characters between spaces. */
export const wordCount = (paragraphs: string[]): number => paragraphs.join(" ").split(/\s+/).filter(Boolean).length;

function styleProblems(text: string): string[] {
  return /\p{Extended_Pictographic}/u.test(text.replace(/[©®™]/g, "")) ? ["Remove the emoji."] : [];
}

const PERSON_TOKEN = new RegExp(tokenSource("user|person|contact"));
// Every section, not only those with people by role: a token labelled by its record's id would print as
// plain words anyway, but the draft should say so itself, and say which is which (DECISIONS.md 684).
const ACCOUNT_TOKEN = new RegExp(tokenSource("account"), "g");
const ANY_TOKEN = new RegExp(tokenSource(), "g");

/** Sent back when a draft holds a token its section's sources don't (DECISIONS.md 915). Names the token, never the person. */
export const unsentToken = (token: string): string => `${token} isn't in this section's sources: write only the tokens the sources hold, exactly as they write them.`;

function review(text: string, set: FigureSet, allowed: Set<string>, sent: ReadonlySet<string>, pseudonyms: Pseudonymiser, rolesOnly = false): { paragraphs: string[]; problems: string[] } {
  let parsed: z.infer<typeof Draft>;
  try {
    parsed = Draft.parse(JSON.parse(text));
  } catch {
    return { paragraphs: [], problems: ["The reply wasn't valid JSON in the required shape."] };
  }
  const problems: string[] = [];
  if (parsed.paragraphs.some((p) => p.text.length > PARAGRAPH_MAX_CHARS)) return { paragraphs: [], problems: [PARAGRAPH_TOO_LONG] };
  for (const paragraph of parsed.paragraphs) {
    const unknown = paragraph.sources.filter((id) => !allowed.has(id));
    if (unknown.length) problems.push(`Cited sources that aren't in this section: ${unknown.join(", ")}.`);
    const scope = paragraph.sources.filter((id) => allowed.has(id));
    const outcome = checkNumbers(paragraph.text, scopeDataset(set, scope));
    for (const miss of outcome.unmatched) problems.push(`"${miss.raw}": ${miss.reason}.`);
    problems.push(...styleProblems(paragraph.text));
    if (holdsNameOrSecret(paragraph.text, pseudonyms)) problems.push("A paragraph holds a person's name or a secret.");
    // A token the section was never given would print as a person's or account's name it never chose: one written
    // into the org's data, which the engine shows as "[ [user:U0003] ]", turned back into a token by the draft, say.
    // The name check above sees names in the clear only, and the two token checks below only a person's token where
    // people go by role and an account's labelled by its id; this covers every kind, in every section.
    for (const token of new Set(paragraph.text.match(ANY_TOKEN) ?? [])) if (!sent.has(token)) problems.push(unsentToken(token));
    if (rolesOnly && PERSON_TOKEN.test(paragraph.text)) problems.push("Refer to people by their role, not by a token such as [[user:U0001]].");
    const unnamed = (paragraph.text.match(ACCOUNT_TOKEN) ?? []).filter((token) => pseudonyms.idLabelled(token));
    if (unnamed.length) problems.push(`We have no name for ${unnamed[0]}: write "one account" when the section is about one account, or "account A", "account B" to tell two or more apart, never the account's token or its id.`);
  }
  return { paragraphs: parsed.paragraphs.map((p) => p.text), problems };
}

export async function draftSection(input: { brief: SectionBrief; dataset: FigureSet; client: NarrativeClient; pseudonyms: Pseudonymiser }): Promise<DraftResult> {
  const { brief, dataset, client, pseudonyms } = input;
  const allowed = new Set(brief.sources.map((s) => s.id));
  const sources = guardDeep(brief.sources, pseudonyms);
  // The tokens this section's own prompt holds, before any feedback: the only ones a draft may write.
  const sent = new Set(`${JSON.stringify(sources)}\n${brief.title}\n${brief.purpose}`.match(ANY_TOKEN) ?? []);
  // The segments cut from this prompt, for the rank guard: null, and the guard off, on a section whose metrics went whole (DECISIONS.md 917).
  const segmentsCut = cutSegmentsOf(sources, brief.engineText ?? "", PROMPT_SEGMENTS);
  let feedback: string[] = [];
  let reasons: string[] = [];
  // The last draft whose only fault was its length. If nothing better comes,
  // it's kept: a long draft is better than none (DECISIONS.md 440).
  let long: DraftResult | undefined;

  for (let attempt = 1; attempt <= DRAFT_DEFAULTS.maxAttempts; attempt++) {
    const prompt = buildPrompt({ ...brief, sources, feedback, ...(brief.noCurrencyCode ? { rules: [PLAIN_AMOUNTS, ...(brief.amountsNote ? [keepAmountsNote(brief.amountsNote)] : [])] } : {}) });
    const system = brief.automatic ? AUTOMATIC_SYSTEM_PROMPT : SYSTEM_PROMPT;
    let reply;
    try {
      // sendPrompt guards the whole prompt again and refuses it if a name survives.
      reply = await sendPrompt(client, {
        model: brief.model ?? MODELS.synthesis,
        system,
        prompt,
        schema: DRAFT_SCHEMA,
        effort: DRAFT_DEFAULTS.effort,
        maxTokens: DRAFT_DEFAULTS.maxTokens,
      }, pseudonyms, { chars: PROMPT_MAX_CHARS, reason: PROMPT_TOO_LONG });
    } catch (err) {
      // Too long to send is the section's, not an outage: it keeps the engine's text and later sections still go.
      if (err instanceof PromptRefused) return long ?? { status: "rejected", reasons: err.reasons, attempts: attempt };
      // Nothing is wrong with the section: Claude couldn't be reached.
      return long ?? { status: "rejected", reasons: [`The call to Claude failed: ${err instanceof Error ? err.message : String(err)}`], attempts: attempt, unavailable: true };
    }
    // Neither of these gets better by asking again with the same input.
    if (reply.stopReason === "refusal") return long ?? { status: "rejected", reasons: ["Claude declined to write this section."], attempts: attempt };
    if (reply.stopReason === "max_tokens") return long ?? { status: "rejected", reasons: ["The reply was cut off, so it can't be trusted."], attempts: attempt };

    const reviewed = review(reply.text, dataset, allowed, sent, pseudonyms, brief.rolesOnly);
    const { paragraphs } = reviewed;
    // On an automatic run nobody is there to have reviewed it: a draft that says otherwise goes back, and in the end the engine's own words stand.
    const problems = brief.automatic && paragraphs.some(claimsAPerson) ? [...reviewed.problems, AUTOMATIC_CLAIM] : reviewed.problems;
    if (brief.noCurrencyCode && paragraphs.some((p) => CURRENCY_SIGNS.test(p) || CURRENCY_WORDS.test(p))) problems.push(NO_CURRENCY_CODE);
    if (brief.amountsNote && !paragraphs.some((p) => p.includes(brief.amountsNote!))) problems.push(keepAmountsNote(brief.amountsNote));
    // On every run: a draft that tells the reader to skip part of the report, gives the org a clean bill the engine didn't, or quotes its instructions.
    problems.push(...steeringProblems(paragraphs, brief.engineText ?? "", system));
    // Only where a metric's segments were cut short: a rank against the rest, or an "only", can't be true of what it saw (DECISIONS.md 917).
    problems.push(...segmentRankProblems(paragraphs, segmentsCut));
    if (problems.length === 0) {
      const words = wordCount(paragraphs);
      const accepted: DraftResult = { status: "accepted", body: paragraphs.join("\n\n"), model: reply.model, attempts: attempt, words };
      if (words <= brief.maxWords * LENGTH_TOLERANCE) return accepted;
      // Code never cuts Claude's words: it asks again.
      long = accepted;
      feedback = [`Your draft is ${words} words; the limit is ${brief.maxWords}. Cut it to ${brief.maxWords} words or fewer, keeping every figure as it is.`];
      continue;
    }
    reasons = problems;
    feedback = problems;
  }
  return long ?? { status: "rejected", reasons, attempts: DRAFT_DEFAULTS.maxAttempts };
}
