import { createDecipheriv, hkdfSync } from "node:crypto";
import { z } from "zod";
import { spansFit, spansIfCurrent } from "../engine/org-words.ts";
import { cat, ours, replaceMarked, theirs, unknown, type Marked } from "../fix/marked.ts";
import { sealPages } from "../microsite/seal.ts";
import { namedOf, type BuiltReport } from "../narrative/sections.ts";
import { orgFree } from "../numbercheck/dataset.ts";
import { checkNumbers, type FigureSet } from "../numbercheck/index.ts";
import { isIdLabelled, tokenSource, type CustomerWords, type Pseudonymiser } from "../privacy/pseudonymiser.ts";
import { printableName } from "../render/page-dataset.ts";
import type { RunDigest } from "../schemas/digest.ts";
import { holdsPersonOrSecret, SALESFORCE_ID } from "./build.ts";

// The portal's own named wording (DECISIONS.md 840). The digest names no one,
// and every reader of it (the connector, the chat, Jira, Slack, the alerts)
// keeps it that way. Beside it the worker makes a second wording of each
// finding's title, summary and recommendation as stored, with its people put
// back, and seals it under a subkey of HC_MICROSITE_KEY bound to the run and
// to the digest it was made with. Only the console's four page builders open
// it. A field is kept only where it differs from the digest's, names no one
// 834 wouldn't, holds no email, id shape or token, and every figure in it
// traces; anything else is left out, never masked and never a hold. The
// contract both lanes build against is
// orchestration/health-check/briefs/s2dec-840-portal-named-DESIGN.md.

export const NAMED_WORDING_VERSION = 1;
/** HKDF's info for the subkey: the microsite's master key never seals this text itself. */
export const NAMED_KEY_INFO = "hc-portal-named-wording-v1";
const AAD_PREFIX = "hc-portal-named\u0000";
export const NAMED_TEXT_MAX = 4000;
export const NAMED_FINDINGS_MAX = 5000;
/** The table's own limit on the sealed text, in bytes. */
export const NAMED_SEALED_MAX = 2097152;

const NamedText = z.strictObject({
  text: z.string().min(1).max(NAMED_TEXT_MAX),
  orgWords: z.array(z.strictObject({ start: z.number().int(), end: z.number().int() })).optional(),
});
const NamedFields = z.strictObject({ title: NamedText.optional(), summary: NamedText.optional(), recommendation: NamedText.optional() });
/** The plaintext, exactly as the contract's item 6 has it. */
export const NamedWording = z
  .strictObject({
    version: z.literal(NAMED_WORDING_VERSION),
    runId: z.string().min(1),
    digestMadeAt: z.string().min(1),
    findings: z.record(z.string(), NamedFields),
  })
  .superRefine((w, ctx) => {
    const entries = Object.entries(w.findings);
    if (entries.length > NAMED_FINDINGS_MAX) ctx.addIssue({ code: "custom", message: "too many findings" });
    for (const [id, fields] of entries) {
      const kept = (["title", "summary", "recommendation"] as const).filter((k) => fields[k] !== undefined);
      if (kept.length === 0) ctx.addIssue({ code: "custom", path: ["findings", id], message: "a finding with no field" });
      for (const k of kept) {
        const t = fields[k]!;
        if (t.orgWords && !spansFit(t.text, t.orgWords)) ctx.addIssue({ code: "custom", path: ["findings", id, k], message: "spans that don't fit" });
      }
    }
  });
export type NamedWording = z.infer<typeof NamedWording>;
type NamedField = z.infer<typeof NamedText>;

const FIELDS = ["title", "summary", "recommendation"] as const;
type FieldKey = (typeof FIELDS)[number];

/** Why a field that holds a token was left out. Counts of these reach the log, nothing else. */
export type LeftOutReason = "same" | "restore" | "name" | "figures" | "marks" | "long";

export type NamedOutcome = { wording: NamedWording | null; kept: number; leftOut: Record<LeftOutReason, number> };

const ANY_TOKEN = new RegExp(tokenSource());
const TOKENS = new RegExp(tokenSource(), "g");
const CONTROL = /[\u0000-\u001f\u007f-\u009f]/;
/** What a known token is read as for the name check: a word that is nobody's name and no figure. */
const NEUTRAL = "someone";

export type NamedFor = {
  report: Pick<BuiltReport, "namedFindings" | "teamFindings">;
  digest: RunDigest;
  pseudonyms: Pseudonymiser;
  /** The digest's own set (digestDataset): what its figures trace against. */
  set: FigureSet;
  /** Automatic runs and gated pulses (hard rule 10): a field whose org-word marks are unknown is left out. */
  marksRequired: boolean;
};

/**
 * Each finding's named fields, from the finding as stored (namedOf, which
 * reads by role for a person 834 won't print) restored by customerWords with
 * its marks carried through. Never throws for a field: one that fails a check
 * is left out and counted. Null when no finding has a field left.
 */
export function buildNamedWording({ report, digest, pseudonyms, set, marksRequired }: NamedFor): NamedOutcome {
  const leftOut: Record<LeftOutReason, number> = { same: 0, restore: 0, name: 0, figures: 0, marks: 0, long: 0 };
  const teamById = new Map(report.teamFindings.map((f) => [f.id, f]));
  const named = namedOf(report, pseudonyms);
  const free = orgFree(set);
  const entries = new Map(pseudonyms.entries().map((e) => [e.token, e]));
  const findings: NamedWording["findings"] = {};
  let kept = 0;
  for (const df of digest.findings) {
    if (Object.keys(findings).length >= NAMED_FINDINGS_MAX) break;
    const team = teamById.get(df.id);
    if (!team) continue;
    const stored = named(team);
    const fields: Partial<Record<FieldKey, NamedField>> = {};
    const candidates = FIELDS.filter((key) => {
      const text = stored[key];
      const shown = df[key];
      return typeof text === "string" && typeof shown === "string" && shown !== "" && ANY_TOKEN.test(text);
    });
    // One lettering per finding (842): its accounts are ordered across its fields as a document's are, so an
    // account is the same "account B" in its title and its summary, and another finding's order is its own.
    const words = findingWords(pseudonyms, candidates.map((key) => stored[key] as string));
    for (const key of candidates) {
      const made = namedField(stored[key] as string, df[key] as string, stored.orgWords?.[key], { pseudonyms, entries, set, free, marksRequired, words });
      if ("out" in made) leftOut[made.out]++;
      else {
        fields[key] = made.field;
        kept++;
      }
    }
    if (Object.keys(fields).length > 0) findings[df.id] = fields;
  }
  if (Object.keys(findings).length === 0) return { wording: null, kept: 0, leftOut };
  // Held to the contract before it leaves here: a wording the console couldn't read is no wording.
  const parsed = NamedWording.safeParse({ version: NAMED_WORDING_VERSION, runId: digest.runId, digestMadeAt: digest.madeAt, findings });
  return parsed.success ? { wording: parsed.data, kept, leftOut } : { wording: null, kept: 0, leftOut };
}

type FieldContext = {
  pseudonyms: Pseudonymiser;
  entries: Map<string, ReturnType<Pseudonymiser["entries"]>[number]>;
  set: FigureSet;
  free: FigureSet;
  marksRequired: boolean;
  /** The finding's own ordered customerWords, the same for its three fields. */
  words: CustomerWords;
};

/**
 * A finding's customerWords, ordered as inDocumentOrder (src/render/html.ts)
 * orders a document's: read once in the order title, summary, recommendation
 * to learn which accounts it names first, then made with that order.
 */
export function findingWords(pseudonyms: Pseudonymiser, texts: readonly string[]): CustomerWords {
  const first = pseudonyms.customerWords();
  for (const text of texts) first(text);
  return pseudonyms.customerWords(first.met);
}

function namedField(stored: string, shown: string, marks: Parameters<typeof spansIfCurrent>[1], c: FieldContext): { field: NamedField } | { out: LeftOutReason } {
  // The name check first, on the text as stored: each known token read as a neutral word, so what is left is
  // judged as the digest judges its own text. An unknown token, [[email]] among them, stays and fails it.
  const neutral = stored.replace(TOKENS, (t) => (c.entries.has(t) ? NEUTRAL : t));
  if (holdsPersonOrSecret(neutral, c.pseudonyms)) return { out: "name" };
  for (const m of stored.matchAll(TOKENS)) {
    const entry = c.entries.get(m[0])!;
    if (isIdLabelled(entry)) continue;
    const value = entry.name;
    if (value.includes("@") || SALESFORCE_ID.test(value) || CONTROL.test(value) || !printableName(value)) return { out: "name" };
  }
  const restored = restoreMarked({ text: stored, spans: spansIfCurrent(stored, marks) }, c.pseudonyms, c.words);
  if (restored.text !== c.words(stored)) return { out: "restore" };
  if (restored.text === shown) return { out: "same" };
  if (restored.text.length > NAMED_TEXT_MAX) return { out: "long" };
  if (restored.spans === null && c.marksRequired) return { out: "marks" };
  const figures = restored.spans ? checkNumbers(restored.text, c.free, { orgWords: restored.spans }) : checkNumbers(restored.text, c.set);
  if (figures.unmatched.length > 0) return { out: "figures" };
  return { field: { text: restored.text, ...(restored.spans ? { orgWords: restored.spans.map((s) => ({ start: s.start, end: s.end })) } : {}) } };
}

/**
 * customerWords over marked text, by its own steps: a name put back is the
 * org's words, as is one inside an org value; "one account" and a lettered
 * noun are ours. A token no entry has leaves the text's marks unknown.
 */
export function restoreMarked(m: Marked, pseudonyms: Pseudonymiser, words: CustomerWords = pseudonyms.customerWords()): Marked {
  return words.steps.reduce((out, [pattern, step]) => {
    const by = (match: string, lead: string | undefined, token: string, offset: number, whole: string): Marked => {
      const said = step(match, lead, token, offset, whole);
      if (!said) return unknown(match);
      return said.name ? cat(ours(said.lead), theirs(said.said)) : ours(`${said.lead}${said.said}`);
    };
    return replaceMarked(out, pattern, by as unknown as (match: string, ...groups: string[]) => string, true, true);
  }, m);
}

/** K: HKDF-SHA256 of the microsite's 32-byte key, empty salt, the wording's own info, 32 bytes (contract item 4). */
export function namedKey(master: Buffer): Buffer {
  if (master.length !== 32) throw new Error("The key must be 32 bytes");
  return Buffer.from(hkdfSync("sha256", master, Buffer.alloc(0), Buffer.from(NAMED_KEY_INFO, "utf8"), 32));
}

/** The associated data: the run and the digest's madeAt exactly as the digest's JSON holds it (contract item 5). */
export const namedAad = (runId: string, digestMadeAt: string): string => `${AAD_PREFIX}${runId}\u0000${digestMadeAt}`;

/** Sealed as the microsite's pages are, under the subkey and with its own associated data. `iv` is for the fixed vector only. */
export function sealNamed(wording: NamedWording, master: Buffer, iv?: Buffer): string {
  const key = namedKey(master);
  const aad = namedAad(wording.runId, wording.digestMadeAt);
  return iv ? sealPages(JSON.stringify(wording), aad, key, iv) : sealPages(JSON.stringify(wording), aad, key);
}

/**
 * The opener, for the engine's tests only: the console has its own. Null for
 * anything that doesn't open under this run's and digest's subkey or doesn't
 * hold the contract's shape for them.
 */
export function openNamedForTests(sealed: string, runId: string, digestMadeAt: string, master: Buffer): NamedWording | null {
  try {
    const [version, iv, tag, body, ...rest] = sealed.split(".");
    if (version !== "v1" || rest.length || !iv || !tag || body === undefined) return null;
    const decipher = createDecipheriv("aes-256-gcm", namedKey(master), Buffer.from(iv, "base64url"));
    decipher.setAAD(Buffer.from(namedAad(runId, digestMadeAt), "utf8"));
    decipher.setAuthTag(Buffer.from(tag, "base64url"));
    const plain = Buffer.concat([decipher.update(Buffer.from(body, "base64url")), decipher.final()]).toString("utf8");
    const parsed = NamedWording.safeParse(JSON.parse(plain));
    return parsed.success && parsed.data.runId === runId && parsed.data.digestMadeAt === digestMadeAt ? parsed.data : null;
  } catch {
    return null;
  }
}
