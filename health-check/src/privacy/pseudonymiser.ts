// Rule 7. Findings and metrics only ever hold tokens such as [[user:U0003]]. The
// map from token to name stays in the worker's run folder and is used in one
// place: when a report is rendered.
//
// scrub() is a backstop over everything the engine writes. It only knows whole
// names, so free text on its way to Claude (consultant chat in Milestone 5
// included) goes through guardPrompt() and sendPrompt() in src/narrative/guard.ts,
// which also mask first names, surnames and other parts (src/privacy/names.ts).

import { ScrubEmailPattern } from "./email.ts";

export type PseudonymEntry ={ token: string; id: string; name: string; aliases: string[] };

// A token's number is padded to four digits with no ceiling, so the 10,000th of a
// kind is [[user:U10000]]. Every pattern that finds a token is built from these
// two, so none stops at four digits (decision 464). A test holds that no other
// source file spells a token's digits itself.

/** A token's code as a regex source: its kind's letter (or `letter`, itself a source), then four digits or more. */
export const tokenCode = (letter = "[A-Z]"): string => String.raw`${letter}\d{4,}`;
/** A whole token as a regex source. `kinds` is an alternation such as "user" or "user|person|contact". */
export const tokenSource = (kinds = "[a-z]+", letter?: string): string => String.raw`\[\[(?:${kinds}):${tokenCode(letter)}\]\]`;

/**
 * The name the engine labels a user id with when it has none. It's a word for
 * "no name", not a name, so it isn't printed as one where a sentence says we
 * couldn't look them up (decision 474). Pseudonym maps already saved hold it,
 * so it never changes.
 */
export const UNKNOWN_USER = "Unknown user";

const TOKEN = new RegExp(tokenSource(), "g");

/**
 * A record the run labels by its own id, because the engine doesn't read its
 * name: today only an account (the concentration rule's top account, and the
 * deep dive's top ten). A user with no name is labelled UNKNOWN_USER, and a
 * customer by its reference, so neither is (DECISIONS.md 684).
 */
export const isIdLabelled = (entry: PseudonymEntry): boolean => entry.name === entry.id;

/** What a customer reads in place of an unnamed record's token, and the tokens it has met, in order (DECISIONS.md 684). */
export type CustomerWords = ((text: string) => string) & { readonly met: readonly string[]; readonly steps: ReadonlyArray<CustomerWordsStep> };

/**
 * One of customerWords' replacements, as scrubSteps' are (DECISIONS.md 840): a
 * global pattern and, for each match as String.replace gives it, what it
 * becomes as two parts, `lead` (the writer's own words kept before it) and
 * `said`, with `name` true when `said` is a record's own name put back (the
 * org's words) and false when it is our noun ("one account"). The function is
 * exactly these, so a caller can carry a sentence's org-word marks through.
 */
export type CustomerWordsStep = readonly [RegExp, (match: string, lead: string | undefined, token: string, offset: number, whole: string) => { lead: string; said: string; name: boolean } | null];

const kindOf = (token: string): string => token.slice(2, token.indexOf(":"));

/** Kinds whose entries are people. Contacts and leads aren't labelled by any run yet, but would be people. */
export const PERSON_KINDS: ReadonlySet<string> = new Set(["user", "contact", "lead"]);

/** A person's names that give the joined step forms (DECISIONS.md 824), each as its words: lower-cased, one space apart. */
const joinedNamesOf = (entry: PseudonymEntry): string[] =>
  PERSON_KINDS.has(kindOf(entry.token)) ? entry.aliases.filter((a) => isScrubbable(a) && !a.includes("@") && /\S\s+\S/.test(a.trim())).map((a) => a.trim().toLowerCase().split(/\s+/).join(" ")) : [];

/** A letter for each place, from 0: A to Z, then AA, AB and on. */
export function letters(n: number): string {
  let out = "";
  for (let i = n + 1; i > 0; i = Math.floor((i - 1) / 26)) out = String.fromCharCode(65 + ((i - 1) % 26)) + out;
  return out;
}

/** The noun a customer reads for a record of each kind labelled by its id. A kind not listed is its own noun. */
const UNNAMED_NOUNS: Readonly<Record<string, string>> = { account: "account", user: "person", customer: "customer" };

// A token, with the noun a writer may have put before it ("the account [[account:A0001]]"),
// which the plain words make redundant: they say "account" themselves.
const UNNAMED = new RegExp(String.raw`(\b(?:(?:[Tt]he|[Tt]his|[Tt]hat|[Aa]n?|[Yy]our)\s+)?\b[Aa]ccounts?\s+)?(${tokenSource()})`, "g");

/**
 * Whether words after `text` start a sentence: the text's start, a
 * line's, after a full stop, question or exclamation mark, a bullet or a
 * heading's marks, or a line's own label and its colon ("Risk: One account...").
 */
function startsSentence(text: string): boolean {
  // An opening quote or bracket is part of the sentence it opens: "([[account:A0001]]) leads." starts one.
  const before = text.replace(/["'\u2018\u201c(\[]+$/, "");
  if (/\b(?:e\.g|i\.e|etc|vs)\.\s*$/i.test(before)) return false;
  return /(?:^|\n)\s*$/.test(before) || /[.!?]["'’”)\]]*\s+$/.test(before) || /(?:^|\n)\s*(?:[-*•]|\d+[.)]|#{1,6})\s+$/.test(before) || /(?:^|\n)[^\n.!?:]{1,60}:\s+$/.test(before);
}
// The address step, scanned in linear time (DECISIONS.md 850), in any letters (854):
// a union of three scans, 850's among them, so it hides everything 850 hid. Its
// source is the widest scan's pattern, which alone under-describes it: see ./email.ts.
const EMAIL: RegExp = new ScrubEmailPattern();

function escapeRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

// The names Salesforce gives its own users. They're ordinary phrases ("give each
// integration user its own licence"), and nobody's name.
const SALESFORCE_USERS: ReadonlySet<string> = new Set(["integration user", "platform integration user", "automated process", "security user", "chatter expert", "insights integration"]);
export const isSalesforceUserName = (name: string): boolean => SALESFORCE_USERS.has(name.trim().toLowerCase().replace(/\s+/g, " "));

// A one-word name such as "Sales" can't be scrubbed from free text without
// mangling ordinary words ("Sales Cloud"), and nor can Salesforce's own users'
// names. Both are still tokenised wherever the engine labels a user directly.
// Other shared names, such as "Shared Sales Desk", are still scrubbed.
function isScrubbable(alias: string): boolean {
  if (isSalesforceUserName(alias)) return false;
  return alias.includes("@") || /\S\s+\S/.test(alias.trim()) || /^[A-Za-z0-9]{15,18}$/.test(alias);
}

// A name of two or more words joined in an API name, a path or a URL
// (DECISIONS.md 824): Jane_Doe, Jane-Doe, Jane.Doe, Jane+Doe, Jane%20Doe,
// "Doe, Jane" or JaneDoe. In the name's own order a space joins too
// (DECISIONS.md 825): "Jane Doe_Report", which the whole-name step leaves
// because an underscore follows. Never the other way round with a space, which
// would read a user called "Will Field" in "the field will".
//
// Where the case turns from lower to upper, so xJaneDoe and JaneDoeSync, but
// never Jane_Doering or Janet_Doe. Never inside a token, so a user whose joined
// name spells a token's kind or code can't break it.
const CAMEL = String.raw`(?<=(?-i:\p{Ll}))(?=(?-i:\p{Lu}))`;
// Words run together, and "Doe, Jane", only where the text's own capitals say
// so (DECISIONS.md 826): in any case they read a user "Ma Ke" in "make sure" and
// a user "Will Field" in "the field, will be". The other joins hold in any case.
const COMMA = String.raw`(?<=(?<!\p{L})(?-i:\p{Lu})\p{L}*), (?=(?-i:\p{Lu}))`;
// The joins as the tree writes them at every one: the same as COMMA and CAMEL
// beside the other separators, but with one case switch and one look ahead
// between them, since a big org's tree has thousands of joins and their length
// was most of the pattern's (no join can stand where another does: each needs
// its own next character, so their order changes nothing).
const JOIN = String.raw`(?-i:[_\-.+]|%20|(?:(?<=(?<!\p{L})\p{Lu}\p{L}*), |(?<=\p{Ll}))(?=\p{Lu}))`;
const JOIN_IN_ORDER = String.raw`(?-i:[_\-.+]|%20|\s+|(?:(?<=(?<!\p{L})\p{Lu}\p{L}*), |(?<=\p{Ll}))(?=\p{Lu}))`;
const JOINED_START = String.raw`(?<!\[\[(?:[a-z]+:)?)(?:(?<!\p{L})|${CAMEL})`;
const JOINED_END = String.raw`(?:(?!\p{L})|${CAMEL})`;

/** A multi-word name's joined forms, lower-cased: its words in order, and a two-word name's the other way round too. */
function joinedForms(alias: string): Array<{ words: string[]; inOrder: boolean }> {
  const words = alias.trim().toLowerCase().split(/\s+/);
  if (words.length < 2) return [];
  return [{ words, inOrder: true }, ...(words.length === 2 ? [{ words: [words[1]!, words[0]!], inOrder: false }] : [])];
}

/** Each name's forms as a tree of characters, a join between words, and where a name ends (its token). */
type Trie = { next: Map<string, Trie>; inOrder?: Trie; joined?: Trie; ends?: string };

/**
 * The tree as a regex source. One tree, not a list of names: a list of
 * thousands made the scrub of a big org's action lists hundreds of times
 * slower, since every name was tried at every place. A longer name is tried
 * before one it starts with ("Alex Morgan-Smith" before "Alex Morgan").
 */
function trieSource(node: Trie): string {
  const ways = [...node.next].map(([ch, child]) => escapeRegex(ch) + trieSource(child));
  if (node.inOrder) ways.push(JOIN_IN_ORDER + trieSource(node.inOrder));
  if (node.joined) ways.push(JOIN + trieSource(node.joined));
  if (node.ends !== undefined) ways.push("");
  return ways.length === 1 ? ways[0]! : `(?:${ways.join("|")})`;
}

// The joins as the pattern has them, each tried where it stands in the match, so
// the path followed back is one the pattern could take (DECISIONS.md 826).
const SEPARATORS = ["%20", String.raw`[_\-.+]`, COMMA, CAMEL].map((source) => new RegExp(source, "uy"));
const IN_ORDER_SEPARATORS = [/\s+/uy, ...SEPARATORS];

/** The token at the end of the path a match took through the tree: its characters, in any case, and its joins. */
function tokenOf(node: Trie, text: string, at: number): string | undefined {
  if (at === text.length && node.ends !== undefined) return node.ends;
  const ch = String.fromCodePoint(text.codePointAt(at) ?? 0);
  for (const key of new Set([ch.toLowerCase(), ch.toUpperCase().toLowerCase()])) {
    const child = at < text.length ? node.next.get(key) : undefined;
    const found = child && tokenOf(child, text, at + ch.length);
    if (found) return found;
  }
  for (const [edge, seps] of [[node.inOrder, IN_ORDER_SEPARATORS], [node.joined, SEPARATORS]] as const) {
    if (!edge) continue;
    for (const sep of seps) {
      sep.lastIndex = at;
      const m = sep.exec(text);
      if (!m) continue;
      const found = tokenOf(edge, text, at + m[0].length);
      if (found) return found;
    }
  }
  return undefined;
}

/**
 * Where a key a JSON value is scrubbed under holds an identifier of ours, such as
 * a rule id: scrubbed as before, by the whole-name step, never by the joined one,
 * which would read a user called "Lead Source" in a rule id's "lead-source"
 * (DECISIONS.md 824). `path` is the key's place, "[]" for each item of a list, as
 * src/render/repair.ts names fields; `parent` is the object holding it.
 */
export type OursAt = (path: string, parent: Readonly<Record<string, unknown>>) => boolean;

const evidenceIds = (at: string): string[] => ["kind", "api", "manualStepId", "status", "capturedAt", "dateRange.from", "dateRange.to"].map((k) => `${at}.${k}`);

/**
 * A finding's identifiers of ours (DECISIONS.md 824): its own and its rule's id,
 * the enums, the guards' ids and the evidence's kind, ids and dates, and an
 * engine evidence's path, which is the rule's id. Everything else a finding holds
 * can carry the org's words and is scrubbed in full: evidence paths and queries,
 * who answered a manual step, the subjects' types and labels.
 */
export const FINDING_IDENTIFIERS: ReadonlySet<string> = new Set([
  "id", "ruleId", "domain", "status", "recommendationType", "severity", "confidence", "notMeasurableKind", "manualStepIds[]",
  "timeBand", "fixComplexity", "difficulty", "effort.size", "value.kind", "value.unit", "guards[].guardId", "guards[].status",
  ...evidenceIds("evidence[]"), ...evidenceIds("guards[].evidence[]"),
]);
/** A metric's identifiers of ours: its id, enums, and its evidence's and series' ids and dates. */
export const METRIC_IDENTIFIERS: ReadonlySet<string> = new Set(["id", "domain", "status", "unit", "notMeasurableKind", "dateRange.from", "dateRange.to", "series[].date", ...evidenceIds("evidence[]")]);

/** Whether a path is one of `ids`, or an engine evidence's path, which holds a rule's id (engineEvidence in src/engine/evaluate.ts). */
export const oursIn =
  (ids: ReadonlySet<string>): OursAt =>
  (path, parent) =>
    ids.has(path) || (path.endsWith("evidence[].path") && parent.kind === "engine");

export class Pseudonymiser {
  #byId = new Map<string, PseudonymEntry>();
  #counters = new Map<string, number>();
  #matcher: RegExp | null = null;
  /** Each alias, lower-cased, to its token. Built with the matcher, and dropped with it when a name is added. */
  #lookup: Map<string, string> | null = null;
  /** scrub()'s steps, built with the lookup and dropped with it: all of them, and those without the joined names. */
  #steps: ReadonlyArray<readonly [RegExp, (match: string) => string]> | null = null;
  #wholeSteps: ReadonlyArray<readonly [RegExp, (match: string) => string]> | null = null;
  /**
   * The joined step, built only when a person with a name of two words or more
   * has been added since: an account, a customer or a one-word name labelled
   * mid-analysis changes nothing it matches, and the step is the costly one.
   */
  #joinedStep: readonly [RegExp, (match: string) => string] | null | undefined = undefined;
  /** The names the joined step was built from: a person labelled later under one of them (a second UNKNOWN_USER) adds nothing to it. */
  #joinedNames = new Set<string>();

  constructor(entries: PseudonymEntry[] = []) {
    for (const entry of entries) {
      this.#byId.set(entry.id, entry);
      const [kind, code] = entry.token.slice(2, -2).split(":");
      this.#counters.set(kind!, Math.max(this.#counters.get(kind!) ?? 0, Number(code!.slice(1))));
    }
  }

  /** The token for a record, created on first sight. `aliases` are other forms of the name, such as a username. */
  label(kind: string, id: string, name: string, aliases: string[] = []): string {
    const existing = this.#byId.get(id);
    if (existing) return existing.token;
    const n = (this.#counters.get(kind) ?? 0) + 1;
    this.#counters.set(kind, n);
    const token = `[[${kind}:${kind[0]!.toUpperCase()}${String(n).padStart(4, "0")}]]`;
    const entry = { token, id, name, aliases: [name, id, ...aliases].filter(Boolean) };
    this.#byId.set(id, entry);
    if (joinedNamesOf(entry).some((n) => !this.#joinedNames.has(n))) this.#joinedStep = undefined;
    this.#matcher = null;
    this.#lookup = null;
    this.#steps = null;
    this.#wholeSteps = null;
    return token;
  }

  has(id: string): boolean {
    return this.#byId.has(id);
  }

  #compile(): RegExp | null {
    if (this.#matcher) return this.#matcher;
    const aliases = [...this.#byId.values()].flatMap((e) => e.aliases).filter(isScrubbable);
    if (aliases.length === 0) return null;
    aliases.sort((a, b) => b.length - a.length);
    this.#matcher = new RegExp(`(?<![\\w@.])(?:${aliases.map(escapeRegex).join("|")})(?![\\w@])`, "gi");
    return this.#matcher;
  }

  /**
   * The joined forms of every multi-word name the whole-name step scrubs
   * (DECISIONS.md 824), and the token for a match, found by following it back
   * through the same tree. A match the tree can't follow (a letter whose case
   * folds unusually) is tried against each name's own pattern, so it is never
   * left as it was.
   */
  #compileJoined(): readonly [RegExp, (match: string) => string] | null {
    const root: Trie = { next: new Map() };
    const forms: Array<{ words: string[]; inOrder: boolean; token: string }> = [];
    for (const entry of this.#byId.values()) {
      // People only: an account or a customer keeps the whole-name step alone.
      if (!PERSON_KINDS.has(kindOf(entry.token))) continue;
      for (const name of joinedNamesOf(entry)) this.#joinedNames.add(name);
      for (const alias of entry.aliases) {
        if (!isScrubbable(alias) || alias.includes("@")) continue;
        for (const { words, inOrder } of joinedForms(alias)) {
          let node = root;
          words.forEach((word, i) => {
            if (i > 0) node = inOrder ? (node.inOrder ??= { next: new Map() }) : (node.joined ??= { next: new Map() });
            for (const ch of word) {
              let child = node.next.get(ch);
              if (!child) node.next.set(ch, (child = { next: new Map() }));
              node = child;
            }
          });
          // The same words for two people: the first labelled keeps them.
          node.ends ??= entry.token;
          forms.push({ words, inOrder, token: entry.token });
        }
      }
    }
    if (forms.length === 0) return null;
    const pattern = new RegExp(`${JOINED_START}${trieSource(root)}${JOINED_END}`, "giu");
    const slow = (match: string): string | undefined => forms.find((f) => new RegExp(`^${f.words.map(escapeRegex).join(f.inOrder ? JOIN_IN_ORDER : JOIN)}$`, "iu").test(match))?.token;
    // Neither can fail on a match the pattern made; the last resort is a token too, never the name.
    return [pattern, (match) => tokenOf(root, match, 0) ?? slow(match) ?? forms[0]!.token] as const;
  }

  /** Replaces every known name, username, email and id in free text, and any other email. */
  scrub(text: string): string {
    return this.scrubSteps().reduce((out, [pattern, by]) => out.replace(pattern, by), text);
  }

  /**
   * scrub()'s replacements, in order, each a global pattern and what a match
   * becomes: scrub() is exactly these, so a caller can carry a sentence's
   * org-word marks through the same replacements (DECISIONS.md 822). With
   * `joined` false, the steps an identifier of ours is scrubbed by: all but the
   * joined names (DECISIONS.md 824).
   */
  scrubSteps(joined = true): ReadonlyArray<readonly [RegExp, (match: string) => string]> {
    if (this.#steps && this.#wholeSteps) return joined ? this.#steps : this.#wholeSteps;
    // Built once, not on every call: a big org scrubs hundreds of thousands of action list lines.
    if (!this.#lookup) {
      this.#lookup = new Map();
      for (const entry of this.#byId.values()) for (const alias of entry.aliases) this.#lookup.set(alias.toLowerCase(), entry.token);
    }
    const lookup = this.#lookup;
    const matcher = this.#compile();
    this.#wholeSteps = [...(matcher ? [[matcher, (m: string) => lookup.get(m.toLowerCase()) ?? m] as const] : []), [EMAIL, () => "[[email]]"] as const];
    // Last, so an email is already gone and a joined name is never read inside one.
    if (this.#joinedStep === undefined) this.#joinedStep = this.#compileJoined();
    const joinedStep = this.#joinedStep;
    this.#steps = [...this.#wholeSteps, ...(joinedStep ? [joinedStep] : [])];
    return joined ? this.#steps : this.#wholeSteps;
  }

  /**
   * scrub() over every string in a JSON-shaped value. Keys are left alone. A
   * string where `ours` says an identifier of ours sits is scrubbed without the
   * joined names (DECISIONS.md 824).
   */
  scrubDeep<T>(value: T, ours: OursAt = () => false): T {
    const walk = (v: unknown, path: string, parent: Readonly<Record<string, unknown>>): unknown => {
      if (typeof v === "string") return ours(path, parent) ? this.scrubSteps(false).reduce((out, [pattern, by]) => out.replace(pattern, by), v) : this.scrub(v);
      if (Array.isArray(v)) return v.map((item) => walk(item, `${path}[]`, parent));
      if (v && typeof v === "object") {
        const object = v as Record<string, unknown>;
        return Object.fromEntries(Object.entries(object).map(([k, x]) => [k, walk(x, path ? `${path}.${k}` : k, object)]));
      }
      return v;
    };
    return walk(value, "", {}) as T;
  }

  /** Report rendering only. An unknown token stays visible rather than vanishing. */
  restore(text: string): string {
    const names = new Map([...this.#byId.values()].map((e) => [e.token, e.name]));
    return text.replace(TOKEN, (token) => names.get(token) ?? token);
  }

  /** The entry a token stands for when the run labels that record by its own id: an account, whose name isn't read. */
  idLabelled(token: string): PseudonymEntry | undefined {
    const entry = [...this.#byId.values()].find((e) => e.token === token);
    return entry && isIdLabelled(entry) ? entry : undefined;
  }

  /**
   * Report rendering for what a customer reads (DECISIONS.md 684): restore()
   * except that a record labelled by its own id is plain words, never the id.
   * A document naming one such account says "one account"; a document naming
   * two or more says "account A", "account B" and on, by first appearance, so
   * two accounts never read as one. Never an ordinal or a number word: the
   * number check would read it as a figure. Which a document needs is known
   * only once all of it is read, so a document is made twice: once with no
   * `order`, to learn from `met` which accounts it names and in what order,
   * then with that order (inDocumentOrder in src/render/html.ts). "the account
   * [[account:A0001]]" loses its own "the account", and the words take a
   * capital where a sentence, line, bullet, heading or a line's label starts.
   */
  customerWords(order: readonly string[] = []): CustomerWords {
    const place = new Map<string, number>();
    const counted = new Map<string, number>();
    const placeOf = (token: string): number => {
      let n = place.get(token);
      if (n === undefined) {
        const kind = kindOf(token);
        n = counted.get(kind) ?? 0;
        counted.set(kind, n + 1);
        place.set(token, n);
      }
      return n;
    };
    for (const token of order) placeOf(token);
    // Fixed by the order: a kind with two or more in it is lettered throughout.
    const lettered = new Set([...counted].filter(([, n]) => n >= 2).map(([kind]) => kind));
    const met: string[] = [];
    // The entries as they stand when the words are said, as before the steps were apart: once a text, or once a match when a caller runs the steps.
    const entriesNow = () => new Map([...this.#byId.values()].map((e) => [e.token, e]));
    let byToken: Map<string, PseudonymEntry> | null = null;
    // Null leaves the match as it stands: a token no entry has.
    const step = (_match: string, lead: string | undefined, token: string, offset: number, whole: string): { lead: string; said: string; name: boolean } | null => {
      const entry = (byToken ?? entriesNow()).get(token);
      if (!entry) return null;
      if (!isIdLabelled(entry)) return { lead: lead ?? "", said: entry.name, name: true };
      if (!met.includes(token)) met.push(token);
      const kind = kindOf(token);
      const n = placeOf(token);
      const noun = UNNAMED_NOUNS[kind] ?? kind;
      // Without an order, or for one it didn't hold, a second account is lettered from where it falls, so it never reads as the first.
      const said = lettered.has(kind) || n > 0 ? `${noun} ${letters(n)}` : `one ${noun}`;
      // "account" before a token of another kind is the writer's own word, kept: the plain words follow it mid-sentence.
      if (lead && kind !== "account") return { lead, said, name: false };
      return { lead: "", said: startsSentence(whole.slice(0, offset)) ? `${said.charAt(0).toUpperCase()}${said.slice(1)}` : said, name: false };
    };
    const words = (text: string): string => {
      byToken = entriesNow();
      try {
        return text.replace(UNNAMED, (match: string, lead: string | undefined, token: string, offset: number, whole: string) => {
          const out = step(match, lead, token, offset, whole);
          return out ? `${out.lead}${out.said}` : match;
        });
      } finally {
        byToken = null;
      }
    };
    return Object.assign(words, { met, steps: [[UNNAMED, step]] as const });
  }

  entries(): PseudonymEntry[] {
    return [...this.#byId.values()];
  }
}
