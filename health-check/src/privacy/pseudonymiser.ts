// Rule 7. Findings and metrics only ever hold tokens such as [[user:U0003]]. The
// map from token to name stays in the worker's run folder and is used in one
// place: when a report is rendered.
//
// scrub() is a backstop over everything the engine writes. It only knows whole
// names, so free text on its way to Claude (consultant chat in Milestone 5
// included) goes through guardPrompt() and sendPrompt() in src/narrative/guard.ts,
// which also mask first names, surnames and other parts (src/privacy/names.ts).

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
export type CustomerWords = ((text: string) => string) & { readonly met: readonly string[] };

const kindOf = (token: string): string => token.slice(2, token.indexOf(":"));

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
const EMAIL = /[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+/g;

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

export class Pseudonymiser {
  #byId = new Map<string, PseudonymEntry>();
  #counters = new Map<string, number>();
  #matcher: RegExp | null = null;
  /** Each alias, lower-cased, to its token. Built with the matcher, and dropped with it when a name is added. */
  #lookup: Map<string, string> | null = null;
  /** scrub()'s steps, built with the lookup and dropped with it. */
  #steps: ReadonlyArray<readonly [RegExp, (match: string) => string]> | null = null;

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
    this.#byId.set(id, { token, id, name, aliases: [name, id, ...aliases].filter(Boolean) });
    this.#matcher = null;
    this.#lookup = null;
    this.#steps = null;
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

  /** Replaces every known name, username, email and id in free text, and any other email. */
  scrub(text: string): string {
    return this.scrubSteps().reduce((out, [pattern, by]) => out.replace(pattern, by), text);
  }

  /**
   * scrub()'s replacements, in order, each a global pattern and what a match
   * becomes: scrub() is exactly these, so a caller can carry a sentence's
   * org-word marks through the same replacements (DECISIONS.md 822).
   */
  scrubSteps(): ReadonlyArray<readonly [RegExp, (match: string) => string]> {
    if (this.#steps) return this.#steps;
    // Built once, not on every call: a big org scrubs hundreds of thousands of action list lines.
    if (!this.#lookup) {
      this.#lookup = new Map();
      for (const entry of this.#byId.values()) for (const alias of entry.aliases) this.#lookup.set(alias.toLowerCase(), entry.token);
    }
    const lookup = this.#lookup;
    const matcher = this.#compile();
    this.#steps = [...(matcher ? [[matcher, (m: string) => lookup.get(m.toLowerCase()) ?? m] as const] : []), [EMAIL, () => "[[email]]"] as const];
    return this.#steps;
  }

  /** scrub() over every string in a JSON-shaped value. Keys are left alone. */
  scrubDeep<T>(value: T): T {
    if (typeof value === "string") return this.scrub(value) as T;
    if (Array.isArray(value)) return value.map((v) => this.scrubDeep(v)) as T;
    if (value && typeof value === "object") {
      return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, this.scrubDeep(v)])) as T;
    }
    return value;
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
    const words = (text: string): string => {
      const byToken = new Map([...this.#byId.values()].map((e) => [e.token, e]));
      return text.replace(UNNAMED, (match: string, lead: string | undefined, token: string, offset: number, whole: string) => {
        const entry = byToken.get(token);
        if (!entry) return match;
        if (!isIdLabelled(entry)) return `${lead ?? ""}${entry.name}`;
        if (!met.includes(token)) met.push(token);
        const kind = kindOf(token);
        const n = placeOf(token);
        const noun = UNNAMED_NOUNS[kind] ?? kind;
        // Without an order, or for one it didn't hold, a second account is lettered from where it falls, so it never reads as the first.
        const said = lettered.has(kind) || n > 0 ? `${noun} ${letters(n)}` : `one ${noun}`;
        // "account" before a token of another kind is the writer's own word, kept: the plain words follow it mid-sentence.
        if (lead && kind !== "account") return `${lead}${said}`;
        return startsSentence(whole.slice(0, offset)) ? `${said.charAt(0).toUpperCase()}${said.slice(1)}` : said;
      });
    };
    return Object.assign(words, { met });
  }

  entries(): PseudonymEntry[] {
    return [...this.#byId.values()];
  }
}
