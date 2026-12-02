// The scrub's email step, in time that grows only with the text (DECISIONS.md 850).
//
// The pattern below was the step itself. A backtracking engine tries it from
// every place in a run of the characters before an "@", reading to the run's end
// each time, so 50,000 underscores took a second and 200,000 took twenty: org
// text can hold runs like that, and a scrub that slow can stall a run from
// inside the org's own data.
//
// It matches exactly what the pattern matches, with the same offsets. The local
// part's characters can't include "@", so from any place in a run the only "@"
// it can reach is the one just past the run's end, and the domain after it is
// the same: if the run's first place gives no match, no place in the run does,
// and the scan moves on to the run's end. The domain is read greedily, label by
// label, as the pattern's greedy quantifiers read it, nothing after it able to
// make them give a character back.
//
// It is a RegExp, with the pattern as its source, so scrubSteps' callers
// (String.replace, matchAll in replaceMarked) use it unchanged: they reach it
// through exec, which is all this class changes.

/** The pattern the step matches as, by which the scanner is tested. */
export const EMAIL_SOURCE = String.raw`[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+`;

const AT = 0x40;
const DOT = 0x2e;
/** A domain label's characters: [A-Za-z0-9-]. */
const isLabel = (c: number): boolean => (c >= 0x61 && c <= 0x7a) || (c >= 0x41 && c <= 0x5a) || (c >= 0x30 && c <= 0x39) || c === 0x2d;
/** The local part's characters: [A-Za-z0-9._%+-]. */
const isLocal = (c: number): boolean => isLabel(c) || c === DOT || c === 0x5f || c === 0x25 || c === 0x2b;

/** Where the domain from `at` ends: one label, then one or more of a dot and a label. -1 when there isn't one. */
function domainEnd(text: string, at: number): number {
  let i = at;
  while (i < text.length && isLabel(text.charCodeAt(i))) i++;
  if (i === at) return -1;
  let end = -1;
  while (i + 1 < text.length && text.charCodeAt(i) === DOT && isLabel(text.charCodeAt(i + 1))) {
    i += 2;
    while (i < text.length && isLabel(text.charCodeAt(i))) i++;
    end = i;
  }
  return end;
}

/** The first match at or after `from` (only at `from` when sticky), as [start, end), or null. */
export function findEmail(text: string, from: number, sticky = false): readonly [number, number] | null {
  let i = from;
  while (i < text.length) {
    if (!isLocal(text.charCodeAt(i))) {
      if (sticky) return null;
      i++;
      continue;
    }
    let runEnd = i + 1;
    while (runEnd < text.length && isLocal(text.charCodeAt(runEnd))) runEnd++;
    if (runEnd < text.length && text.charCodeAt(runEnd) === AT) {
      const end = domainEnd(text, runEnd + 1);
      if (end !== -1) return [i, end];
    }
    if (sticky) return null;
    // No place in the run can match: each would need the same "@" and domain.
    i = runEnd;
  }
  return null;
}

/** The email pattern, as a RegExp whose exec scans in linear time. */
export class EmailPattern extends RegExp {
  constructor(source: string | RegExp = EMAIL_SOURCE, flags = "g") {
    super(source, flags);
    // Only the pattern this scanner was proved against: a clone (matchAll makes one) keeps it.
    if (this.source !== EMAIL_SOURCE || !/^g?y?$/.test(this.flags)) throw new Error(`EmailPattern scans only /${EMAIL_SOURCE}/ with g or y`);
  }

  exec(input: string): RegExpExecArray | null {
    const text = String(input);
    const stateful = this.global || this.sticky;
    const from = stateful ? Math.max(0, Math.min(Math.trunc(Number(this.lastIndex)) || 0, Number.MAX_SAFE_INTEGER)) : 0;
    const hit = from > text.length ? null : findEmail(text, from, this.sticky);
    if (!hit) {
      if (stateful) this.lastIndex = 0;
      return null;
    }
    if (stateful) this.lastIndex = hit[1];
    const out = [text.slice(hit[0], hit[1])] as unknown as RegExpExecArray;
    out.index = hit[0];
    out.input = text;
    out.groups = undefined;
    return out;
  }
}

// ---------------------------------------------------------------------------
// The same shape in any letters, as the names guard and a document's repair read
// it (DECISIONS.md 852): /[\p{L}\p{N}._%+-]+@[\p{L}\p{N}-]+(?:\.[\p{L}\p{N}-]+)+/u.
// That pattern backtracks as the one above did. The scan below matches exactly
// what it matches, for the same reason, reading code points as its u flag does.

/** The pattern the Unicode scan matches as, by which it is tested. */
export const UNICODE_EMAIL_SOURCE = String.raw`[\p{L}\p{N}._%+-]+@[\p{L}\p{N}-]+(?:\.[\p{L}\p{N}-]+)+`;

const LETTER_OR_DIGIT = /^[\p{L}\p{N}]$/u;
/** The scrub's wider letters (DECISIONS.md 854): a combining mark as well, so "e" and an accent is read whole. */
const LETTER_DIGIT_OR_MARK = /^[\p{L}\p{N}\p{M}]$/u;
/** How many code units the code point at `i` takes: 2 for a whole surrogate pair, else 1. */
export function cpWidth(text: string, i: number): number {
  const c = text.charCodeAt(i);
  if (c >= 0xd800 && c <= 0xdbff && i + 1 < text.length) {
    const d = text.charCodeAt(i + 1);
    if (d >= 0xdc00 && d <= 0xdfff) return 2;
  }
  return 1;
}
/** Each BMP code unit's two answers below, worked out the first time asked: 0 until then, else 1, +2 a letter or digit, +4 a letter, digit or mark. */
const BMP_LABEL = new Uint8Array(0x10000);
/** [\p{L}\p{N}-] at `i`, `w` units wide; with `marks`, [\p{L}\p{N}\p{M}-]. */
const isULabel = (text: string, i: number, w: number, marks = false): boolean => {
  const c = text.charCodeAt(i);
  if (c < 0x80) return isLabel(c);
  if (w === 2) return (marks ? LETTER_DIGIT_OR_MARK : LETTER_OR_DIGIT).test(text.slice(i, i + 2));
  // One unit: the answer is the unit's own (a lone half of a pair is neither), so it is kept, a regex test being
  // most of a long scan's time.
  let k = BMP_LABEL[c]!;
  if (!k) {
    const s = text[i]!;
    k = BMP_LABEL[c] = 1 | (LETTER_OR_DIGIT.test(s) ? 2 : 0) | (LETTER_DIGIT_OR_MARK.test(s) ? 4 : 0);
  }
  return (k & (marks ? 4 : 2)) !== 0;
};
/** [\p{L}\p{N}._%+-] at `i`, `w` units wide; with `marks`, \p{M} as well. */
const isULocal = (text: string, i: number, w: number, marks = false): boolean => {
  const c = text.charCodeAt(i);
  return c === DOT || c === 0x5f || c === 0x25 || c === 0x2b || isULabel(text, i, w, marks);
};

/** isULocal at `i`, with the code point's width; 0 when it isn't one. */
export function uLocalWidth(text: string, i: number, marks = false): number {
  const w = cpWidth(text, i);
  return isULocal(text, i, w, marks) ? w : 0;
}

/** Where the Unicode domain from `at` ends, as domainEnd above. */
function uDomainEnd(text: string, at: number, marks: boolean): number {
  const label = (from: number): number => {
    let i = from;
    while (i < text.length) {
      const w = cpWidth(text, i);
      if (!isULabel(text, i, w, marks)) break;
      i += w;
    }
    return i;
  };
  let i = label(at);
  if (i === at) return -1;
  let end = -1;
  while (i + 1 < text.length && text.charCodeAt(i) === DOT && isULabel(text, i + 1, cpWidth(text, i + 1), marks)) {
    i = label(i + 1);
    end = i;
  }
  return end;
}

/** The run of local characters from `i` (which must be one), and where an address read from any place in it would end, or -1. */
export function uRun(text: string, i: number, marks = false): { runEnd: number; end: number } {
  let runEnd = i;
  for (let w; runEnd < text.length && (w = uLocalWidth(text, runEnd, marks)); ) runEnd += w;
  const end = runEnd < text.length && text.charCodeAt(runEnd) === AT ? uDomainEnd(text, runEnd + 1, marks) : -1;
  return { runEnd, end };
}

/**
 * The first Unicode match at or after `from`, as [start, end), or null. `from` is a code point boundary, as the u flag keeps it.
 * With `marks`, the match of MARKS_EMAIL_SOURCE instead of UNICODE_EMAIL_SOURCE.
 */
export function findUnicodeEmail(text: string, from: number, marks = false): readonly [number, number] | null {
  let i = from;
  while (i < text.length) {
    const w = uLocalWidth(text, i, marks);
    if (!w) {
      i += cpWidth(text, i);
      continue;
    }
    const { runEnd, end } = uRun(text, i, marks);
    if (end !== -1) return [i, end];
    // As above: every place in the run needs the same "@" and domain.
    i = runEnd;
  }
  return null;
}

// ---------------------------------------------------------------------------
// The folded view (DECISIONS.md 856, narrowed by 857): an address written with look-alikes.
//
// An East Asian keyboard writes the dot as "。", a pasted address can hold a
// full-width "＠", a word processor makes a hyphen "‑", and a zero-width
// character, a soft hyphen or a direction mark can sit inside one unseen. The
// three scans above read none of those, so the step also scans a view of the
// text in which they read as the pattern's own characters. The view keeps every
// offset: each look-alike is one code unit read as one, and a character with no
// width that is transparent is left out of the view, each view unit remembering
// the text's unit it came from. A span found in the view is mapped back to the
// text from its first character to its last, so the characters with no width
// inside it are hidden with it, and none can start or end it.
//
// A look-alike must not join an address to the prose round it (857). Japanese
// and Chinese end every sentence with "。", and Thai, Khmer and Japanese text
// can be joined by zero-width spaces: read freely, either let an address swallow
// the sentences beside it. So:
// - "@", "_", "+", "%" and the apostrophe's look-alikes always read as theirs.
// - A dot's look-alike reads as "." only between two Latin labels: the run of
//   label characters on each side of it (letters, digits, marks, hyphens and
//   characters with no width, up to anything else) is made only of English
//   letters and digits, plain or full width, and hyphens, and holds at least one
//   of them. "jo@example。com" is one address; in "jo@example.com。次の文" the
//   full stop is a full stop, and "次の文。jo@x.com" does not read the sentence
//   before into the address either.
// - A hyphen's look-alike reads as "-" only inside such a Latin run, so a
//   full-width hyphen in Japanese does not join a word to an address. The long
//   dashes (figure, en and em dash, minus) are not read as hyphens at all
//   (858): they are clause and number punctuation in English and French, and
//   "Email jo@x.com—then call." must hide the address alone.
// - A character with no width (every \p{Cf}) is transparent only where the
//   characters either side of its run are each an English letter or digit, one
//   of the address's own punctuation marks or a look-alike of one that reads as
//   it, or an apostrophe with an English letter on its far side. Elsewhere it is
//   kept, and reads as what it is: not part of an address.
// Left alone, on purpose: "[at]", an "@" with spaces round it and a middle dot.
// They are words or ordinary punctuation, and reading them as an address's would
// hide ordinary prose.
//
// In the view an apostrophe between two letters is part of a local part too, so
// "o'brien@x.com" is hidden whole where 854's scans leave "o'" in view.
//
// The step stays a union: these scans are added to the three above, never put
// in their place, so it can only hide more. Text with none of the characters
// below has the text itself as its view and no apostrophe, so its three view
// scans are the three above: it is not made, and they find nothing new.

/** Each look-alike, with the character the pattern reads it as. Dots and hyphens only where DOT_LIKE and HYPHEN_LIKE say. */
export const LOOK_ALIKES: Readonly<Record<string, string>> = {
  "＠": "@", // FULLWIDTH COMMERCIAL AT: full-width input, pasted from East Asian text
  "﹫": "@", // SMALL COMMERCIAL AT: a compatibility form NFKC reads as "@"
  "．": ".", // FULLWIDTH FULL STOP
  "﹒": ".", // SMALL FULL STOP
  "․": ".", // ONE DOT LEADER: NFKC reads it as "."
  "。": ".", // IDEOGRAPHIC FULL STOP: the dot a Japanese or Chinese keyboard types
  "｡": ".", // HALFWIDTH IDEOGRAPHIC FULL STOP: the same, half width
  "－": "-", // FULLWIDTH HYPHEN-MINUS
  "﹣": "-", // SMALL HYPHEN-MINUS
  "‐": "-", // HYPHEN
  "‑": "-", // NON-BREAKING HYPHEN: what a word processor puts in "my‑company"
  "＿": "_", // FULLWIDTH LOW LINE
  "＋": "+", // FULLWIDTH PLUS SIGN
  "﹢": "+", // SMALL PLUS SIGN
  "％": "%", // FULLWIDTH PERCENT SIGN
  "﹪": "%", // SMALL PERCENT SIGN
  "’": "'", // RIGHT SINGLE QUOTATION MARK: the apostrophe word processors type
};
/** The dot's look-alikes: each reads as "." only between two Latin labels (857, rule 1). */
export const DOT_LIKE: ReadonlySet<string> = new Set(Object.keys(LOOK_ALIKES).filter((k) => LOOK_ALIKES[k] === "."));
/** The hyphen's look-alikes: each reads as "-" only inside a Latin label (857, rule 3). */
export const HYPHEN_LIKE: ReadonlySet<string> = new Set(Object.keys(LOOK_ALIKES).filter((k) => LOOK_ALIKES[k] === "-"));
/**
 * Some characters with no width, for the tests and probes to draw from: zero-width space, non-joiner and
 * joiner, word joiner, byte-order mark, soft hyphen, the direction marks and controls, the Arabic letter mark,
 * the Mongolian vowel separator, a tag letter and a musical format character (the last two a pair each). The
 * view treats every \p{Cf} as one of them.
 */
export const NO_WIDTH: ReadonlySet<string> = new Set(["​", "‌", "‍", "⁠", "﻿", "­", "‎", "‏", "‪", "‮", "⁦", "⁩", "؜", "᠎", "\u{E0041}", "\u{1D173}"]);

const APOSTROPHE = 0x27;
/** Whether a text needs a view of its own: it holds a look-alike, a character with no width or an apostrophe. */
const SPECIAL = new RegExp(`[\\p{Cf}'${Object.keys(LOOK_ALIKES).join("")}]`, "u");
const isHigh = (c: number): boolean => c >= 0xd800 && c <= 0xdbff;
const isLow = (c: number): boolean => c >= 0xdc00 && c <= 0xdfff;

// What each code point is to the view. A pair's second unit is TAIL, and belongs to the first.
const OTHER = 0;
const NO_WIDTH_K = 1;
/** An English letter or digit, plain or full width, or "-". */
const LATIN = 2;
/** Any other letter, digit or mark. */
const LETTER_K = 3;
const DOT_K = 4;
const HYPHEN_K = 5;
const TAIL = 6;
const FORMAT = /^\p{Cf}$/u;
const CODES = { dot: new Set([...DOT_LIKE].map((c) => c.charCodeAt(0))), hyphen: new Set([...HYPHEN_LIKE].map((c) => c.charCodeAt(0))) };
/** The plain form of each look-alike that always reads as it ("@", "_", "+", "%", the apostrophe). */
const ALWAYS = new Map<number, number>(Object.entries(LOOK_ALIKES).filter(([, v]) => v !== "." && v !== "-").map(([k, v]) => [k.charCodeAt(0), v.charCodeAt(0)]));
/** Each code unit of the BMP's kind, worked out the first time it is asked for (255 until then). */
const BMP_KIND = new Uint8Array(0x10000).fill(255);
function kindOf(text: string, i: number, w: number): number {
  const c = text.charCodeAt(i);
  if (c < 0x80) return isLabel(c) ? LATIN : OTHER;
  if (w === 1 && BMP_KIND[c] !== 255) return BMP_KIND[c]!;
  let k: number;
  if ((c >= 0xff10 && c <= 0xff19) || (c >= 0xff21 && c <= 0xff3a) || (c >= 0xff41 && c <= 0xff5a)) k = LATIN;
  else if (CODES.hyphen.has(c)) k = HYPHEN_K;
  else if (CODES.dot.has(c)) k = DOT_K;
  else {
    const s = text.slice(i, i + w);
    k = FORMAT.test(s) ? NO_WIDTH_K : LETTER_DIGIT_OR_MARK.test(s) ? LETTER_K : OTHER;
  }
  // A lone half of a pair is OTHER (no property matches it) and is cached as that, which is what it always is.
  if (w === 1) BMP_KIND[c] = k;
  return k;
}
/** An English letter or digit, or one of the address's own punctuation marks, as plain code units. */
const isAddressChar = (c: number): boolean => isLocal(c) || c === AT;
const isAsciiLetter = (c: number): boolean => (c >= 0x61 && c <= 0x7a) || (c >= 0x41 && c <= 0x5a);

/** The view's text, the text's unit each of its units came from, and for each place in the text the view's place at or after it. */
export type View = { text: string; at: Int32Array; of: Int32Array };

/** The folded view of `text`, or null when it would be the text itself and hold no apostrophe. With `always`, made even then. */
export function viewOf(text: string, always = false): View | null {
  if (!always && !SPECIAL.test(text)) return null;
  const n = text.length;
  const kind = new Uint8Array(n);
  for (let i = 0; i < n; ) {
    const w = cpWidth(text, i);
    kind[i] = kindOf(text, i, w);
    if (w === 2) kind[i + 1] = TAIL;
    i += w;
  }
  // The runs of label characters: 2 where the run is Latin, 1 where it is not, 0 outside any run.
  const run = new Uint8Array(n);
  for (let i = 0; i < n; ) {
    const k = kind[i]!;
    if (k !== LATIN && k !== LETTER_K && k !== HYPHEN_K && k !== NO_WIDTH_K) {
      i++;
      continue;
    }
    let j = i;
    let latin = false;
    let other = false;
    for (; j < n; j++) {
      const kj = kind[j]!;
      if (kj === LATIN || kj === HYPHEN_K) latin = true;
      else if (kj === LETTER_K) other = true;
      else if (kj !== NO_WIDTH_K && kj !== TAIL) break;
    }
    run.fill(latin && !other ? 2 : 1, i, j);
    i = j;
  }
  // Each look-alike's plain form where it reads as one, else 0.
  const plain = new Uint16Array(n);
  for (let i = 0; i < n; i++) {
    const k = kind[i]!;
    if (k === HYPHEN_K) plain[i] = run[i] === 2 ? 0x2d : 0;
    else if (k === DOT_K) plain[i] = i > 0 && run[i - 1] === 2 && i + 1 < n && run[i + 1] === 2 ? DOT : 0;
    else plain[i] = ALWAYS.get(text.charCodeAt(i)) ?? 0;
  }
  // A neighbour that lets a run of characters with no width be transparent; `far` is the place beyond it.
  const lets = (k: number, far: number): boolean => {
    if (kind[k] === TAIL) return false;
    const c = plain[k] || text.charCodeAt(k);
    if (c === APOSTROPHE) return far >= 0 && far < n && isAsciiLetter(text.charCodeAt(far));
    return c < 0x80 && isAddressChar(c);
  };
  const gone = new Uint8Array(n);
  for (let i = 0; i < n; ) {
    if (kind[i] !== NO_WIDTH_K) {
      i++;
      continue;
    }
    let j = i;
    while (j < n && (kind[j] === NO_WIDTH_K || kind[j] === TAIL)) j++;
    if (i > 0 && j < n && lets(i - 1, i - 2) && lets(j, j + 1)) gone.fill(1, i, j);
    i = j;
  }
  const units = new Uint16Array(n);
  const at = new Int32Array(n);
  const of = new Int32Array(n + 1);
  let m = 0;
  for (let i = 0; i < n; i++) {
    of[i] = m;
    if (gone[i]) continue;
    units[m] = plain[i] || text.charCodeAt(i);
    at[m++] = i;
  }
  of[n] = m;
  let out = "";
  for (let k = 0; k < m; k += 8192) out += String.fromCharCode(...units.subarray(k, Math.min(m, k + 8192)));
  return { text: out, at: at.subarray(0, m), of };
}

/** Which of the three scans' letters a view scan reads: 850's, any letters, or any letters with combining marks. */
export type ViewMode = "ascii" | "unicode" | "marks";

/** The pattern each view scan matches as, over the view: the scan's own, with an apostrophe between two letters in the local part. */
export const VIEW_SOURCES: Readonly<Record<ViewMode, string>> = {
  ascii: String.raw`(?:[A-Za-z0-9._%+-]|(?<=[A-Za-z])'(?=[A-Za-z]))+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+`,
  unicode: String.raw`(?:[\p{L}\p{N}._%+-]|(?<=\p{L})'(?=\p{L}))+@[\p{L}\p{N}-]+(?:\.[\p{L}\p{N}-]+)+`,
  marks: String.raw`(?:[\p{L}\p{N}\p{M}._%+-]|(?<=[\p{L}\p{M}])'(?=\p{L}))+@[\p{L}\p{N}\p{M}-]+(?:\.[\p{L}\p{N}\p{M}-]+)+`,
};

const LETTER = /^\p{L}$/u;
const LETTER_OR_MARK = /^[\p{L}\p{M}]$/u;
const ASCII_LETTER = /^[A-Za-z]$/;

/** A label character's width at `i` in the mode's letters, 0 when it isn't one. */
function labelWidth(v: string, i: number, mode: ViewMode): number {
  if (mode === "ascii") return isLabel(v.charCodeAt(i)) ? 1 : 0;
  const w = cpWidth(v, i);
  return isULabel(v, i, w, mode === "marks") ? w : 0;
}
/** An apostrophe at `i` with a letter (in marks mode, a letter or a mark) just before it and a letter just after. */
function apostropheInside(v: string, i: number, mode: ViewMode): boolean {
  if (i === 0 || i + 1 >= v.length) return false;
  const pw = i >= 2 && isLow(v.charCodeAt(i - 1)) && isHigh(v.charCodeAt(i - 2)) ? 2 : 1;
  const prev = v.slice(i - pw, i);
  const next = mode === "ascii" ? v[i + 1]! : v.slice(i + 1, i + 1 + cpWidth(v, i + 1));
  if (mode === "ascii") return ASCII_LETTER.test(prev) && ASCII_LETTER.test(next);
  return (mode === "marks" ? LETTER_OR_MARK : LETTER).test(prev) && LETTER.test(next);
}
/** A local part character's width at `i`, 0 when it isn't one. Whether it is depends on the text round it only, never on where a match began. */
function localWidth(v: string, i: number, mode: ViewMode): number {
  const c = v.charCodeAt(i);
  if (c === DOT || c === 0x5f || c === 0x25 || c === 0x2b) return 1;
  if (c === APOSTROPHE) return apostropheInside(v, i, mode) ? 1 : 0;
  return labelWidth(v, i, mode);
}
/** Where the domain from `at` ends in the mode's letters, as domainEnd above. */
function viewDomainEnd(v: string, at: number, mode: ViewMode): number {
  const label = (from: number): number => {
    let i = from;
    for (let w; i < v.length && (w = labelWidth(v, i, mode)); ) i += w;
    return i;
  };
  let i = label(at);
  if (i === at) return -1;
  let end = -1;
  while (i + 1 < v.length && v.charCodeAt(i) === DOT && labelWidth(v, i + 1, mode)) {
    i = label(i + 1);
    end = i;
  }
  return end;
}

/** The first match of VIEW_SOURCES[mode] in `v` at or after `from`, as [start, end), or null; linear, as findEmail is. */
export function findInView(v: string, from: number, mode: ViewMode): readonly [number, number] | null {
  let i = from;
  while (i < v.length) {
    const w = localWidth(v, i, mode);
    if (!w) {
      i += mode === "ascii" ? 1 : cpWidth(v, i);
      continue;
    }
    let runEnd = i + w;
    for (let x; runEnd < v.length && (x = localWidth(v, runEnd, mode)); ) runEnd += x;
    if (runEnd < v.length && v.charCodeAt(runEnd) === AT) {
      const end = viewDomainEnd(v, runEnd + 1, mode);
      if (end !== -1) return [i, end];
    }
    // As above: every place in the run needs the same "@" and domain.
    i = runEnd;
  }
  return null;
}

/** A view scan's next match in the text at or after `from`, as the text's [start, end). */
function findViewEmail(text: string, from: number, ctx: Ctx, mode: ViewMode): Span | null {
  if (ctx.view === undefined) ctx.view = viewOf(text);
  const view = ctx.view;
  if (!view) return null;
  const hit = findInView(view.text, view.of[from]!, mode);
  return hit && [view.at[hit[0]]!, view.at[hit[1] - 1]! + 1];
}

// ---------------------------------------------------------------------------
// The scrub's address step (DECISIONS.md 854): a union scan.
//
// One pattern in any letters can't simply replace 850's: its domain can read on
// through an ASCII address's local part and stop at that address's "@", so in
// "é@foo.bar@baz.com" it hides "é@foo.bar" and leaves "baz.com" showing, where
// 850 hid "foo.bar@baz.com". So the step hides every span that any of three
// scans finds: 850's (findEmail), the any-letters one (UNICODE_EMAIL_SOURCE, as
// the names guard reads it) and the any-letters one with combining marks
// (MARKS_EMAIL_SOURCE), and since 856 the same three over the folded view.
// Overlapping spans become one span, and one "[[email]]". Nothing 850 or 854
// hid can show: each of their matches lies inside a span.
//
// Spans that only touch stay apart, so on ASCII text, where all three scans
// find 850's matches, the step matches exactly as 850 did: "a@b.c_x@d.e" is
// still two addresses.
//
// Each scan keeps its own chain of matches, from the start of the text or from
// the end of its own last match, as a global pattern's would. A merged span ends
// where no scan's match crosses it, so every chain read from there finds what
// it found reading on from its own last match. The next match of each chain is
// kept between calls (it lies at or past the merged end), so a replace, matchAll
// or split reads the text once per scan, not once per match.

/** The any-letters pattern with combining marks, the widest of the three. */
export const MARKS_EMAIL_SOURCE = String.raw`[\p{L}\p{N}\p{M}._%+-]+@[\p{L}\p{N}\p{M}-]+(?:\.[\p{L}\p{N}\p{M}-]+)+`;

type Span = readonly [number, number];
/** What one scrub of one text shares between its scans: the folded view, made once, when first asked for. */
type Ctx = { view?: View | null };
const SCANS: ReadonlyArray<(text: string, from: number, ctx: Ctx) => Span | null> = [
  (text, from) => findEmail(text, from),
  (text, from) => findUnicodeEmail(text, from),
  (text, from) => findUnicodeEmail(text, from, true),
  // The same three over the folded view (DECISIONS.md 856), each with an apostrophe inside the local part.
  (text, from, ctx) => findViewEmail(text, from, ctx, "ascii"),
  (text, from, ctx) => findViewEmail(text, from, ctx, "unicode"),
  (text, from, ctx) => findViewEmail(text, from, ctx, "marks"),
];
/** A chain's next match, read from `from`: it is the first at or after any place from `from` up to its start. */
type Next = { from: number; hit: Span | null };

/** The first merged span at or after `from`, given (and updating) each chain's next match. */
function unionFrom(text: string, from: number, next: Next[], ctx: Ctx): Span | null {
  for (let k = 0; k < SCANS.length; k++) {
    const n = next[k];
    if (!n || n.from > from || (n.hit && n.hit[0] < from)) next[k] = { from, hit: SCANS[k](text, from, ctx) };
  }
  let start = Infinity;
  for (const n of next) if (n.hit && n.hit[0] < start) start = n.hit[0];
  if (start === Infinity) return null;
  let end = start;
  for (let grew = true; grew; ) {
    grew = false;
    for (let k = 0; k < SCANS.length; k++) {
      // Each chain gives up every match that starts in the span, or at its start.
      for (let hit = next[k].hit; hit && (hit[0] === start || hit[0] < end); hit = next[k].hit) {
        if (hit[1] > end) end = hit[1];
        next[k] = { from: hit[1], hit: SCANS[k](text, hit[1], ctx) };
        grew = true;
      }
    }
  }
  return [start, end];
}

/** The union scan, as [start, end) spans from `from`: what the step hides. */
export function* scrubEmailSpans(text: string, from = 0): Generator<Span> {
  const next: Next[] = [];
  const ctx: Ctx = {};
  for (let hit; (hit = unionFrom(text, from, next, ctx)); from = hit[1]) yield hit;
}

/**
 * The scrub's address step as a RegExp, for scrubSteps' callers (String.replace,
 * matchAll in replaceMarked). Its source is MARKS_EMAIL_SOURCE, for the record
 * only: the step is the union above, which that pattern alone under-describes
 * (DECISIONS.md 854). It refuses any other source, and any flag but g, u and y.
 */
export class ScrubEmailPattern extends RegExp {
  #text: string | undefined;
  #next: Next[] = [];
  #ctx: Ctx = {};

  constructor(source: string | RegExp = MARKS_EMAIL_SOURCE, flags = "gu") {
    super(source, flags);
    if (this.source !== MARKS_EMAIL_SOURCE || !/^g?uy?$/.test(this.flags)) throw new Error(`ScrubEmailPattern scans only /${MARKS_EMAIL_SOURCE}/ with u, and g or y`);
  }

  exec(input: string): RegExpExecArray | null {
    const text = String(input);
    const stateful = this.global || this.sticky;
    const from = stateful ? Math.max(0, Math.min(Math.trunc(Number(this.lastIndex)) || 0, Number.MAX_SAFE_INTEGER)) : 0;
    if (this.#text !== text) [this.#text, this.#next, this.#ctx] = [text, [], {}];
    let hit = from > text.length ? null : unionFrom(text, from, this.#next, this.#ctx);
    // Sticky: a match only where one starts at `from`, which is where the first from there starts if anywhere.
    if (hit && this.sticky && hit[0] !== from) hit = null;
    // The chains are kept even when none has a match left: split asks again at every later place, and "none
    // from here" answers each of those without a second read to the end.
    if (!hit) {
      if (stateful) this.lastIndex = 0;
      return null;
    }
    if (stateful) this.lastIndex = hit[1];
    const out = [text.slice(hit[0], hit[1])] as unknown as RegExpExecArray;
    out.index = hit[0];
    out.input = text;
    out.groups = undefined;
    return out;
  }
}
