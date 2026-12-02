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
/** [\p{L}\p{N}-] at `i`, `w` units wide; with `marks`, [\p{L}\p{N}\p{M}-]. */
const isULabel = (text: string, i: number, w: number, marks = false): boolean => {
  const c = text.charCodeAt(i);
  if (c < 0x80) return isLabel(c);
  return (marks ? LETTER_DIGIT_OR_MARK : LETTER_OR_DIGIT).test(text.slice(i, i + w));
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
// The scrub's address step (DECISIONS.md 854): a union scan.
//
// One pattern in any letters can't simply replace 850's: its domain can read on
// through an ASCII address's local part and stop at that address's "@", so in
// "é@foo.bar@baz.com" it hides "é@foo.bar" and leaves "baz.com" showing, where
// 850 hid "foo.bar@baz.com". So the step hides every span that any of three
// scans finds: 850's (findEmail), the any-letters one (UNICODE_EMAIL_SOURCE, as
// the names guard reads it) and the any-letters one with combining marks
// (MARKS_EMAIL_SOURCE). Overlapping spans become one span, and one "[[email]]".
// Nothing 850 hid can show: each of its matches lies inside a span.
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
const SCANS: ReadonlyArray<(text: string, from: number) => Span | null> = [
  (text, from) => findEmail(text, from),
  (text, from) => findUnicodeEmail(text, from),
  (text, from) => findUnicodeEmail(text, from, true),
];
/** A chain's next match, read from `from`: it is the first at or after any place from `from` up to its start. */
type Next = { from: number; hit: Span | null };

/** The first merged span at or after `from`, given (and updating) each chain's next match. */
function unionFrom(text: string, from: number, next: Next[]): Span | null {
  for (let k = 0; k < SCANS.length; k++) {
    const n = next[k];
    if (!n || n.from > from || (n.hit && n.hit[0] < from)) next[k] = { from, hit: SCANS[k](text, from) };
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
        next[k] = { from: hit[1], hit: SCANS[k](text, hit[1]) };
        grew = true;
      }
    }
  }
  return [start, end];
}

/** The union scan, as [start, end) spans from `from`: what the step hides. */
export function* scrubEmailSpans(text: string, from = 0): Generator<Span> {
  const next: Next[] = [];
  for (let hit; (hit = unionFrom(text, from, next)); from = hit[1]) yield hit;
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

  constructor(source: string | RegExp = MARKS_EMAIL_SOURCE, flags = "gu") {
    super(source, flags);
    if (this.source !== MARKS_EMAIL_SOURCE || !/^g?uy?$/.test(this.flags)) throw new Error(`ScrubEmailPattern scans only /${MARKS_EMAIL_SOURCE}/ with u, and g or y`);
  }

  exec(input: string): RegExpExecArray | null {
    const text = String(input);
    const stateful = this.global || this.sticky;
    const from = stateful ? Math.max(0, Math.min(Math.trunc(Number(this.lastIndex)) || 0, Number.MAX_SAFE_INTEGER)) : 0;
    if (this.#text !== text) [this.#text, this.#next] = [text, []];
    let hit = from > text.length ? null : unionFrom(text, from, this.#next);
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
