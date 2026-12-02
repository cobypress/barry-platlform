import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { EMAIL_SOURCE, findUnicodeEmail, MARKS_EMAIL_SOURCE, ScrubEmailPattern, scrubEmailSpans, UNICODE_EMAIL_SOURCE } from "../email.ts";
import { Pseudonymiser } from "../pseudonymiser.ts";
import { replaceMarked, scrubMarked, type Marked } from "../../fix/marked.ts";

// The scrub's address step in any letters, as a union scan (DECISIONS.md 854).
// The rule above all: no character 850's step hid may show. Each scan's own
// pattern is kept here, run by the backtracking engine, as the reference, and
// the union is worked out again from those, independently of the scanner.

type Span = readonly [number, number];
type Hit = readonly [string, number];
const OLD = new RegExp(EMAIL_SOURCE, "g");
const UNI = new RegExp(UNICODE_EMAIL_SOURCE, "gu");
const MARKS = new RegExp(MARKS_EMAIL_SOURCE, "gu");
const spans = (re: RegExp, text: string): Span[] => [...text.matchAll(re)].map((m) => [m.index, m.index + m[0].length] as const);
const hits = (re: RegExp, text: string): Hit[] => [...text.matchAll(re)].map((m) => [m[0], m.index] as const);
const ASCII = /^[\x00-\x7f]*$/;

/** The three chains merged where they overlap, from the reference patterns alone. */
function referenceUnion(text: string): Span[] {
  const all = [...spans(OLD, text), ...spans(UNI, text), ...spans(MARKS, text)].sort((a, b) => a[0] - b[0] || b[1] - a[1]);
  const out: Array<[number, number]> = [];
  for (const [s, e] of all) {
    const last = out.at(-1);
    if (last && s < last[1]) last[1] = Math.max(last[1], e);
    else if (last && s === last[0]) last[1] = Math.max(last[1], e);
    else out.push([s, e]);
  }
  return out;
}
/** Which code units each list of spans hides. */
function hidden(length: number, list: Span[]): Uint8Array {
  const out = new Uint8Array(length);
  for (const [s, e] of list) out.fill(1, s, e);
  return out;
}
const inside = (inner: Span, outer: Span[]): number => outer.filter(([s, e]) => s <= inner[0] && inner[1] <= e).length;

type Tally = { compared: number; ascii: number; withOld: number; newlyHidden: number; failures: string[] };
const tally = (): Tally => ({ compared: 0, ascii: 0, withOld: 0, newlyHidden: 0, failures: [] });
/** Every check of the decision on one text; the first few failures are kept. */
function check(text: string, t: Tally): void {
  t.compared++;
  const fail = (why: string): void => {
    if (t.failures.length < 5) t.failures.push(`${why}: ${JSON.stringify(text)}`);
  };
  const now = spans(new ScrubEmailPattern(), text);
  const old = spans(OLD, text);
  if (old.length) t.withOld++;
  // The scanner gives the union the reference patterns give.
  if (JSON.stringify(now) !== JSON.stringify(referenceUnion(text))) fail("not the reference union");
  // Every match of every scan, 850's first, lies inside one span.
  for (const list of [old, spans(UNI, text), spans(MARKS, text)]) for (const s of list) if (inside(s, now) !== 1) fail("a match outside one span");
  // The spans do not overlap (spans that only touch stay apart, as 850 keeps them).
  for (let i = 1; i < now.length; i++) if (now[i][0] < now[i - 1][1]) fail("spans overlap");
  // Nothing 850 hid shows: compare what each replace leaves, place by place in the text.
  const was = hidden(text.length, old);
  const is = hidden(text.length, now);
  let more = false;
  for (let i = 0; i < text.length; i++) {
    if (was[i] && !is[i]) fail(`850 hid ${JSON.stringify(text[i])} at ${i}, now shown`);
    if (is[i] && !was[i]) more = true;
  }
  if (more) t.newlyHidden++;
  let rebuilt = "";
  let at = 0;
  for (const [s, e] of now) (rebuilt += text.slice(at, s) + "[[email]]"), (at = e);
  if (text.replace(new ScrubEmailPattern(), "[[email]]") !== rebuilt + text.slice(at)) fail("replace is not the spans");
  // On ASCII the matches are 850's, text and offset.
  if (ASCII.test(text)) {
    t.ascii++;
    if (JSON.stringify(hits(new ScrubEmailPattern(), text)) !== JSON.stringify(hits(OLD, text))) fail("ASCII differs from 850");
  }
}

function seeded(seed: number): () => number {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
function* generated(alphabet: string[], count: number, seed: number, max = 16): Generator<string> {
  const random = seeded(seed);
  for (let n = 0; n < count; n++) {
    const length = Math.floor(random() * (max + 1));
    let text = "";
    for (let i = 0; i < length; i++) text += alphabet[Math.floor(random() * alphabet.length)];
    yield text;
  }
}
function* exhaustive(alphabet: string[], max: number, prefix = ""): Generator<string> {
  if (prefix) yield prefix;
  if (prefix.length >= max) return;
  for (const c of alphabet) yield* exhaustive(alphabet, max, prefix + c);
}
const fill = (unit: string, n = 1_000_000): string => unit.repeat(Math.ceil(n / unit.length)).slice(0, n);

/** 850's hand cases (src/privacy/__tests__/email-pattern.test.ts), and the decision's own. */
const HAND = ["jane.doe@example.com", "jane+sales@example.com", "mary-ann_o%x@my-host.example.com", "ops@eu.mail.example.co.uk", "JANE.DOE@EXAMPLE.COM", "Write to jane@example.com.", "jane@example.com, then", "(jane@example.com)", "<jane@example.com>", '"jane@example.com"', "'jane@example.com'", "[jane@example.com]", "a@b.c_x@d.e", "a@b.cc.d@e.f", "jo@example.com;al@example.com", "jo@example.comal@example.com", "a@b", "@name", "name@", "v2@3x", "a@b.", "a@.b", "a@b..c", "a@b.c..d", "..a@b.c", "a@@b.c", "é@b.c", "xé@b.c", "jöe@b.c", "", "é@foo.bar@baz.com", "a@bé.c@d.e", "é@b.c_x@d.e", "é@x.com", "é@b.ćé@d.e"];
/** ASCII, accented letters, Greek and Cyrillic, a surrogate-pair letter, a combining mark, Arabic-Indic and Roman-numeral digits, the punctuation, and pieces that make addresses. */
const PIECES = ["a", "Z", "0", "é", "Ö", "λ", "ж", "\u{1D49C}", "́", "٣", "Ⅷ", ".", "-", "_", "%", "+", "@", " ", ",", "a@b.c", "@b.c", "é@x.é", "é", "@é.", "x@"];

describe("the scrub's address step as a union scan (DECISIONS.md 854)", () => {
  test("the widest scan matches its own pattern exactly, so its chain is the pattern's", () => {
    let compared = 0;
    let withHit = 0;
    const diffs: string[] = [];
    const mine = (text: string): Hit[] => {
      const out: Hit[] = [];
      for (let from = 0, hit; (hit = findUnicodeEmail(text, from, true)); from = hit[1]) out.push([text.slice(hit[0], hit[1]), hit[0]]);
      return out;
    };
    const texts = function* (): Generator<string> {
      yield* HAND;
      yield* exhaustive(["a", "é", "́", ".", "-", "@", " "], 6);
      yield* exhaustive(["a", "\u{1D49C}", "٣", "\ud800", "\udc00", ".", "@"], 5);
      yield* generated(PIECES, 1_000_000, 8541);
    };
    for (const text of texts()) {
      compared++;
      const ref = hits(MARKS, text);
      if (ref.length) withHit++;
      if (JSON.stringify(mine(text)) !== JSON.stringify(ref) && diffs.length < 5) diffs.push(JSON.stringify(text));
    }
    console.log(`marks scan: ${compared} strings, ${withHit} with an address, no difference`);
    assert.deepEqual(diffs, []);
    assert.ok(withHit > 200_000);
  });

  test("850's hand cases and the decision's: nothing 850 hid shows, every match inside one span, ASCII as 850", () => {
    const t = tally();
    for (const text of HAND) check(text, t);
    assert.deepEqual(t.failures, []);
  });

  test("every string to length 7 over a, é, ., -, _, @ and a space (960,799)", () => {
    const t = tally();
    for (const text of exhaustive(["a", "é", ".", "-", "_", "@", " "], 7)) check(text, t);
    console.log(`union, exhaustive: ${t.compared} strings (${t.ascii} ASCII), ${t.withOld} where 850 hid something, ${t.newlyHidden} where more is hidden; no failure`);
    assert.equal(t.compared, 960_799);
    assert.deepEqual(t.failures, []);
  });

  test("2,000,000 generated strings over ASCII, accents, other scripts, marks and other digits", () => {
    const t = tally();
    for (const text of generated(PIECES, 2_000_000, 854)) check(text, t);
    console.log(`union, generated: ${t.compared} strings (${t.ascii} ASCII), ${t.withOld} where 850 hid something, ${t.newlyHidden} where more is hidden; no failure`);
    assert.deepEqual(t.failures, []);
    assert.ok(t.withOld > 200_000 && t.newlyHidden > 200_000, `${t.withOld}, ${t.newlyHidden}`);
  });

  test("500,000 generated ASCII strings match exactly as 850", () => {
    const t = tally();
    for (const text of generated(["a", "b", "Z", "0", "9", "-", "_", "%", "+", ".", "@", " ", ",", "(", '"', "\n", "ab", "x.y", "a@b", "@b.c", "a@b.c", "..", "--"], 500_000, 8542)) check(text, t);
    assert.equal(t.ascii, t.compared);
    assert.deepEqual(t.failures, []);
  });

  test("the stop case and its mirrors come out as the decision says", () => {
    const scrub = (text: string): string => text.replace(new ScrubEmailPattern(), "[[email]]");
    assert.equal("é@foo.bar@baz.com".replace(OLD, "[[email]]"), "é@[[email]]");
    assert.equal(scrub("é@foo.bar@baz.com"), "[[email]]");
    assert.equal(scrub("a@bé.c@d.e"), "[[email]]");
    assert.equal(scrub("é@b.c_x@d.e"), "[[email]]");
    // Spans that only touch stay two, as 850 has them.
    assert.equal(scrub("a@b.c_x@d.e"), "[[email]][[email]]");
  });

  test("what is newly hidden, one example of each kind", () => {
    const KINDS: Array<[string, string, string]> = [
      ["an accented local part", "write to jé@x.com", "write to [[email]]"],
      ["an accented domain", "jo@exämple.com", "[[email]]"],
      ["a non-Latin script", "λ@ж.λ", "[[email]]"],
      ["a letter beyond the BMP", "\u{1D49C}@\u{1D49C}.com", "[[email]]"],
      ["other scripts' digits", "٣@٣.٣", "[[email]]"],
      ["a combining accent", "é@x.com", "[[email]]"],
      ["850's tail of a wider address", "jöe@b.c", "[[email]]"],
      ["850 and a wider one overlapping", "é@foo.bar@baz.com", "[[email]]"],
    ];
    for (const [, text, expected] of KINDS) {
      assert.notEqual(text.replace(OLD, "[[email]]"), expected);
      assert.equal(text.replace(new ScrubEmailPattern(), "[[email]]"), expected, text);
    }
  });

  test("it is a regex as the scrub's callers use one: replacer arguments, lastIndex, matchAll, split, clones", () => {
    // Where the union is the widest pattern's matches, a built-in regex of that pattern is the reference.
    for (const s of ["x a.b@c.d y e@f.gh z", "x jö@exämple.com y λ@ж.λ z é@x.co"]) {
      const forms: Array<[string, (r: RegExp) => unknown]> = [
        ["replace fn args", (r) => { const out: unknown[] = []; s.replace(r, (...x) => (out.push(x), "")); return out; }],
        ["replaceAll", (r) => s.replaceAll(r, "[[email]]")],
        ["replace $&", (r) => s.replace(r, "<$&>")],
        ["match g", (r) => s.match(r)],
        ["search", (r) => [s.search(r), r.lastIndex]],
        ["split", (r) => s.split(r)],
        ["exec fail lastIndex", (r) => { r.lastIndex = 3; return [r.exec("none here"), r.lastIndex]; }],
        ["exec ok lastIndex", (r) => { const m = r.exec(s); return [m && [...m], m?.index, r.lastIndex]; }],
        ["test loop", (r) => [r.test(s), r.lastIndex, r.test(s), r.lastIndex, r.test(s), r.lastIndex, r.test(s)]],
        ["leftover lastIndex then replace", (r) => { r.test(s); return [s.replace(r, "E"), r.lastIndex]; }],
        ["leftover lastIndex then matchAll", (r) => { r.test(s); return [...s.matchAll(r)].map((m) => m.index); }],
        ["lastIndex huge", (r) => { r.lastIndex = 1e20; return [r.exec(s), r.lastIndex]; }],
        ["lastIndex negative", (r) => { r.lastIndex = -5; return [r.exec(s)?.index, r.lastIndex]; }],
        ["lastIndex a string", (r) => { (r as unknown as { lastIndex: string }).lastIndex = "7"; return [r.exec(s)?.index, r.lastIndex]; }],
        ["empty", (r) => ["".replace(r, "E"), [..."".matchAll(r)].length, r.exec("")]],
        ["source, flags", (r) => [r.source, r.flags, String(r), r.global, r.unicode]],
        ["new RegExp(r, g) clone", (r) => s.replace(new RegExp(r, "g"), "E")],
        ["matchAll", (r) => [...s.matchAll(r)].map((m) => [m[0], m.index])],
        ["Symbol.replace", (r) => (r as unknown as { [Symbol.replace](s: string, by: string): string })[Symbol.replace](s, "E")],
        ["groups", (r) => { const m = r.exec(s)!; return [m.length, m.groups]; }],
      ];
      for (const [name, form] of forms) assert.deepEqual(form(new ScrubEmailPattern()), form(new RegExp(MARKS_EMAIL_SOURCE, "gu")), `${name} on ${s}`);
      for (let at = 0; at <= s.length; at++) {
        const [mine, ref] = [new ScrubEmailPattern(MARKS_EMAIL_SOURCE, "uy"), new RegExp(MARKS_EMAIL_SOURCE, "uy")];
        mine.lastIndex = ref.lastIndex = at;
        assert.deepEqual([mine.exec(s)?.[0], mine.lastIndex], [ref.exec(s)?.[0], ref.lastIndex], `sticky at ${at}`);
      }
    }
    // Where the union is wider than any one pattern: the same calls, against a built-in regex of its one span.
    const s = "say é@foo.bar@baz.com now";
    const ref = /é@foo\.bar@baz\.com/gu;
    assert.deepEqual(s.split(new ScrubEmailPattern()), s.split(ref));
    assert.deepEqual([...s.matchAll(new ScrubEmailPattern())].map((m) => [m[0], m.index]), [...s.matchAll(ref)].map((m) => [m[0], m.index]));
    const args: unknown[] = [];
    s.replace(new ScrubEmailPattern(), (...x) => (args.push(x), ""));
    const refArgs: unknown[] = [];
    s.replace(ref, (...x) => (refArgs.push(x), ""));
    assert.deepEqual(args, refArgs);
    // Only its own source, and only g, u and y.
    assert.throws(() => new ScrubEmailPattern(EMAIL_SOURCE, "gu"));
    assert.throws(() => new ScrubEmailPattern(MARKS_EMAIL_SOURCE, "giu"));
    assert.throws(() => new ScrubEmailPattern(MARKS_EMAIL_SOURCE, "gv"));
    assert.equal(new ScrubEmailPattern(MARKS_EMAIL_SOURCE, "u").exec("zz é@b.co")?.index, 3);
  });

  test("scrubSteps has one address step, and marks are carried through a merged span", () => {
    const p = new Pseudonymiser();
    p.label("user", "005000000000001AAA", "Alex Morgan", ["alex.morgan@example.com"]);
    const steps = p.scrubSteps();
    assert.equal(steps.filter(([re]) => re instanceof ScrubEmailPattern).length, 1);
    assert.equal(p.scrubSteps(false).filter(([re]) => re instanceof ScrubEmailPattern).length, 1);
    const texts: Marked[] = [
      // An org value across the merged span's start, inside it, around it, and two values with it across both.
      { text: "Owner é@foo.bar@baz.com runs", spans: [{ start: 0, end: 9 }] },
      { text: "Owner é@foo.bar@baz.com runs", spans: [{ start: 8, end: 15 }] },
      { text: "Owner é@foo.bar@baz.com runs", spans: [{ start: 6, end: 23 }] },
      { text: "Owner é@foo.bar@baz.com runs", spans: [{ start: 6, end: 10 }, { start: 16, end: 28 }] },
      { text: "Flow a@bé.c@d.e and jo@example.com", spans: [{ start: 0, end: 15 }] },
      { text: "Rule é@b.c_x@d.e", spans: [{ start: 5, end: 16 }] },
      { text: "Rule é@b.c_x@d.e", spans: null },
    ];
    for (const m of texts) {
      // The same spans, as a built-in regex of the literal matches, is the reference for how marks are carried.
      const found = [...m.text.matchAll(new ScrubEmailPattern())].map((h) => h[0].replace(/[.*+?^${}()|[\]\\]/g, "\\$&"));
      const ref = new RegExp(found.join("|"), "gu");
      assert.deepEqual(replaceMarked(m, new ScrubEmailPattern(), () => "[[email]]", true, true), replaceMarked(m, ref, () => "[[email]]", true, true), m.text);
      const scrubbed = scrubMarked(m, p);
      assert.ok(!/@/.test(scrubbed.text), scrubbed.text);
    }
  });

  test("the worst cases at 1,000,000 characters take a moment, not seconds", () => {
    const step = new Pseudonymiser().scrubSteps().find(([re]) => re instanceof ScrubEmailPattern)![0];
    const UNITS = ["_", ".", "a", "7", "a.b", "a@", "@", "a@b.", "é", "é@", "é.", "@é.", "a@é.", "é@b.c_", "é", "́", "\u{1D49C}", "\u{1D49C}@", "λж", "é@foo.bar@", "a@b.c ", "é@b.c "];
    const times: string[] = [];
    for (const unit of UNITS) {
      const text = fill(unit);
      const start = performance.now();
      text.replace(step, () => "[[email]]");
      const replaceMs = performance.now() - start;
      const splitStart = performance.now();
      text.split(new ScrubEmailPattern());
      const splitMs = performance.now() - splitStart;
      const oldStart = performance.now();
      [...scrubEmailSpans(text)].length;
      const spansMs = performance.now() - oldStart;
      times.push(`${JSON.stringify(unit)} x 1,000,000: replace ${replaceMs.toFixed(1)} ms, split ${splitMs.toFixed(1)} ms, spans ${spansMs.toFixed(1)} ms`);
      // Well under a tenth of a second on a quiet machine; a second leaves room for a loaded one.
      assert.ok(replaceMs < 1000 && splitMs < 1000, `${unit}: ${replaceMs.toFixed(0)} / ${splitMs.toFixed(0)} ms`);
    }
    console.log(times.join("\n"));
  });
});
