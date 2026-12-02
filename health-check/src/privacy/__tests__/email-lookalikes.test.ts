import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { EMAIL_SOURCE, findInView, findUnicodeEmail, LOOK_ALIKES, MARKS_EMAIL_SOURCE, NO_WIDTH, ScrubEmailPattern, scrubEmailSpans, UNICODE_EMAIL_SOURCE, VIEW_SOURCES, viewOf } from "../email.ts";
import { fold, findNames } from "../names.ts";
import { Pseudonymiser } from "../pseudonymiser.ts";
import { replaceMarked, scrubMarked, type Marked } from "../../fix/marked.ts";
import { ALL_MODULES } from "../../domains/index.ts";
import { runHealthCheck } from "../../engine/run.ts";
import { runFromRecording, tempDir } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration, loadRecording, syntheticProvider } from "../../testing/replay.ts";
import { buildScaleOrg, FIVE_HUNDRED_USERS, scaled } from "../../testing/scale-org.ts";
import { Simulator } from "../../testing/simulator.ts";
import { AS_OF, CONNECTED_USER } from "../../testing/synthetic-org.ts";

// The scrub sees through an address's look-alike characters, and so does the
// guard (DECISIONS.md 856). The rule above all: no character 854's step hid may
// show, and the guard never reports less. The second: ordinary writing is not
// hidden by mistake. Every scan's pattern is kept here, run by the backtracking
// engine, and the folded view is made again here, so the step is checked
// against a reference worked out independently of its scanner.

type Span = readonly [number, number];
type Hit = readonly [string, number];
const OLD = new RegExp(EMAIL_SOURCE, "g");
const UNI = new RegExp(UNICODE_EMAIL_SOURCE, "gu");
const MARKS = new RegExp(MARKS_EMAIL_SOURCE, "gu");
const IN_VIEW = [new RegExp(VIEW_SOURCES.ascii, "g"), new RegExp(VIEW_SOURCES.unicode, "gu"), new RegExp(VIEW_SOURCES.marks, "gu")];
const spans = (re: RegExp, text: string): Span[] => [...text.matchAll(re)].map((m) => [m.index, m.index + m[0].length] as const);
const hits = (re: RegExp, text: string): Hit[] => [...text.matchAll(re)].map((m) => [m[0], m.index] as const);
const asHits = (text: string, list: Span[]): Hit[] => list.map(([s, e]) => [text.slice(s, e), s] as const);
const isHigh = (c: number): boolean => c >= 0xd800 && c <= 0xdbff;
const isLow = (c: number): boolean => c >= 0xdc00 && c <= 0xdfff;

// The view's rules (DECISIONS.md 857) as built-in regexes, worked out apart from the scanner's tables.
const DOTS = "．﹒․。｡";
const HYPHENS = "－﹣‐‑";
/** A label character, as the rules read runs: a letter, digit, mark, hyphen, hyphen look-alike or a character with no width. */
const RUN = String.raw`[\p{L}\p{N}\p{M}\p{Cf}\-${HYPHENS}]`;
/** A Latin run's characters: English letters and digits, plain or full width, hyphens and their look-alikes, and no width. */
const LAT = String.raw`[A-Za-z0-9０-９Ａ-Ｚａ-ｚ\-${HYPHENS}\p{Cf}]`;
const LAT_SOLID = String.raw`[A-Za-z0-9０-９Ａ-Ｚａ-ｚ\-${HYPHENS}]`;
/** A whole Latin run ending here (lookbehind) or starting here (lookahead), holding at least one character that has width. */
const LATIN_BEFORE = String.raw`(?<=(?<!${RUN})${LAT}*${LAT_SOLID}${LAT}*)`;
const LATIN_AFTER = String.raw`(?=${LAT}*${LAT_SOLID}${LAT}*(?!${RUN}))`;
const DOT_READS = new RegExp(String.raw`${LATIN_BEFORE}[${DOTS}]${LATIN_AFTER}`, "gu");
const HYPHEN_READS = new RegExp(String.raw`(?<=(?<!${RUN})${LAT}*)[${HYPHENS}](?=${LAT}*(?!${RUN}))`, "gu");
/** A run of characters with no width between two characters that let it be transparent (in the text with its look-alikes read). */
const TRANSPARENT = /(?<=[A-Za-z0-9._%+\-@]|[A-Za-z]')\p{Cf}+(?=[A-Za-z0-9._%+\-@]|'[A-Za-z])/gu;
const ALWAYS: Record<string, string> = { "＠": "@", "﹫": "@", "＿": "_", "＋": "+", "﹢": "+", "％": "%", "﹪": "%", "’": "'" };

/** The folded view, made with the regexes above: look-alikes read where the rules say, transparent runs left out. */
function referenceView(text: string): { text: string; at: number[] } {
  // Each look-alike is one code unit read as one, so `read` keeps the text's offsets.
  const read = text.replace(/[＠﹫＿＋﹢％﹪’]/g, (c) => ALWAYS[c]!).replace(DOT_READS, ".").replace(HYPHEN_READS, "-");
  const gone = new Uint8Array(text.length);
  for (const m of read.matchAll(TRANSPARENT)) gone.fill(1, m.index, m.index + m[0].length);
  let out = "";
  const at: number[] = [];
  for (let i = 0; i < text.length; i++) {
    if (gone[i]) continue;
    out += read[i];
    at.push(i);
  }
  return { text: out, at };
}
/** Spans overlapping, or starting together, merged, as the step merges them. */
function merged(all: Span[]): Span[] {
  const out: Array<[number, number]> = [];
  for (const [s, e] of [...all].sort((a, b) => a[0] - b[0] || b[1] - a[1])) {
    const last = out.at(-1);
    if (last && (s < last[1] || s === last[0])) last[1] = Math.max(last[1], e);
    else out.push([s, e]);
  }
  return out;
}
const raw = (text: string): Span[] => [...spans(OLD, text), ...spans(UNI, text), ...spans(MARKS, text)];
/** 854's step: its three scans, from their patterns. */
const reference854 = (text: string): Span[] => merged(raw(text));
/** 856's step: 854's three, and the same three with the apostrophe over the view, mapped back to the text. */
function reference856(text: string): Span[] {
  const view = referenceView(text);
  const folded = IN_VIEW.flatMap((re) => spans(re, view.text)).map(([s, e]) => [view.at[s]!, view.at[e - 1]! + 1] as const);
  return merged([...raw(text), ...folded]);
}
function hidden(length: number, list: Span[]): Uint8Array {
  const out = new Uint8Array(length);
  for (const [s, e] of list) out.fill(1, s, e);
  return out;
}

type Tally = { compared: number; with854: number; newlyHidden: number; failures: string[] };
const tally = (): Tally => ({ compared: 0, with854: 0, newlyHidden: 0, failures: [] });
function check(text: string, t: Tally): void {
  t.compared++;
  const fail = (why: string): void => {
    if (t.failures.length < 5) t.failures.push(`${why}: ${JSON.stringify(text)}`);
  };
  const now = spans(new ScrubEmailPattern(), text);
  if (JSON.stringify(now) !== JSON.stringify(reference856(text))) fail("not the reference");
  if (JSON.stringify([...scrubEmailSpans(text)]) !== JSON.stringify(now)) fail("scrubEmailSpans is not the pattern");
  for (let i = 1; i < now.length; i++) if (now[i]![0] < now[i - 1]![1]) fail("spans overlap");
  // A character with no width never starts or ends a span.
  for (const [s, e] of now) if (/^\p{Cf}/u.test(text.slice(s)) || /\p{Cf}$/u.test(text.slice(0, e))) fail("a span starts or ends with no width");
  // Mask against mask: nothing 854's step hid shows.
  const old = reference854(text);
  if (old.length) t.with854++;
  const was = hidden(text.length, old);
  const is = hidden(text.length, now);
  let more = false;
  for (let i = 0; i < text.length; i++) {
    if (was[i] && !is[i]) fail(`854 hid ${JSON.stringify(text[i])} at ${i}, now shown`);
    if (is[i] && !was[i]) more = true;
  }
  if (more) t.newlyHidden++;
  let rebuilt = "";
  let at = 0;
  for (const [s, e] of now) (rebuilt += text.slice(at, s) + "[[email]]"), (at = e);
  if (text.replace(new ScrubEmailPattern(), "[[email]]") !== rebuilt + text.slice(at)) fail("replace is not the spans");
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

const LOOKS = Object.keys(LOOK_ALIKES);
const ZERO = [...NO_WIDTH];
/**
 * ASCII, full-width, accented and non-Latin letters (Japanese, Chinese, Thai with its marks), a surrogate-pair
 * letter, a lone half, a combining mark, every look-alike, a sample of the characters with no width (pairs among
 * them), both apostrophes, the punctuation, space and newline, and pieces that make addresses.
 */
const PIECES = ["—", "–", "−", "‒", "a", "b", "Z", "0", "ｃ", "é", "λ", "ж", "中", "次", "の", "ภ", "่", "\u{1D49C}", "\uD835", "́", ...LOOKS, ...ZERO, "'", "’", ".", "-", "_", "%", "+", "@", " ", "\n", "a@b.c", "@b。c", "jo＠x", "o'b", "a‍b", "@x.c", "x@", "。", "@", "。com", "com。", "jo@x", "——"];
/** Each written so the deployed step leaves some or all of it in view, and hidden whole now (DECISIONS.md 857). */
const WHOLE = ["jo@example。com", "jo＠example.com", "j\u200Do@x.com", "jo@example.c\u00ADom", "jo@example\u200E.com", "jo@my‑company.com", "o'brien@x.com"];
/** The decision's short alphabet: a, é, ., @, a full-width @, an ideographic stop, a joiner, an apostrophe. */
const SHORT = ["a", "é", ".", "@", "＠", "。", "‍", "'"];

/** The texts the synthetic org's runs scrub, as 850's test collects them, and every string of the recording. */
async function syntheticTexts(): Promise<{ read: Set<string>; given: Set<string>; recorded: Set<string> }> {
  const read = new Set<string>();
  const given = new Set<string>();
  class Given extends RegExp {
    exec(input: string): RegExpExecArray | null {
      given.add(String(input));
      this.lastIndex = 0;
      return null;
    }
  }
  const exec = ScrubEmailPattern.prototype.exec;
  const scrubSteps = Pseudonymiser.prototype.scrubSteps;
  ScrubEmailPattern.prototype.exec = function (this: ScrubEmailPattern, input: string) {
    if (this.lastIndex === 0) read.add(String(input));
    return exec.call(this, input);
  };
  Pseudonymiser.prototype.scrubSteps = function (this: Pseudonymiser, joined?: boolean) {
    return [[new Given("(?!)", "g"), (m: string) => m] as const, ...scrubSteps.call(this, joined)];
  };
  try {
    await runFromRecording({ answers: loadAnswers(), modules: ALL_MODULES });
    await runHealthCheck({ provider: syntheticProvider, connectedUser: CONNECTED_USER, calibration: loadCalibration(), answers: loadAnswers(), modules: ALL_MODULES, outDir: tempDir(), now: new Date(AS_OF), transport: new Simulator({ records: buildScaleOrg(scaled(FIVE_HUNDRED_USERS, 0.005)), pageSize: 2000 }) });
  } finally {
    ScrubEmailPattern.prototype.exec = exec;
    Pseudonymiser.prototype.scrubSteps = scrubSteps;
  }
  const recorded = new Set<string>();
  const walk = (v: unknown): void => {
    if (typeof v === "string") recorded.add(v);
    else if (Array.isArray(v)) v.forEach(walk);
    else if (v && typeof v === "object") Object.values(v).forEach(walk);
  };
  walk(loadRecording());
  return { read, given, recorded };
}

/** Ordinary sentences with apostrophes, quotes, abbreviations and look-alike punctuation, and no address. */
const PROSE = [
  "it's 5 o'clock",
  "the client's site is down",
  "l'équipe a validé le devis",
  "rock 'n' roll",
  "e.g. Smith",
  "A.B. & Co.",
  "Don't send it until Monday.",
  "We'll check the owner's queue first.",
  "They've closed 40% of the cases.",
  "The users' profiles weren't changed.",
  "O'Brien's team owns the flow.",
  "I'd rather we didn't.",
  "It isn't the admin's fault.",
  "Ma'am, the report's ready.",
  "Y'all should see this.",
  "The '90s were a long time ago.",
  "He said 'fine' and left.",
  "‘Quoted’ words, and the company’s name.",
  "The company’s 2.0 release shipped.",
  "Rock’n’roll never dies.",
  "i.e. the U.K. and the U.S.A.",
  "St. John's Wood, Mr. O'Neil, Dr. D'Souza.",
  "vs. last year, approx. 3.5 times",
  "See p. 12, fig. 3.b, etc.",
  "Meet @ 5 o'clock",
  "Ping @jo on the channel.",
  "Price: 3 @ $4.00 each.",
  "rock 'n' roll @ the club.",
  "x @ y.z is not one",
  "jo [at] example [dot] com",
  "jo at example dot com",
  "C'est l'heure d'y aller.",
  "Qu'est-ce que c'est ?",
  "Aujourd'hui, l'admin n'a rien fait.",
  "J'ai vu l'équipe hier.",
  "S'il vous plaît, lisez l'aide.",
  "Jusqu'à demain, d'accord ?",
  "L’utilisateur n’a pas de rôle.",
  "Lorsqu'il l'a dit, c.-à-d. hier.",
  "M. Dupont et Mme. L'Hermite.",
  "Prends l'A.B.C. et l'O.N.U.",
  "« C'est fini », dit-elle.",
  "L'été, l'hiver ; l'automne.",
  "Il y a 3 000 comptes, soit 12,5 %.",
  "N'oublie pas l'e-mail d'hier.",
  "会議は3時です。よろしく。",
  "価格は１００％です。次へ。",
  "見積もり｡確認｡",
  "Ｈｅｌｌｏ．Ｗｏｒｌｄ",
  "Full－width and full＿width and one＋two",
  "a․b․c leaders",
  "Soft­hyphen­ated words.",
  "zero​width​space and word⁠joiner",
  "﻿Starts with a byte-order mark.",
  "Ã©tÃ© and other mojibake.",
  "Use the 'Owner' field, not 'Created By'.",
  "Joe's, Ann's and Bo's accounts.",
  "The rep's e-mail address is on file.",
  "Version 2.0.1, build 7.3",
  "a.b.c.d, x-y-z, foo_bar",
  "Total: 1,234.56; avg. 7.8",
  "15 o’clock isn’t a time.",
  "It’s the client’s site, and l’équipe’s too.",
  "small﹒stop and small﹫at alone",
  "full＠at with no dot after",
  "@＠﹫ and 。｡．",
  "Mr. Smith's 'thing' @ 3 p.m.",
];

describe("the scrub and the guard see through look-alikes (DECISIONS.md 856)", () => {
  test("the view is the one made here, and each view scan matches its own pattern over it exactly", () => {
    let compared = 0;
    let withHit = 0;
    const diffs: string[] = [];
    const modes = ["ascii", "unicode", "marks"] as const;
    const texts = function* (): Generator<string> {
      yield* exhaustive(SHORT, 5);
      yield* exhaustive(["a", "\u{1D49C}", "\ud835", "\udc00", "\u200B", "'", "@", "."], 5);
      yield* generated(PIECES, 1_000_000, 8561);
    };
    for (const text of texts()) {
      compared++;
      const ref = referenceView(text);
      const view = viewOf(text, true)!;
      if (view.text !== ref.text || JSON.stringify([...view.at]) !== JSON.stringify(ref.at)) diffs.push(`view: ${JSON.stringify(text)}`);
      // Each place in the text reads on from the view's first character at or after it.
      for (let i = 0; i <= text.length; i++) if (view.of[i] !== ref.at.findIndex((a) => a >= i) && !(view.of[i] === ref.at.length && ref.at.every((a) => a < i))) diffs.push(`of: ${JSON.stringify(text)}`);
      let any = false;
      modes.forEach((mode, k) => {
        const mine: Hit[] = [];
        for (let from = 0, hit; (hit = findInView(ref.text, from, mode)); from = hit[1]) mine.push([ref.text.slice(hit[0], hit[1]), hit[0]]);
        const theirs = hits(IN_VIEW[k]!, ref.text);
        if (theirs.length) any = true;
        if (JSON.stringify(mine) !== JSON.stringify(theirs)) diffs.push(`${mode}: ${JSON.stringify(text)}`);
      });
      if (any) withHit++;
      if (diffs.length > 5) break;
    }
    console.log(`856, view scans: ${compared} strings, ${withHit} with an address in the view, no difference`);
    assert.deepEqual(diffs.slice(0, 5), []);
    assert.ok(withHit > 100_000, `${withHit}`);
  });

  test("(a) coverage: every string to length 6 over a, é, ., @, ＠, 。, a joiner and an apostrophe (299,592)", () => {
    const t = tally();
    for (const text of exhaustive(SHORT, 6)) check(text, t);
    console.log(`856, exhaustive: ${t.compared} strings, ${t.with854} where 854 hid something, ${t.newlyHidden} where more is hidden; no failure`);
    assert.equal(t.compared, 299_592);
    assert.deepEqual(t.failures, []);
  });

  test("(a) coverage: 3,000,000 generated strings over every kind of character the decision names", () => {
    const t = tally();
    for (const text of generated(PIECES, 3_000_000, 856)) check(text, t);
    console.log(`856, generated: ${t.compared} strings, ${t.with854} where 854 hid something, ${t.newlyHidden} where more is hidden; no failure`);
    assert.deepEqual(t.failures, []);
    assert.ok(t.with854 > 200_000 && t.newlyHidden > 200_000, `${t.with854}, ${t.newlyHidden}`);
  });

  test("(b) on ASCII with the old punctuation and no apostrophe, the matches are 850's", () => {
    let compared = 0;
    let withHit = 0;
    const diffs: string[] = [];
    const alphabet = ["a", "b", "Z", "0", "9", "-", "_", "%", "+", ".", "@", " ", ",", "(", '"', "\n", "ab", "x.y", "a@b", "@b.c", "a@b.c", "..", "--"];
    for (const text of [...exhaustive(["a", ".", "-", "_", "@", "0"], 7), ...generated(alphabet, 500_000, 8562)]) {
      compared++;
      const old = hits(OLD, text);
      if (old.length) withHit++;
      if (JSON.stringify(hits(new ScrubEmailPattern(), text)) !== JSON.stringify(old) && diffs.length < 5) diffs.push(JSON.stringify(text));
    }
    console.log(`856, ASCII: ${compared} strings, ${withHit} with an address, identical to 850`);
    assert.deepEqual(diffs, []);
    assert.ok(withHit > 100_000);
  });

  test("(b) on ASCII with an apostrophe, the only change is a local part read on through an apostrophe between two letters", () => {
    const APOS = new RegExp(VIEW_SOURCES.ascii, "g");
    let compared = 0;
    let changed = 0;
    const failures: string[] = [];
    const alphabet = ["a", "b", "Z", "0", "-", "_", "%", "+", ".", "@", " ", "'", "'", "a'b", "o'b@x.c", "'a@b.c", "a@b.c'", "a@b.c'd@e.f"];
    for (const text of [...exhaustive(["a", ".", "@", "'", "0"], 7), ...generated(alphabet, 500_000, 8563)]) {
      if (!text.includes("'")) continue;
      compared++;
      const now = spans(new ScrubEmailPattern(), text);
      // Exactly 850's matches and the ASCII pattern with the apostrophe, merged.
      if (JSON.stringify(now) !== JSON.stringify(merged([...spans(OLD, text), ...spans(APOS, text)])) && failures.length < 5) failures.push(`not 850 and the apostrophe: ${JSON.stringify(text)}`);
      const was = hidden(text.length, spans(OLD, text));
      let more = false;
      for (const [start, end] of now) {
        const at = text.indexOf("@", start);
        for (let i = start; i < end; i++) {
          if (was[i]) continue;
          more = true;
          // A newly hidden character is in a local part, at or before an apostrophe in it.
          if (!(at < end && i < at && text.slice(i, at).includes("'")) && failures.length < 5) failures.push(`newly hidden ${JSON.stringify(text[i])} at ${i} with no apostrophe after it: ${JSON.stringify(text)}`);
        }
      }
      if (more) changed++;
    }
    console.log(`856, ASCII with an apostrophe: ${compared} strings, ${changed} where more is hidden, each through an apostrophe`);
    assert.deepEqual(failures, []);
    assert.ok(changed > 10_000, `${changed}`);
    const scrub = (text: string): string => text.replace(new ScrubEmailPattern(), "[[email]]");
    assert.equal("o'brien@x.com".replace(OLD, "[[email]]"), "o'[[email]]");
    assert.equal(scrub("o'brien@x.com"), "[[email]]");
    // An apostrophe after one address's domain and before the next local part is read with the second.
    assert.equal(scrub("a@b.c'd@e.f"), "[[email]][[email]]");
    // An apostrophe that is not between two letters changes nothing.
    for (const text of ["'jane@example.com'", "it's jo@x.com", "o' brien@x.com", "o'@x.com", "0'b@x.com"]) assert.equal(scrub(text), text.replace(OLD, "[[email]]"), text);
  });

  test("(c) over-hiding: every text the synthetic runs scrub, and every recorded string, matches as 854's step", async () => {
    const { read, given, recorded } = await syntheticTexts();
    const all = new Set([...read, ...given, ...recorded]);
    const withLook = [...all].filter((t) => /['’]/.test(t) || [...t].some((c) => c in LOOK_ALIKES || NO_WIDTH.has(c))).length;
    console.log(`856, synthetic: the step read ${read.size} texts, the scrub was given ${given.size}, the recording holds ${recorded.size} strings; ${all.size} distinct, ${withLook} with an apostrophe, a look-alike or no width`);
    assert.ok(read.size > 1000 && recorded.size > 300);
    const differs = [...all].filter((t) => JSON.stringify(hits(new ScrubEmailPattern(), t)) !== JSON.stringify(asHits(t, reference854(t))));
    assert.deepEqual(differs.slice(0, 5), []);
  });

  test("(c) over-hiding: ordinary sentences with apostrophes, quotes and abbreviations hide nothing", () => {
    assert.ok(PROSE.length >= 60, `${PROSE.length}`);
    const p = new Pseudonymiser();
    for (const text of PROSE) {
      assert.deepEqual(hits(new ScrubEmailPattern(), text), [], text);
      assert.equal(p.scrub(text), text, text);
    }
  });

  test("(d) what is newly hidden, one example of each kind", () => {
    const scrub = (text: string): string => text.replace(new ScrubEmailPattern(), "[[email]]");
    const KINDS: Array<[string, string, string]> = [
      ["an ideographic full stop for the dot", "jo@example。com", "[[email]]"],
      ["a half-width ideographic full stop", "jo@example｡com", "[[email]]"],
      ["a full-width at sign", "jo＠example.com", "[[email]]"],
      ["a small at sign", "jo﹫example.com", "[[email]]"],
      ["a full-width dot", "jo@example．com", "[[email]]"],
      ["a small dot", "jo@example﹒com", "[[email]]"],
      ["a one-dot leader", "jo@example․com", "[[email]]"],
      ["all full width", "ｊｏ＠ｅｘ．ｃｏｍ", "[[email]]"],
      ["a joiner inside the local part", "j‍o@x.com", "[[email]]"],
      ["a zero-width space before the at sign", "write to jo​@x.com now", "write to [[email]] now"],
      ["a non-joiner before the dot", "jo@example‌.com", "[[email]]"],
      ["a word joiner", "jo⁠@x.com", "[[email]]"],
      ["a byte-order mark", "j﻿o@x.com", "[[email]]"],
      ["a soft hyphen in the top-level domain", "jo@example.c­om", "[[email]]"],
      ["a left-to-right mark before the dot", "jo@example‎.com", "[[email]]"],
      ["a tag character (a pair) inside the local part", "j\u{E0041}o@x.com", "[[email]]"],
      ["a non-breaking hyphen in the domain", "jo@my‑company.com", "[[email]]"],
      ["a hyphen in the domain", "jo@my‐company.com", "[[email]]"],
      ["a full-width hyphen in the local part", "j－o@example.com", "[[email]]"],
      ["a full-width underscore", "j＿o@example.com", "[[email]]"],
      ["a full-width plus", "j＋o@example.com", "[[email]]"],
      ["a full-width percent", "j％o@example.com", "[[email]]"],
      ["an apostrophe in the local part", "o'brien@x.com", "[[email]]"],
      ["a typographic apostrophe", "o’brien@x.com", "[[email]]"],
    ];
    for (const [kind, text, expected] of KINDS) {
      assert.notEqual(text.replace(OLD, "[[email]]"), expected, kind);
      let was = "";
      let at = 0;
      for (const [s0, e0] of reference854(text)) (was += text.slice(at, s0) + "[[email]]"), (at = e0);
      assert.notEqual(was + text.slice(at), expected, `854 already: ${kind}`);
      assert.equal(scrub(text), expected, kind);
    }
    // A character with no width stays in view outside an address, and never joins what isn't an address without it.
    assert.equal(scrub("​jo@x.com​"), "​[[email]]​");
    assert.equal(scrub("jo​​"), "jo​​");
    assert.equal(scrub("​@x.com"), "​@x.com");
    assert.equal(scrub("jo@​"), "jo@​");
    // Left alone, on purpose: they are words or ordinary punctuation.
    for (const text of ["jo[at]example.com", "jo @ example.com", "jo@example·com", "jo@example⸱com"]) assert.equal(scrub(text), text, text);
  });

  test("(e) the guard reports every address it reported, and every form the scrub now hides", () => {
    const p = new Pseudonymiser();
    const flags = (text: string): boolean => findNames(text, p).some((l) => l.what === "email");
    /** The guard's address test before 856: the folded text, tokens blanked, read in any letters. */
    const before = (text: string): boolean => !!findUnicodeEmail(fold(text).text.replace(/\[\[[a-z]+\]\]/g, (t) => " ".repeat(t.length)), 0);
    let compared = 0;
    let flaggedBefore = 0;
    let flaggedNow = 0;
    const failures: string[] = [];
    const texts = function* (): Generator<string> {
      yield* exhaustive(SHORT, 6);
      yield* generated([...PIECES, "[[email]]"], 2_000_000, 8564);
    };
    for (const text of texts()) {
      compared++;
      const was = before(text);
      const now = flags(text);
      if (was) flaggedBefore++;
      if (now) flaggedNow++;
      if (was && !now && failures.length < 5) failures.push(`no longer reported: ${JSON.stringify(text)}`);
      // Whatever the scrub's step hides (tokens blanked, as the guard reads), the guard reports.
      if (!now && !scrubEmailSpans(text.replace(/\[\[[a-z]+\]\]/g, (t) => " ".repeat(t.length))).next().done && failures.length < 5) failures.push(`hidden by the scrub, passed by the guard: ${JSON.stringify(text)}`);
    }
    console.log(`856, guard: ${compared} strings, reported before ${flaggedBefore}, now ${flaggedNow}; none less`);
    assert.deepEqual(failures, []);
    assert.ok(flaggedNow > flaggedBefore && flaggedBefore > 200_000);
    for (const text of [...WHOLE, "jo@example｡com", "jo﹫example.com", "jo@example．com", "jo@example﹒com", "jo@example․com", "jo​@x.com", "j－o@x.com", "j＿o@x.com", "j＋o@x.com", "o’brien@x.com", "word​jo@x.com", "foo‌@bar.com", "jo@my‐company.com", "j\u{E0041}o@x.com"]) assert.ok(flags(text), text);
    // The two that neither caught before 856.
    assert.equal(before("jo@example。com"), false);
    assert.equal(before("jo@example｡com"), false);
  });

  test("the scrub's regex calls, on text the step reads through look-alikes, are a built-in regex's of its spans", () => {
    const s = "x jo＠ex。com y o'brien@x.com z j‍o@x.c­o w";
    const found = [...s.matchAll(new ScrubEmailPattern())].map((m) => m[0]);
    assert.deepEqual(found, ["jo＠ex。com", "o'brien@x.com", "j‍o@x.c­o"]);
    const ref = new RegExp(found.map((f) => f.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("|"), "gu");
    const forms: Array<[string, (r: RegExp) => unknown]> = [
      ["replace fn args", (r) => { const out: unknown[] = []; s.replace(r, (...x) => (out.push(x), "")); return out; }],
      ["replaceAll", (r) => s.replaceAll(r, "[[email]]")],
      ["replace $&", (r) => s.replace(r, "<$&>")],
      ["match g", (r) => s.match(r)],
      ["search", (r) => [s.search(r), r.lastIndex]],
      ["split", (r) => s.split(r)],
      ["exec ok lastIndex", (r) => { const m = r.exec(s); return [m && [...m], m?.index, r.lastIndex]; }],
      ["test loop", (r) => [r.test(s), r.lastIndex, r.test(s), r.lastIndex, r.test(s), r.lastIndex, r.test(s)]],
      ["leftover lastIndex then matchAll", (r) => { r.test(s); return [...s.matchAll(r)].map((m) => m.index); }],
      ["matchAll", (r) => [...s.matchAll(r)].map((m) => [m[0], m.index])],
    ];
    for (const [name, form] of forms) assert.deepEqual(form(new ScrubEmailPattern()), form(new RegExp(ref.source, "gu")), name);
    for (let at = 0; at <= s.length; at++) {
      const mine = new ScrubEmailPattern(MARKS_EMAIL_SOURCE, "uy");
      mine.lastIndex = at;
      // Sticky: the step's first span read from there, only if it starts there.
      const first = [...scrubEmailSpans(s, at)][0];
      const expected = first && first[0] === at ? [s.slice(first[0], first[1]), first[1]] : [undefined, 0];
      assert.deepEqual([mine.exec(s)?.[0], mine.lastIndex], expected, `sticky at ${at}`);
    }
  });

  test("marks are carried through a span the view finds, and the unmarked text is plain scrub's", () => {
    const p = new Pseudonymiser();
    p.label("user", "005000000000001AAA", "Alex Morgan", ["alex.morgan@example.com"]);
    const text = "Owner jo＠ex。com and o'brien@x.com, j‍o@x.com end";
    const texts: Marked[] = [
      { text, spans: [{ start: 0, end: 9 }] },
      { text, spans: [{ start: 8, end: 12 }, { start: 22, end: 30 }] },
      { text, spans: [{ start: 6, end: 48 }] },
      { text, spans: null },
    ];
    for (const m of texts) {
      const found = [...m.text.matchAll(new ScrubEmailPattern())].map((h) => h[0].replace(/[.*+?^${}()|[\]\\]/g, "\\$&"));
      const ref = new RegExp(found.join("|"), "gu");
      assert.deepEqual(replaceMarked(m, new ScrubEmailPattern(), () => "[[email]]", true, true), replaceMarked(m, ref, () => "[[email]]", true, true));
      const out = scrubMarked(m, p);
      assert.equal(out.text, p.scrub(m.text));
      assert.ok(!/[@＠]/.test(out.text), out.text);
    }
  });

  test("857: a full stop after an address is a full stop, and prose joined by zero-width spaces is not joined to an address", () => {
    const mask = (text: string, list: Iterable<Span>): string => [...hidden(text.length, [...list])].join("");
    // The reviewer's twelve Japanese and Chinese sentences: each hides what the deployed step hid, the one
    // admitted case aside.
    const SENTENCES = [
      "連絡先は jo@example.com。次の会議は月曜です。",
      "連絡先はjo@example.com。次の会議は月曜です。",
      "担当者のメールアドレスはtanaka@example.co.jp。よろしくお願いします。",
      "請聯繫 wang@example.cn。我們明天見。",
      "请发送邮件至support@example.com。谢谢",
      "メールはyamada@corp.example.jpまで。返信は不要です。",
      "管理者:admin@example.com。権限を確認してください。設定は後日。",
      "サポート：help@example.jp。営業時間は9時から。",
      "邮箱是li@example.com。电话是123。",
      "送信元は noreply@example.com 。件名は請求書。",
      "宛先 a@b.com。cc は c@d.com。以上",
      "ユーザー名はjo@example.com。パスワードは別途。",
    ];
    // Its Thai, Khmer and Japanese text joined by zero-width spaces, and more of the same kind.
    const JOINED = [
      "ติดต่อ​ได้ที่​jo@example.com​ครับ",
      "ឈ្មោះ​របស់​ខ្ញុំ​jo@example.com",
      "これは​とても​長い​文章​です​jo@example.com",
      "会議は月曜です。jo@example.com",
      "请联系wang@example.cn——我们明天见",
      "我们——wang@example.cn",
      "連絡先はjo@example.com‎。次の会議",
      "jo@example.com​。​次の文",
      "jo@example．次の文です．",
      "ภาษาไทย​jo@example.com​ภาษาไทย",
    ];
    for (const text of [...SENTENCES, ...JOINED]) {
      const was = mask(text, reference854(text));
      const now = mask(text, scrubEmailSpans(text));
      if (text === "宛先 a@b.com。cc は c@d.com。以上") assert.equal(text.replace(new ScrubEmailPattern(), "[[email]]"), "宛先 [[email]] は [[email]]。以上");
      else assert.equal(now, was, text);
    }
    // The hundred-sentence chain hides the address's 14 characters, not 319.
    const chain = "jo@example.com。" + "次の文".repeat(100) + "。終わり";
    assert.equal(chain.length, 319);
    assert.deepEqual([...scrubEmailSpans(chain)], [[0, 14]]);
    // Two hundred words joined by zero-width spaces: the address and the one word glued to it, as the deployed
    // any-letters scan reads a word glued to a plain address; nothing after it.
    const words = Array.from({ length: 200 }, (_, i) => "単語" + i).join("​") + "​jo@example.com";
    assert.deepEqual([...scrubEmailSpans(words)].map(([s, e]) => words.slice(s, e)), ["単語199​jo@example.com"]);
    // Hidden whole, where the deployed step left some or all of each in view.
    for (const text of WHOLE) {
      assert.deepEqual([...scrubEmailSpans(text)], [[0, text.length]], text);
      assert.notDeepEqual(reference854(text), [[0, text.length]], text);
    }
    // Admitted (857, 859): another script's last label after an ideographic full stop is not read into the
    // address, and the guard reads that stop as the scrub does, so neither reports it, as before 856;
    // "cc" after "a@b.com。" is read as a label.
    const scrub = (text: string): string => text.replace(new ScrubEmailPattern(), "[[email]]");
    assert.equal(scrub("jo@example。日本"), "jo@example。日本");
    assert.ok(!findNames("jo@example。日本", new Pseudonymiser()).some((l) => l.what === "email"));
    assert.equal(scrub("a@b.com。cc は"), "[[email]] は");
    // 858: the long dashes are punctuation, never a hyphen: each hides what the deployed step hides.
    for (const text of ["Email jo@x.com—then call.", "jo@x.com – see below", "pages 3–5, jo@x.com", "jo@my–company.com", "j−o@example.com", "a‒b@x.com"]) assert.equal(mask(text, scrubEmailSpans(text)), mask(text, reference854(text)), text);
    assert.equal(scrub("Email jo@x.com—then call."), "Email [[email]]—then call.");
    for (const text of ["jo@my‑company.com", "jo@my‐company.com"]) assert.equal(scrub(text), "[[email]]", text);
    // A character with no width next to anything but an address's own characters is not transparent.
    for (const text of ["jo@x.com​次", "次​jo@x.com", "jo@x.com​ ", "é​jo@x.com", "jo@x.c​é", "ภ'​jo@x.com"]) assert.equal(mask(text, scrubEmailSpans(text)), mask(text, reference854(text)), text);
  });

  test("859: the guard reads an ideographic full stop as the scrub does, so prose with an at sign passes", () => {
    const p = new Pseudonymiser();
    const flags = (text: string): boolean => findNames(text, p).some((l) => l.what === "email");
    const hides = (text: string): boolean => !scrubEmailSpans(text).next().done;
    // Japanese and Chinese sentences that use "@" for a place or a person: the deployed guard passed them, and so
    // does this one; the scrub hides nothing in them.
    for (const text of ["場所@東京。次回は大阪で開催します。", "担当@田中。よろしくお願いします。", "会議室@本社。明日10時から。", "价格@100元。请确认。", "参加者：山田@営業部。佐藤@開発部。", "集合@渋谷駅。", "备注@张经理。", "メンション@全員。"]) {
      assert.equal(flags(text), false, text);
      assert.equal(hides(text), false, text);
      assert.equal(text.replace(new ScrubEmailPattern(), "[[email]]"), text, text);
    }
    // Addresses through look-alikes: the guard reports each, and the scrub hides each whole.
    for (const text of ["jo@example。com", "jo＠example.com", "ｊｏ＠ｅｘ．ｃｏｍ", "j‍o@x.com", "jo@my‑company.com", "o'brien@x.com"]) {
      assert.ok(flags(text), text);
      assert.deepEqual([...scrubEmailSpans(text)], [[0, text.length]], text);
    }
    // Admitted (859): neither reports it, as before 856.
    assert.equal(flags("jo@example。日本"), false);
    assert.equal(hides("jo@example。日本"), false);
  });

  test("857: 2,000,000 strings of Japanese, Chinese and Thai with ideographic full stops, zero-width spaces and addresses", () => {
    const ALPHABET = ["次", "の", "文", "会", "議", "我", "们", "ภ", "า", "ษ", "่", "ไ", "。", "。", "​", "​", " ", "、", "jo@example.com", "a@b.c", "jo", "com", "x", "@", ".", "-", "1"];
    const nonAscii = /[^\x00-\x7f]/;
    let compared = 0;
    let changed = 0;
    let local = 0;
    let domain = 0;
    let past = 0;
    const examples: string[] = [];
    const failures: string[] = [];
    for (const text of generated(ALPHABET, 2_000_000, 8571, 14)) {
      compared++;
      const old = reference854(text);
      const now = [...scrubEmailSpans(text)];
      const was = hidden(text.length, old);
      const is = hidden(text.length, now);
      let more = false;
      for (const [s, e] of now) {
        for (let i = s; i < e; i++) {
          if (was[i] || !is[i]) continue;
          more = true;
          if (!nonAscii.test(text[i]!) || !/\p{L}|\p{M}/u.test(text[i]!)) continue;
          // A non-ASCII letter newly hidden: on which side of the span's at sign, and what joins its word to the
          // address. The decision ends a full stop or a zero-width space doing that; what remains is a word glued
          // straight to an English letter, digit, hyphen or dot of the address, which the deployed any-letters
          // scan reads into a plain address too.
          const at = text.indexOf("@", s);
          const before = at === -1 || at >= e || i < at;
          if (before) local++;
          else domain++;
          let j = i;
          const word = /[\p{L}\p{M}]/u;
          if (before) while (j + 1 < e && nonAscii.test(text[j + 1]!) && word.test(text[j + 1]!)) j++;
          else while (j - 1 >= s && nonAscii.test(text[j - 1]!) && word.test(text[j - 1]!)) j--;
          const joiner = text[before ? j + 1 : j - 1] ?? "";
          if (/[。​]/.test(joiner)) {
            past++;
            if (failures.length < 5) failures.push(`${JSON.stringify(text[i])} at ${i} joined across a full stop or a zero-width space: ${JSON.stringify(text)}`);
          }
          if (examples.length < 3 && !examples.includes(text)) examples.push(text);
        }
      }
      if (more) changed++;
      for (let i = 0; i < text.length; i++) if (was[i] && !is[i] && failures.length < 5) failures.push(`854 hid ${i}, now shown: ${JSON.stringify(text)}`);
    }
    console.log(`857, CJK and Thai: ${compared} strings, ${changed} where more is hidden; non-ASCII letters newly hidden: ${local} before an at sign (a word glued to a local part), ${domain} after one, ${past} joined across a full stop or a zero-width space; e.g. ${examples.map((e) => JSON.stringify(e)).join(", ")}`);
    assert.deepEqual(failures, []);
    assert.equal(past, 0);
  });

  test("857: the shortcut's list covers everything the view reads differently", () => {
    // Every code point, beside an address's characters: where the shortcut says the text needs no view, a view
    // made anyway is the text itself, unit for unit.
    const missed: string[] = [];
    for (let cp = 0x80; cp <= 0x10ffff; cp++) {
      if (cp >= 0xd800 && cp <= 0xdfff) continue;
      const c = String.fromCodePoint(cp);
      for (const text of [`a${c}b@x.com`, `jo@x${c}com`, `${c}`]) {
        if (viewOf(text)) continue;
        const forced = viewOf(text, true)!;
        if ((forced.text !== text || forced.at.length !== text.length) && missed.length < 5) missed.push(`U+${cp.toString(16)}`);
      }
    }
    assert.deepEqual(missed, []);
    // And 1,000,000 generated strings the shortcut passes: a forced view finds exactly what the three scans find.
    const ALPHABET = ["a", "b", "0", "é", "次", "ภ", "่", "\u{1D49C}", "\uD835", "\uDC00", "́", "͏", ".", "-", "_", "%", "+", "@", " ", "·", "、", "―", "x", "[at]", "a@b.c", "x@", "c"];
    let passed = 0;
    let withHit = 0;
    const diffs: string[] = [];
    for (const text of generated(ALPHABET, 1_000_000, 8572)) {
      if (viewOf(text)) continue;
      passed++;
      const forced = viewOf(text, true)!;
      const old = reference854(text);
      if (old.length) withHit++;
      const inView = IN_VIEW.flatMap((re) => spans(re, forced.text));
      if ((forced.text !== text || JSON.stringify(merged([...raw(text), ...inView])) !== JSON.stringify(old)) && diffs.length < 5) diffs.push(JSON.stringify(text));
    }
    console.log(`857, shortcut: ${passed} strings with no character the view reads, ${withHit} with an address; a forced view finds nothing more`);
    assert.deepEqual(diffs, []);
    assert.ok(passed > 300_000 && withHit > 50_000, `${passed}, ${withHit}`);
  });

  test("the worst cases at 1,000,000 characters take a moment, not seconds", () => {
    const step = new Pseudonymiser().scrubSteps().find(([re]) => re instanceof ScrubEmailPattern)![0];
    const p = new Pseudonymiser();
    p.label("user", "005000000000001AAA", "Alex Morgan");
    const UNITS = ["​", "a​", "‍­", "a​@", "​a@b.c", "。", "a。", "a@b。", "@b。", "．", "＠", "a＠", "a＠b．", "a'", "a'b", "'", "’a", "o'brien@", "a'b@c。", "a'b@c.d ", "－", "j＿", "\uD835​", "_", "a@", "é@b.c ",
      // 857: only characters with no width (pairs among them), long Japanese with full stops and addresses, dashes, Thai joined by zero-width spaces.
      "​‎­⁦\u{E0041}", "‎", "次の文です。", "連絡先はjo@example.com。次の会議は月曜です。", "jo@a。b。", "a—", "cn——我们", "ภาษา​", "a​@b。c ", "ｊｏ＠ｅｘ．ｃｏｍ "];
    const times: string[] = [];
    for (const unit of UNITS) {
      const text = fill(unit);
      const start = performance.now();
      text.replace(step, () => "[[email]]");
      const replaceMs = performance.now() - start;
      const splitStart = performance.now();
      text.split(new ScrubEmailPattern());
      const splitMs = performance.now() - splitStart;
      const guardStart = performance.now();
      findNames(text, p);
      const guardMs = performance.now() - guardStart;
      times.push(`${JSON.stringify(unit)} x 1,000,000: replace ${replaceMs.toFixed(1)} ms, split ${splitMs.toFixed(1)} ms, guard ${guardMs.toFixed(1)} ms`);
      assert.ok(replaceMs < 1000 && splitMs < 1000 && guardMs < 1000, `${unit}: ${replaceMs.toFixed(0)} / ${splitMs.toFixed(0)} / ${guardMs.toFixed(0)} ms`);
    }
    console.log(times.join("\n"));
  });
});
