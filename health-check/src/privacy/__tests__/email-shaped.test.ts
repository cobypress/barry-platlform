import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { EMAIL_SOURCE, EmailPattern, findUnicodeEmail, UNICODE_EMAIL_SOURCE } from "../email.ts";
import { findNames } from "../names.ts";
import { Pseudonymiser } from "../pseudonymiser.ts";
import { indexReferences, type ReferenceIndex } from "../../extract/metadata-parse.ts";

// Every email-shaped pattern in the engine is scanned in linear time and matches
// exactly what it matched before (DECISIONS.md 852). Each old pattern is kept
// here, run by the backtracking engine, as the reference.

type Hit = readonly [string, number];
const hits = (re: RegExp, text: string): Hit[] => [...text.matchAll(re)].map((m) => [m[0], m.index] as const);

/** A fixed-seed generator, so a failure is the same failure on every machine. */
export function seeded(seed: number): () => number {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
/** `count` strings of up to `max` pieces from `alphabet`. */
export function* generated(alphabet: string[], count: number, seed: number, max = 16): Generator<string> {
  const random = seeded(seed);
  for (let n = 0; n < count; n++) {
    const length = Math.floor(random() * (max + 1));
    let text = "";
    for (let i = 0; i < length; i++) text += alphabet[Math.floor(random() * alphabet.length)];
    yield text;
  }
}
/** Every string of length 1 to `max` over `alphabet`. */
export function* exhaustive(alphabet: string[], max: number, prefix = ""): Generator<string> {
  if (prefix) yield prefix;
  if (prefix.length >= max) return;
  for (const c of alphabet) yield* exhaustive(alphabet, max, prefix + c);
}
/** The worst case for a unit, at 1,000,000 characters. */
export const fill = (unit: string, n = 1_000_000): string => unit.repeat(Math.ceil(n / unit.length)).slice(0, n);
/** Milliseconds `run` takes. */
export function time(run: () => unknown): number {
  const start = performance.now();
  run();
  return performance.now() - start;
}

/** Every string in every JSON fixture: the recorded synthetic org and the golden cases. */
function fixtureStrings(): Set<string> {
  const out = new Set<string>();
  const walk = (v: unknown): void => {
    if (typeof v === "string") out.add(v);
    else if (Array.isArray(v)) v.forEach(walk);
    else if (v && typeof v === "object") Object.values(v).forEach(walk);
  };
  const visit = (dir: string): void => {
    for (const name of readdirSync(dir)) {
      const path = `${dir}/${name}`;
      if (statSync(path).isDirectory()) visit(path);
      else if (name.endsWith(".json")) walk(JSON.parse(readFileSync(path, "utf8")));
    }
  };
  visit(fileURLToPath(new URL("../../../fixtures", import.meta.url)));
  return out;
}

describe("the metadata reader's address pattern (DECISIONS.md 852, part 2)", () => {
  const OLD = new RegExp(EMAIL_SOURCE, "g");
  test("it is the scrub's scanner, which matches the old pattern exactly (850's proof), on every fixture string too", () => {
    const strings = fixtureStrings();
    let withAddress = 0;
    for (const text of strings) {
      const old = text.match(OLD);
      if (old) withAddress++;
      assert.deepEqual(text.match(new EmailPattern()), old, JSON.stringify(text).slice(0, 200));
    }
    console.log(`fixtures: ${strings.size} strings, ${withAddress} with an address, no difference`);
    assert.ok(withAddress > 0);
  });

  test("indexReferences indexes the same users from a text as before", () => {
    const old = (text: string): string[] => [...new Set([...(text.match(/\b005[A-Za-z0-9]{12}(?:[A-Za-z0-9]{3})?\b/g) ?? []), ...(text.match(OLD) ?? [])].map((v) => (/^005/.test(v) ? v.slice(0, 15) : v.toLowerCase())))].sort();
    for (const text of ["Owner jane.doe@Example.com and 005000000000001AAA", "a@b.c_x@d.e", "no address", "JO@EXAMPLE.COM, jo@example.com"]) {
      const index: ReferenceIndex = { users: {}, fields: {} } as ReferenceIndex;
      indexReferences(index, text, "p");
      assert.deepEqual(Object.keys(index.users).sort(), old(text));
    }
  });

  test("a long run in raw metadata takes a moment, not seconds", () => {
    for (const unit of ["_", ".", "a", "a@", "a.b", "a@b."]) {
      const text = fill(unit);
      const index = { users: {}, fields: {} } as ReferenceIndex;
      const ms = time(() => indexReferences(index, text, "p"));
      console.log(`indexReferences ${JSON.stringify(unit)} x 1,000,000: ${ms.toFixed(1)} ms`);
      assert.ok(ms < 1000, `${unit}: ${ms.toFixed(0)} ms`);
    }
  });
});

/** Every match of the Unicode scan from the start, as matchAll would give it. */
export function unicodeHits(text: string): Hit[] {
  const out: Hit[] = [];
  for (let from = 0, hit; (hit = findUnicodeEmail(text, from)); from = hit[1]) out.push([text.slice(hit[0], hit[1]), hit[0]]);
  return out;
}
/** Text in letters the pattern reads beyond A to Z: accented, Greek, a surrogate-pair letter, other scripts' digits; and what it doesn't: a combining mark, a lone surrogate. */
export const UNICODE_PIECES = ["a", "Z", "0", "é", "ö", "λ", "\u{1D49C}", "\u0663", "\u2167", "\u0301", "\ud800", "\udc00", ".", "-", "_", "%", "+", "@", " ", ",", "a@b.c", "@b.c", "é@x.é", ".."];

describe("the names guard's address pattern (DECISIONS.md 852, part 3)", () => {
  const OLD = new RegExp(UNICODE_EMAIL_SOURCE, "gu");
  const differences = (texts: Iterable<string>): { compared: number; withHit: number; diffs: string[] } => {
    let compared = 0;
    let withHit = 0;
    const diffs: string[] = [];
    for (const text of texts) {
      compared++;
      const old = hits(OLD, text);
      if (old.length) withHit++;
      // Every match and offset, which is more than the guard's yes or no needs.
      if (JSON.stringify(unicodeHits(text)) !== JSON.stringify(old) && diffs.length < 5) diffs.push(text);
    }
    return { compared, withHit, diffs };
  };

  test("the hand cases match as before", () => {
    const CASES: Array<[string, string[]]> = [
      ["jé@x.com", ["jé@x.com"]],
      ["jö.smith@exämple.com", ["jö.smith@exämple.com"]],
      ["\u{1D49C}@\u{1D49C}.\u{1D49C}", ["\u{1D49C}@\u{1D49C}.\u{1D49C}"]],
      // A combining mark isn't a letter to this pattern, as before.
      ["e\u0301@x.com", []],
      ["\ud800a@b.c", ["a@b.c"]],
      ["a@b.c\ud800", ["a@b.c"]],
      ["\u0663@\u0663.\u0663", ["\u0663@\u0663.\u0663"]],
      ["é@b.c_x@d.e", ["é@b.c", "_x@d.e"]],
      ["a@b", []],
      ["a@b.", []],
      ["a@b..c", []],
      ["", []],
    ];
    for (const [text, expected] of CASES) {
      assert.deepEqual(hits(OLD, text).map(([m]) => m), expected, `the reference on ${JSON.stringify(text)}`);
      assert.deepEqual(unicodeHits(text), hits(OLD, text), JSON.stringify(text));
    }
  });

  test("every string to length 7 over a, é, ., -, _, @ and a space, and to 4 over the wider pieces, matches as before", () => {
    const short = differences(exhaustive(["a", "é", ".", "-", "_", "@", " "], 7));
    const wide = differences(exhaustive(["a", "\u{1D49C}", "\u0663", "\u0301", "\ud800", ".", "-", "@", " "], 4));
    console.log(`names guard, exhaustive: ${short.compared} + ${wide.compared} strings, ${short.withHit + wide.withHit} with an address, no difference`);
    assert.deepEqual([...short.diffs, ...wide.diffs], []);
  });

  test("1,000,000 generated strings match as before", () => {
    const { compared, withHit, diffs } = differences(generated(UNICODE_PIECES, 1_000_000, 852));
    console.log(`names guard, generated: ${compared} strings, ${withHit} with an address, no difference`);
    assert.deepEqual(diffs, []);
    assert.ok(withHit > 200_000, `only ${withHit} held an address`);
  });

  test("findNames still reports an address, and the long runs take a moment", () => {
    const p = new Pseudonymiser();
    assert.deepEqual(findNames("write to jö.smith@exämple.com", p).filter((l) => l.what === "email"), [{ token: "[[email]]", what: "email" }]);
    assert.deepEqual(findNames("nothing here, a@b", p).filter((l) => l.what === "email"), []);
    for (const unit of ["_", ".", "a", "é", "\u{1D49C}", "a@", "a.b", "a@b.", "é@", "@é."]) {
      const text = fill(unit);
      const ms = time(() => findUnicodeEmail(text, 0));
      console.log(`names guard ${JSON.stringify(unit)} x 1,000,000: ${ms.toFixed(1)} ms`);
      assert.ok(ms < 1000, `${unit}: ${ms.toFixed(0)} ms`);
    }
  });
});
