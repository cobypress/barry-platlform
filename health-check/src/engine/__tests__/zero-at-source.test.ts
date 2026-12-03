import { test } from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { belowMinimum, belowNeeded, onlyCount, plural } from "../rule.ts";
import { org, orgWordsOf, said, withOrgWords, type Said } from "../org-words.ts";
import { notMeasurableKind } from "../not-measurable.ts";
import { rewordText } from "../automatic-words.ts";
import { THIN_REASON } from "../../domains/scoring.ts";
import { plainWords } from "../../render/format.ts";
import * as probability from "../../digest/probability.ts";
import * as paths from "../../digest/paths.ts";

// A count of nothing worded at the source (DECISIONS.md 879). Every template
// that wrote "N <things> is below the calibrated minimum of M", and the five
// "Only N <things> ..." ones, now go through belowMinimum, belowNeeded or
// onlyCount. From 1 up each gives the bytes, and the marks, the template wrote
// before; at 0 it gives the sentence below, read the same way by everything
// that reads the words: its kind, scoring's thin reason, the automatic run's
// "our minimum", the probability and paths digests' kind and unlock line.

const MIN = 30;
const DAY = "1 March 2026";
const ROOT = join(import.meta.dirname, "../../..");

/** Each call site, by file, the things as the source writes them, and what follows as the source writes it (a day put in shown as <day>). */
type Site = { file: string; things: string; tail: string; values: Record<string, string>; digest?: "probability" | "paths" };

// `values`: each thing the site can count, and the whole sentence at 0 with a minimum of 30, read aloud.
const SITES: Site[] = [
  { file: "activity/index.ts", things: '"events in the comparison months"', tail: ".", values: { "events in the comparison months": "There are no events in the comparison months, which is below the calibrated minimum of 30." } },
  { file: "activity/index.ts", things: '"events"', tail: "", values: { events: "There are no events, which is below the calibrated minimum of 30" } },
  { file: "activity/index.ts", things: "said`${category} deals`", tail: ".", values: { "won deals": "There are no won deals, which is below the calibrated minimum of 30.", "lost deals": "There are no lost deals, which is below the calibrated minimum of 30." } },
  { file: "current-pipeline/index.ts", things: '"open deals with stage history"', tail: ".", values: { "open deals with stage history": "There are no open deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "current-pipeline/outlook.ts", things: '"open deals"', tail: ".", values: { "open deals": "There are no open deals, which is below the calibrated minimum of 30." } },
  { file: "current-pipeline/outlook.ts", things: '"won deals with stage history"', tail: ", so we can't say how late close dates run.", values: { "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30, so we can't say how late close dates run." } },
  {
    file: "historic-pipeline/deep-dive.ts",
    things: "noun",
    tail: ".",
    values: {
      "closed deals with stage history": "There are no closed deals with stage history, which is below the calibrated minimum of 30.",
      "won deals": "There are no won deals, which is below the calibrated minimum of 30.",
      "lost and no decision deals with stage history": "There are no lost and no decision deals with stage history, which is below the calibrated minimum of 30.",
      "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30.",
    },
  },
  {
    file: "historic-pipeline/deep-dive.ts",
    things: "noun",
    tail: "",
    values: {
      "won and lost deals": "There are no won and lost deals, which is below the calibrated minimum of 30",
      "won deals with an amount": "There are no won deals with an amount, which is below the calibrated minimum of 30",
      "won deals": "There are no won deals, which is below the calibrated minimum of 30",
    },
  },
  { file: "historic-pipeline/drivers.ts", things: '"won deals"', tail: ", too few to say how long a won deal usually takes.", values: { "won deals": "There are no won deals, which is below the calibrated minimum of 30, too few to say how long a won deal usually takes." } },
  { file: "historic-pipeline/drivers.ts", things: '"won and lost deals with stage history"', tail: ".", values: { "won and lost deals with stage history": "There are no won and lost deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/metrics.ts", things: '"closed deals"', tail: ".", values: { "closed deals": "There are no closed deals, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/metrics.ts", things: '"closed deals with stage history"', tail: ".", values: { "closed deals with stage history": "There are no closed deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/metrics.ts", things: "said`${outcome} deals`", tail: ".", values: { "won deals": "There are no won deals, which is below the calibrated minimum of 30.", "lost deals": "There are no lost deals, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/metrics.ts", things: '"closed deals with history"', tail: ".", values: { "closed deals with history": "There are no closed deals with history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/metrics.ts", things: '"slipped deals"', tail: ".", values: { "slipped deals": "There are no slipped deals, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/paths/variants.ts", things: '"closed deals with stage history"', tail: ".", values: { "closed deals with stage history": "There are no closed deals with stage history, which is below the calibrated minimum of 30." }, digest: "paths" },
  { file: "historic-pipeline/paths/variants.ts", things: '"won deals with stage history"', tail: ".", values: { "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30." }, digest: "paths" },
  { file: "historic-pipeline/probability/index.ts", things: '"closed deals created since your stage history starts"', tail: ".", values: { "closed deals created since your stage history starts": "There are no closed deals created since your stage history starts, which is below the calibrated minimum of 30." }, digest: "probability" },
  { file: "historic-pipeline/probability/index.ts", things: '"closed deals with stage history"', tail: ".", values: { "closed deals with stage history": "There are no closed deals with stage history, which is below the calibrated minimum of 30." }, digest: "probability" },
  { file: "historic-pipeline/process.ts", things: '"closed deals with stage history"', tail: ".", values: { "closed deals with stage history": "There are no closed deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/process.ts", things: '"won deals with stage history"', tail: ".", values: { "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/process.ts", things: '"won deals with stage history"', tail: ".", values: { "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/process.ts", things: "said`${noun} with stage history`", tail: ".", values: { "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30.", "lost and no decision deals with stage history": "There are no lost and no decision deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/process.ts", things: '"lost and no decision deals with stage history"', tail: ".", values: { "lost and no decision deals with stage history": "There are no lost and no decision deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "lead-funnel/index.ts", things: '"leads old enough to judge"', tail: ".", values: { "leads old enough to judge": "There are no leads old enough to judge, which is below the calibrated minimum of 30." } },
  { file: "lead-funnel/index.ts", things: '"leads with a response"', tail: ". The earliest lead status change we found is on <day>, so leads made before then are left out.", values: { "leads with a response": "There are no leads with a response, which is below the calibrated minimum of 30. The earliest lead status change we found is on 1 March 2026, so leads made before then are left out." } },
  { file: "lead-funnel/index.ts", things: '"leads"', tail: ". The earliest lead status change we found is on <day>, so leads made before then are left out.", values: { leads: "There are no leads, which is below the calibrated minimum of 30. The earliest lead status change we found is on 1 March 2026, so leads made before then are left out." } },
  { file: "lead-funnel/index.ts", things: '"leads with a response"', tail: ".", values: { "leads with a response": "There are no leads with a response, which is below the calibrated minimum of 30." } },
  { file: "lead-funnel/index.ts", things: '"leads"', tail: ".", values: { leads: "There are no leads, which is below the calibrated minimum of 30." } },
  { file: "lead-funnel/index.ts", things: '"leads"', tail: ".", values: { leads: "There are no leads, which is below the calibrated minimum of 30." } },
  { file: "lead-funnel/journey.ts", things: '"closed deals from leads"', tail: ".", values: { "closed deals from leads": "There are no closed deals from leads, which is below the calibrated minimum of 30." } },
  { file: "lead-funnel/journey.ts", things: '"leads made early enough to judge"', tail: ".", values: { "leads made early enough to judge": "There are no leads made early enough to judge, which is below the calibrated minimum of 30." } },
  { file: "lead-funnel/journey.ts", things: '"won deals from leads"', tail: ".", values: { "won deals from leads": "There are no won deals from leads, which is below the calibrated minimum of 30." } },
  { file: "revenue-opportunities/index.ts", things: '"won deals with amounts"', tail: ", so there's no typical deal to size this from.", values: { "won deals with amounts": "There are no won deals with amounts, which is below the calibrated minimum of 30, so there's no typical deal to size this from." } },
  { file: "service/paths.ts", things: "said`closed cases made since ${daySaid(start)}`", tail: ".", values: { "closed cases made since 1 March 2026": "There are no closed cases made since 1 March 2026, which is below the calibrated minimum of 30." } },
];

/** The templates' own words before 879, for any count. */
const before = (n: number, things: string, tail: string): string => `${n} ${things} is below the calibrated minimum of ${MIN}${tail}`;
const concrete = (tail: string): string => tail.replace("<day>", DAY);

/** Text and marks, each made in an analysis of its own, as a rule makes them. */
function made(make: () => string): { text: string; marks: ReturnType<typeof orgWordsOf> } {
  return withOrgWords(() => {
    const text = make();
    return { text, marks: orgWordsOf(text) };
  });
}

/** Every call of the helpers in the rules, by file, things and what follows, read from the source so a new or changed site must be listed above. */
function sourceSites(name: "belowMinimum" | "belowNeeded"): string[] {
  const dir = join(ROOT, "src/domains");
  const files = (d: string): string[] => readdirSync(d, { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? (e.name === "__tests__" ? [] : files(join(d, e.name))) : e.name.endsWith(".ts") ? [join(d, e.name)] : []));
  const out: string[] = [];
  for (const path of files(dir)) {
    const text = readFileSync(path, "utf8");
    for (const m of text.matchAll(new RegExp(String.raw`\b${name}\(([^,]+), ((?:"[^"]*"|said\`[^\`]*\`|\w+)), ([^)]+)\)(\}?)`, "g"))) {
      // What follows inside the same template, up to its end; a call outside a template has none.
      const tail = m[4] === "}" ? text.slice(m.index + m[0].length, text.indexOf("`", m.index + m[0].length)).replace(/\$\{daySaid\([^)]*\)\}/g, "<day>") : "";
      out.push(`${relative(dir, path)} | ${m[2]} | ${tail}`);
    }
  }
  return out.sort();
}

test("every belowMinimum site in the rules is listed here, with what follows it", () => {
  assert.deepEqual(sourceSites("belowMinimum"), SITES.map((s) => `${s.file} | ${s.things} | ${s.tail}`).sort());
  assert.deepEqual(sourceSites("belowNeeded"), ['utilisation/index.ts | "reports" |  for a usage rate to mean anything.']);
});

test("from 1 up every changed template gives the bytes and marks it gave before", () => {
  for (const site of SITES) {
    for (const [things, zero] of Object.entries(site.values)) {
      for (const n of [1, 2, 20]) {
        const tail = concrete(site.tail);
        const old = made(() => said`${n} ${things as Said} is below the calibrated minimum of ${MIN}${tail as Said}`);
        const now = made(() => said`${belowMinimum(n, things as Said, MIN)}${tail as Said}`);
        assert.equal(now.text, before(n, things, tail), `${site.file} ${things} ${n}`);
        assert.equal(now.text, old.text);
        assert.deepEqual(now.marks, old.marks, `${site.file} ${things} ${n} marks`);
      }
      void zero;
    }
  }
});

test("at 0 each says there are none, with the kind, the thin reason and the automatic wording it had", () => {
  for (const site of SITES) {
    for (const [things, zero] of Object.entries(site.values)) {
      const tail = concrete(site.tail);
      const now = made(() => said`${belowMinimum(0, things as Said, MIN)}${tail as Said}`);
      const old = before(0, things, tail);
      assert.equal(now.text, zero, `${site.file} ${things}`);
      assert.deepEqual(now.marks, [], "ours whole");
      assert.equal(notMeasurableKind(now.text), notMeasurableKind(old));
      assert.equal(notMeasurableKind(now.text), "too_little_data");
      assert.equal(THIN_REASON.test(now.text), THIN_REASON.test(old));
      assert.ok(THIN_REASON.test(now.text));
      // An automatic run: "our minimum", reworded after the kind is read (automatic-words.ts), and still thin to scoring.
      const auto = rewordText(now.text);
      assert.equal(auto, zero.replace("the calibrated minimum", "our minimum"));
      assert.ok(THIN_REASON.test(auto));
      assert.equal(THIN_REASON.test(auto), THIN_REASON.test(rewordText(old)));
      // Printed: the 0 no longer reads as a digit; the minimum is said the way every count's is.
      const printed = plainWords(now.text);
      assert.ok(printed.startsWith(`There are no ${plainWords(things)}, which is fewer than the 30 we need for a reliable figure`), printed);
      assert.doesNotMatch(printed, /\b0\b/);
    }
  }
});

test("the probability and paths digests read a 0 as they read it before: the same kind, the same unlock line", () => {
  const sites = SITES.filter((s) => s.digest);
  assert.equal(sites.length, 4);
  for (const site of sites) {
    // Either digest's pair, each reading its own kinds.
    const digest: { notStatedKind: (text: string) => string; unlockOf: (kind: string, reason: string) => string | undefined } =
      site.digest === "probability" ? { notStatedKind: probability.notStatedKind, unlockOf: (k, r) => probability.unlockOf(k as ReturnType<typeof probability.notStatedKind>, r) } : { notStatedKind: paths.notStatedKind, unlockOf: (k, r) => paths.unlockOf(k as ReturnType<typeof paths.notStatedKind>, r) };
    for (const [things, zero] of Object.entries(site.values)) {
      for (const text of [zero, rewordText(zero)]) {
        const old = text.startsWith("There are no") ? `0 ${things} is below ${text.includes("our minimum") ? "our" : "the calibrated"} minimum of ${MIN}.` : text;
        const kind = digest.notStatedKind(text);
        assert.notEqual(kind, "other", text);
        assert.equal(kind, digest.notStatedKind(old));
        const unlock = digest.unlockOf(kind, text);
        assert.ok(unlock, text);
        assert.equal(unlock, digest.unlockOf(digest.notStatedKind(old), old));
        assert.match(unlock!, /and found 0\.$/);
      }
    }
  }
  // Not loosened: a count that isn't 0 still needs its digit, and only those nouns are read.
  assert.equal(probability.notStatedKind("There are no won deals with stage history, which is below the calibrated minimum of 30."), "other");
  assert.equal(paths.notStatedKind("There are no open deals with stage history, which is below the calibrated minimum of 30."), "other");
  assert.equal(paths.notStatedKind("There are no closed deals with stage history is below the calibrated minimum of 30."), "other");
});

test("belowMinimum keeps the org's words marked inside the things, at 0 as at any count", () => {
  for (const n of [0, 1, 2, 20]) {
    const now = made(() => said`${belowMinimum(n, said`deals in ${org("Stage X")}`, MIN)}.`);
    const at = now.text.indexOf("Stage X");
    assert.deepEqual(now.marks, [{ start: at, end: at + "Stage X".length }]);
    if (n > 0) assert.deepEqual(now, made(() => said`${n} deals in ${org("Stage X")} is below the calibrated minimum of ${MIN}.`));
    else assert.equal(now.text, "There are no deals in Stage X, which is below the calibrated minimum of 30.");
  }
});

test("belowNeeded: the reports' fixed minimum, the same at 1 up and none at 0", () => {
  const tail = " for a usage rate to mean anything.";
  for (const n of [1, 2, 19]) assert.equal(made(() => said`${belowNeeded(n, "reports", 20)}${tail as Said}`).text, `${n} reports is below the 20 needed${tail}`);
  const zero = made(() => said`${belowNeeded(0, "reports", 20)}${tail as Said}`).text;
  assert.equal(zero, "There are no reports, which is below the 20 needed for a usage rate to mean anything.");
  assert.equal(notMeasurableKind(zero), notMeasurableKind(`0 reports is below the 20 needed${tail}`));
  assert.equal(notMeasurableKind(zero), "too_little_data");
  // Not thin to scoring before, and not now.
  assert.equal(THIN_REASON.test(zero), false);
});

/** The five "Only N" templates (configuration's is left, as 879 admits): before and now, as each writes them, and the sentence at 0. */
const ONLY: Array<{ file: string; old: (n: number) => string; now: (n: number) => string; zero: string }> = [
  {
    file: "service/operations.ts",
    old: (n) => said`Only ${plural(n, "case")} came in over the last ${3} full months, fewer than the ${MIN} we need.`,
    now: (n) => said`${onlyCount(n, "case")} came in over the last ${3} full months, fewer than the ${MIN} we need.`,
    zero: "No cases came in over the last 3 full months, fewer than the 30 we need.",
  },
  {
    file: "service/operations.ts",
    old: (n) => said`Only ${plural(n, "case")} came in by email in the last year, fewer than the ${MIN} we need.`,
    now: (n) => said`${onlyCount(n, "case")} came in by email in the last year, fewer than the ${MIN} we need.`,
    zero: "No cases came in by email in the last year, fewer than the 30 we need.",
  },
  {
    file: "service/setup.ts",
    old: (n) => said`Only ${plural(n, "article")} ${n === 1 ? "is" : "are"} published, fewer than the ${5} it takes for use to mean something.`,
    now: (n) => said`${onlyCount(n, "article")} ${n === 1 ? "is" : "are"} published, fewer than the ${5} it takes for use to mean something.`,
    zero: "No articles are published, fewer than the 5 it takes for use to mean something.",
  },
  {
    file: "activity/index.ts",
    old: (n) => said`Only ${plural(n, "event")} in the earlier months ${n === 1 ? "was" : "were"} linked to a record, too few to call a fall.`,
    now: (n) => said`${onlyCount(n, "event")} in the earlier months ${n === 1 ? "was" : "were"} linked to a record, too few to call a fall.`,
    zero: "No events in the earlier months were linked to a record, too few to call a fall.",
  },
  {
    file: "cpq/quoting.ts",
    old: (n) => said`Only ${plural(n, "won deal")} in the window ${n === 1 ? "has" : "have"} a primary quote with a list price, and we need ${MIN} to compare discounts fairly.`,
    now: (n) => said`${onlyCount(n, "won deal")} in the window ${n === 1 ? "has" : "have"} a primary quote with a list price, and we need ${MIN} to compare discounts fairly.`,
    zero: "No won deals in the window have a primary quote with a list price, and we need 30 to compare discounts fairly.",
  },
];

test("every onlyCount site in the rules is one listed here", () => {
  const dir = join(ROOT, "src/domains");
  const found = ONLY.map((o) => o.file).sort();
  const seen: string[] = [];
  for (const file of new Set(found)) for (const _ of readFileSync(join(dir, file), "utf8").matchAll(/\bonlyCount\(/g)) seen.push(file);
  assert.deepEqual(seen.sort(), found);
  const all = (d: string): string[] => readdirSync(d, { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? (e.name === "__tests__" ? [] : all(join(d, e.name))) : e.name.endsWith(".ts") ? [join(d, e.name)] : []));
  const total = all(dir).reduce((sum, p) => sum + [...readFileSync(p, "utf8").matchAll(/\bonlyCount\(/g)].length, 0);
  assert.equal(total, ONLY.length);
});

test("the Only templates: the old bytes and marks from 1 up, and No at 0 with the kind they had", () => {
  for (const o of ONLY) {
    for (const n of [1, 2, 20]) {
      const [old, now] = [made(() => o.old(n)), made(() => o.now(n))];
      assert.equal(now.text, old.text, `${o.file} ${n}`);
      assert.deepEqual(now.marks, old.marks);
      assert.match(now.text, /^Only \d+ /);
    }
    const [old, now] = [made(() => o.old(0)).text, made(() => o.now(0)).text];
    assert.equal(now, o.zero);
    assert.equal(notMeasurableKind(now), notMeasurableKind(old), o.zero);
    assert.equal(notMeasurableKind(now), "too_little_data");
    assert.equal(THIN_REASON.test(now), THIN_REASON.test(old));
    assert.equal(notMeasurableKind(rewordText(now)), notMeasurableKind(rewordText(old)));
  }
  // The one Only pattern takes "No" for a count of 0, and nothing it didn't take before besides.
  assert.equal(notMeasurableKind("No deals in the window have a quote, and we need 30 to compare."), "too_little_data");
  assert.equal(notMeasurableKind("No deals in the window have a quote."), "unreadable");
});
