import { test } from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { belowMinimum, belowNeeded, onlyCount, plural } from "../rule.ts";
import { org, orgWordsOf, orgWordsStore, said, withOrgWords, withRunOrgWords, type Said } from "../org-words.ts";
import { daySaid } from "../../domains/historic-pipeline/reached.ts";
import { thinBoth } from "../../domains/activity/index.ts";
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
type Site = {
  file: string;
  things: string;
  tail: string;
  values: Record<string, string>;
  digest?: "probability" | "paths";
  /** Where the template before 879 put part of the things in as a value, not fixed text: that part, for a thing. */
  oldPiece?: (things: string) => string;
  /** The template before 879 was a plain string, not a sentence said made (a series point's reason). */
  oldPlain?: true;
};

// `values`: each thing the site can count, and the whole sentence at 0 with a minimum of 30, read aloud.
const SITES: Site[] = [
  { file: "activity/index.ts", things: '"events in the comparison months"', tail: ".", values: { "events in the comparison months": "There are no events in the comparison months, which is below the calibrated minimum of 30." } },
  { file: "activity/index.ts", things: '"events"', tail: "", values: { events: "There are no events, which is below the calibrated minimum of 30" } },
  { file: "activity/index.ts", things: "`${category} deals created in the last year`", tail: ".", oldPiece: (t) => t.split(" ")[0]!, values: { "won deals created in the last year": "There are no won deals created in the last year, which is below the calibrated minimum of 30.", "lost deals created in the last year": "There are no lost deals created in the last year, which is below the calibrated minimum of 30." } },
  { file: "current-pipeline/index.ts", things: '"open deals with stage history"', tail: ".", values: { "open deals with stage history": "There are no open deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "current-pipeline/outlook.ts", things: '"open deals"', tail: ".", values: { "open deals": "There are no open deals, which is below the calibrated minimum of 30." } },
  { file: "current-pipeline/outlook.ts", things: '"won deals with stage history"', tail: ", so we can't say how late close dates run.", values: { "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30, so we can't say how late close dates run." } },
  {
    file: "historic-pipeline/deep-dive.ts",
    things: "noun",
    tail: ".",
    oldPiece: (t) => t,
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
    oldPlain: true,
    values: {
      "won and lost deals": "There are no won and lost deals, which is below the calibrated minimum of 30",
      "won deals with an amount": "There are no won deals with an amount, which is below the calibrated minimum of 30",
      "won deals with a sales cycle we can measure": "There are no won deals with a sales cycle we can measure, which is below the calibrated minimum of 30",
    },
  },
  { file: "historic-pipeline/drivers.ts", things: '"won deals with stage history"', tail: ", too few to say how long a won deal usually takes.", values: { "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30, too few to say how long a won deal usually takes." } },
  { file: "historic-pipeline/drivers.ts", things: '"won and lost deals with stage history"', tail: ".", values: { "won and lost deals with stage history": "There are no won and lost deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/metrics.ts", things: '"closed deals"', tail: ".", values: { "closed deals": "There are no closed deals, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/metrics.ts", things: '"closed deals with stage history"', tail: ".", values: { "closed deals with stage history": "There are no closed deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/metrics.ts", things: '"won and lost deals"', tail: ".", values: { "won and lost deals": "There are no won and lost deals, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/metrics.ts", things: "`${outcome} deals with a sales cycle we can measure`", tail: ".", oldPiece: (t) => t.split(" ")[0]!, values: { "won deals with a sales cycle we can measure": "There are no won deals with a sales cycle we can measure, which is below the calibrated minimum of 30.", "lost deals with a sales cycle we can measure": "There are no lost deals with a sales cycle we can measure, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/metrics.ts", things: '"closed deals with history"', tail: ".", values: { "closed deals with history": "There are no closed deals with history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/metrics.ts", things: '"slipped deals"', tail: ".", values: { "slipped deals": "There are no slipped deals, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/paths/variants.ts", things: '"closed deals with stage history"', tail: ".", values: { "closed deals with stage history": "There are no closed deals with stage history, which is below the calibrated minimum of 30." }, digest: "paths" },
  { file: "historic-pipeline/paths/variants.ts", things: '"won deals with stage history"', tail: ".", values: { "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30." }, digest: "paths" },
  { file: "historic-pipeline/probability/index.ts", things: '"closed deals created since your stage history starts"', tail: ".", values: { "closed deals created since your stage history starts": "There are no closed deals created since your stage history starts, which is below the calibrated minimum of 30." }, digest: "probability" },
  { file: "historic-pipeline/probability/index.ts", things: '"closed deals with stage history"', tail: ".", values: { "closed deals with stage history": "There are no closed deals with stage history, which is below the calibrated minimum of 30." }, digest: "probability" },
  { file: "historic-pipeline/process.ts", things: '"closed deals with stage history"', tail: ".", values: { "closed deals with stage history": "There are no closed deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/process.ts", things: '"won deals with stage history"', tail: ".", values: { "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/process.ts", things: '"won deals with stage history"', tail: ".", values: { "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/process.ts", things: "`${noun} with stage history`", tail: ".", oldPiece: (t) => t.replace(" with stage history", ""), values: { "won deals with stage history": "There are no won deals with stage history, which is below the calibrated minimum of 30.", "lost and no decision deals with stage history": "There are no lost and no decision deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "historic-pipeline/process.ts", things: '"lost and no decision deals with stage history"', tail: ".", values: { "lost and no decision deals with stage history": "There are no lost and no decision deals with stage history, which is below the calibrated minimum of 30." } },
  { file: "lead-funnel/index.ts", things: '"leads old enough to judge"', tail: ".", values: { "leads old enough to judge": "There are no leads old enough to judge, which is below the calibrated minimum of 30." } },
  { file: "lead-funnel/index.ts", things: '"leads old enough to judge"', tail: ".", values: { "leads old enough to judge": "There are no leads old enough to judge, which is below the calibrated minimum of 30." } },
  // The nouns of 898, with the grace days written from RESPONSE_GRACE_DAYS (7); what follows is written by thinSaid, and the window under a year by the short-window templates below.
  { file: "lead-funnel/index.ts", things: "`leads with a response, made in the last year and more than ${RESPONSE_GRACE_DAYS} days ago`", tail: "", values: { "leads with a response, made in the last year and more than 7 days ago": "There are no leads with a response, made in the last year and more than 7 days ago, which is below the calibrated minimum of 30" } },
  { file: "lead-funnel/index.ts", things: "`leads made in the last year and more than ${RESPONSE_GRACE_DAYS} days ago`", tail: "", values: { "leads made in the last year and more than 7 days ago": "There are no leads made in the last year and more than 7 days ago, which is below the calibrated minimum of 30" } },
  { file: "lead-funnel/journey.ts", things: '"closed deals from leads"', tail: ".", values: { "closed deals from leads": "There are no closed deals from leads, which is below the calibrated minimum of 30." } },
  { file: "lead-funnel/journey.ts", things: '"leads made early enough to judge"', tail: ".", values: { "leads made early enough to judge": "There are no leads made early enough to judge, which is below the calibrated minimum of 30." } },
  { file: "lead-funnel/journey.ts", things: '"won deals from leads made early enough to judge"', tail: ".", values: { "won deals from leads made early enough to judge": "There are no won deals from leads made early enough to judge, which is below the calibrated minimum of 30." } },
  { file: "revenue-opportunities/index.ts", things: '"won deals with amounts"', tail: ", so there's no typical deal to size this from.", values: { "won deals with amounts": "There are no won deals with amounts, which is below the calibrated minimum of 30, so there's no typical deal to size this from." } },
];

/** The templates' own words before 879, for any count. */
const before = (n: number, things: string, tail: string): string => `${n} ${things} is below the calibrated minimum of ${MIN}${tail}`;
const concrete = (tail: string): string => tail.replace("<day>", DAY);

type Made = { text: string; marks: ReturnType<typeof orgWordsOf> };

/** Text and marks, each made in an analysis of its own, as a rule makes them. */
function made(make: () => string): Made {
  return withOrgWords(() => {
    const text = make();
    return { text, marks: orgWordsOf(text) };
  });
}

/**
 * The same, in a health check of its own whose org has a value spelled exactly
 * `taint`, made in the same analysis first (DECISIONS.md 882): what the review
 * did to show a noun of ours read as the org's.
 */
function madeTainted(taint: string, make: () => string): Made {
  return withRunOrgWords(() =>
    withOrgWords(() => {
      said`${org(taint)}`;
      const text = make();
      return { text, marks: orgWordsOf(text) };
    }),
  );
}

/** said as a template literal with these fixed parts calls it: what the source's templates compile to. */
function fixed(parts: readonly string[], ...pieces: Array<number | Said>): Said {
  return said(Object.assign([...parts], { raw: [...parts] }) as unknown as TemplateStringsArray, ...pieces);
}

/** A site's sentence before 879, made as its template made it: the noun fixed text, or the part it put in as a value. */
function oldOf(site: Site, things: string, n: number, tail: string): string {
  if (site.oldPlain) return before(n, things, tail);
  if (site.oldPiece) {
    const piece = site.oldPiece(things);
    return fixed(["", " ", `${things.slice(piece.length)} is below the calibrated minimum of `, tail], n, piece as Said, MIN);
  }
  return fixed(["", ` ${things} is below the calibrated minimum of `, tail], n, MIN);
}

/** A site's sentence now, as its template makes it: the helper's clause, then what follows as fixed text. */
const nowOf = (things: string, n: number, tail: string): string => (tail === "" ? belowMinimum(n, things as "leads", MIN) : fixed(["", tail], belowMinimum(n, things as "leads", MIN)));

/** Every call of the helpers in the rules, by file, things and what follows, read from the source so a new or changed site must be listed above. */
function sourceSites(name: "belowMinimum" | "belowNeeded"): string[] {
  const dir = join(ROOT, "src/domains");
  const files = (d: string): string[] => readdirSync(d, { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? (e.name === "__tests__" ? [] : files(join(d, e.name))) : e.name.endsWith(".ts") ? [join(d, e.name)] : []));
  const out: string[] = [];
  for (const path of files(dir)) {
    const text = readFileSync(path, "utf8");
    for (const m of text.matchAll(new RegExp(String.raw`\b${name}\(([^,]+), ((?:"[^"]*"|\`[^\`]*\`|\w+)), ([^)]+)\)(\}?)`, "g"))) {
      // What follows inside the same template, up to its end; a call outside a template has none.
      const tail = m[4] === "}" ? text.slice(m.index + m[0].length, text.indexOf("`", m.index + m[0].length)).replace(/\$\{daySaid\([^)]*\)\}/g, "<day>") : "";
      out.push(`${relative(dir, path)} | ${m[2]} | ${tail}`);
    }
  }
  return out.sort();
}

test("every belowMinimum site in the rules is listed here, with what follows it", () => {
  assert.deepEqual(sourceSites("belowMinimum"), SITES.map((s) => `${s.file} | ${s.things} | ${s.tail}`).sort());
  assert.deepEqual(sourceSites("belowNeeded"), ["utilisation/index.ts | `reports more than ${RECENT_REPORT_DAYS} days old` |  for a usage rate to mean anything."]);
});

test("from 1 up every changed template gives the bytes and marks it gave before", () => {
  for (const site of SITES) {
    for (const [things, zero] of Object.entries(site.values)) {
      for (const n of [1, 2, 20]) {
        const tail = concrete(site.tail);
        const old = made(() => oldOf(site, things, n, tail));
        const now = made(() => nowOf(things, n, tail));
        assert.equal(now.text, before(n, things, tail), `${site.file} ${things} ${n}`);
        assert.equal(now.text, old.text);
        // A series point's reason was a plain string, never vouched for; said's now, and ours whole.
        assert.deepEqual(now.marks, site.oldPlain ? [] : old.marks, `${site.file} ${things} ${n} marks`);
      }
      void zero;
    }
  }
});

test("at 0 each says there are none, with the kind, the thin reason and the automatic wording it had", () => {
  for (const site of SITES) {
    for (const [things, zero] of Object.entries(site.values)) {
      const tail = concrete(site.tail);
      const now = made(() => nowOf(things, 0, tail));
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

test("the case paths' day, the one sentence put in the things, is written by its own two templates", () => {
  // No helper takes a sentence any more (DECISIONS.md 882): the one site whose things hold one, the case paths' day, writes both templates itself.
  const source = readFileSync(join(ROOT, "src/domains/service/paths.ts"), "utf8");
  assert.ok(source.includes("const few = closedCount === 0 ? said`There are no closed cases made since ${daySaid(start)}, which is below the calibrated minimum of ${minSample}.` : said`${closedCount} closed cases made since ${daySaid(start)} is below the calibrated minimum of ${minSample}.`"));
  const day = "2026-03-01";
  const site = (n: number): string => (n === 0 ? said`There are no closed cases made since ${daySaid(day)}, which is below the calibrated minimum of ${MIN}.` : said`${n} closed cases made since ${daySaid(day)} is below the calibrated minimum of ${MIN}.`);
  for (const n of [1, 2, 20]) assert.deepEqual(made(() => site(n)), { text: `${n} closed cases made since 1 March 2026 is below the calibrated minimum of 30.`, marks: [] });
  const zero = made(() => site(0));
  assert.deepEqual(zero, { text: "There are no closed cases made since 1 March 2026, which is below the calibrated minimum of 30.", marks: [] });
  assert.equal(notMeasurableKind(zero.text), notMeasurableKind("0 closed cases made since 1 March 2026 is below the calibrated minimum of 30."));
  assert.ok(THIN_REASON.test(zero.text));
});

test("belowNeeded: the reports' fixed minimum, the same at 1 up and none at 0", () => {
  const tail = " for a usage rate to mean anything.";
  for (const n of [1, 2, 19]) assert.equal(made(() => said`${belowNeeded(n, "reports more than 90 days old", 20)}${tail as Said}`).text, `${n} reports more than 90 days old is below the 20 needed${tail}`);
  const zero = made(() => said`${belowNeeded(0, "reports more than 90 days old", 20)}${tail as Said}`).text;
  assert.equal(zero, "There are no reports more than 90 days old, which is below the 20 needed for a usage rate to mean anything.");
  assert.equal(notMeasurableKind(zero), notMeasurableKind(`0 reports more than 90 days old is below the 20 needed${tail}`));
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

// DECISIONS.md 882: the noun is our own text. With the org's store and the open ledger holding a value spelled exactly as
// a site's noun, the marks from 1 up are the old template's under the same store: none, since the noun was fixed text.
test("a noun the org also has as a value stays ours, at every count, as the templates had it", () => {
  for (const site of SITES) {
    for (const things of Object.keys(site.values)) {
      const tail = concrete(site.tail);
      for (const n of [1, 2, 20]) {
        const old = madeTainted(things, () => oldOf(site, things, n, tail));
        const now = madeTainted(things, () => nowOf(things, n, tail));
        assert.equal(now.text, old.text);
        assert.deepEqual(now.marks, [], `${site.file} ${things} ${n}`);
        // Equal to before, but where the old template put the whole noun in as a value (deep-dive's thinReason), which
        // marked our noun as the org's, the fault 882 names, or was a plain string, never vouched for.
        if (!site.oldPlain && !(site.oldPiece && site.oldPiece(things) === things)) assert.deepEqual(now.marks, old.marks, `${site.file} ${things} ${n}`);
      }
      assert.deepEqual(madeTainted(things, () => nowOf(things, 0, tail)).marks, []);
    }
  }
  for (const n of [0, 1, 2, 20]) assert.deepEqual(madeTainted("reports more than 90 days old", () => belowNeeded(n, "reports more than 90 days old", 20)).marks, []);
  for (const o of ONLY) {
    for (const n of [1, 2, 20]) {
      const noun = /^Only \d+ (.+?) (?:came|are|is|in)\b/.exec(o.now(n))![1]!;
      const [old, now] = [madeTainted(noun, () => o.old(n)), madeTainted(noun, () => o.now(n))];
      assert.equal(now.text, old.text);
      assert.deepEqual(now.marks, old.marks, `${o.file} ${n}`);
    }
    const noun = /^Only 2 (.+?) (?:came|are|in)\b/.exec(o.now(2))![1]!;
    assert.deepEqual(madeTainted(noun, () => o.now(0)).marks, []);
    // An org value spelled as the whole put-in part ("No cases" now, "0 cases" before, plural's): before, our words were
    // marked as the org's; now the sentence is unknown and held for a person, the safe side.
    assert.notDeepEqual(madeTainted(`0 ${noun}`, () => o.old(0)).marks, []);
    assert.equal(madeTainted(`No ${noun}`, () => o.now(0)).marks, null);
  }
});

test("with the org's store full, a sentence known before is known now, with the same marks", () => {
  withRunOrgWords(() => {
    for (let i = 0; i <= orgWordsStore().limit; i++) said`${org(`value ${i}`)}`;
    assert.equal(orgWordsStore().full, true);
    for (const site of SITES) {
      for (const things of Object.keys(site.values)) {
        const tail = concrete(site.tail);
        for (const n of [0, 1, 2, 20]) {
          const now = made(() => nowOf(things, n, tail));
          assert.deepEqual(now.marks, [], `full: ${site.file} ${things} ${n}`);
          if (n > 0 && !site.oldPlain) {
            const old = made(() => oldOf(site, things, n, tail));
            if (old.marks) assert.deepEqual(now.marks, old.marks);
          }
        }
      }
    }
    // The Only templates: known wherever they were known, and the two whose only value put in was plural's text, unknown
    // before, are known now. The other three put in a verb ("is", "were", "have") and stay unknown, as before.
    let known = 0;
    for (const o of ONLY) {
      for (const n of [1, 2, 20]) {
        const [old, now] = [made(() => o.old(n)), made(() => o.now(n))];
        if (old.marks) assert.deepEqual(now.marks, old.marks);
        if (now.marks) known++;
        assert.equal(old.marks, null);
      }
    }
    assert.equal(known, 6);
  });
});

// DECISIONS.md 882: activity/index.ts's two counts, a side that is 0 read as "no"; 898 names the set, deals created in the last year.
test("won against lost: from 1 up as the template writes it, and a side that is 0 says no", () => {
  const source = readFileSync(join(ROOT, "src/domains/activity/index.ts"), "utf8");
  assert.ok(source.includes("reason: named(thinBoth(won.length, lost.length, minSample, windowUnderYear(ctx.calibration)), { won: won.length, lost: lost.length, minSample })"));
  const old = (won: number, lost: number): string => said`${won} won and ${lost} lost deals created in the last year is below the calibrated minimum of ${20} each.`;
  for (const [won, lost] of [[1, 1], [2, 25], [25, 2], [20, 19], [1, 20]] as const) {
    const [was, now] = [made(() => old(won, lost)), made(() => thinBoth(won, lost, 20))];
    assert.equal(now.text, was.text);
    assert.deepEqual(now.marks, was.marks);
    assert.deepEqual(madeTainted("won", () => thinBoth(won, lost, 20)), madeTainted("won", () => old(won, lost)));
  }
  const zeros: Array<[number, number, string, string]> = [
    [0, 12, "No won and 12 lost deals created in the last year is below the calibrated minimum of 20 each.", "No won and 12 lost deals created in the last year is fewer than the 20 we need for a reliable figure each."],
    [12, 0, "12 won and no lost deals created in the last year is below the calibrated minimum of 20 each.", "12 won and no lost deals created in the last year is fewer than the 20 we need for a reliable figure each."],
    [0, 0, "No won and no lost deals created in the last year is below the calibrated minimum of 20 each.", "No won and no lost deals created in the last year is fewer than the 20 we need for a reliable figure each."],
  ];
  for (const [won, lost, text, printed] of zeros) {
    const now = made(() => thinBoth(won, lost, 20));
    assert.deepEqual(now, { text, marks: [] });
    assert.deepEqual(madeTainted("No", () => thinBoth(won, lost, 20)).marks, []);
    const was = `${won} won and ${lost} lost deals created in the last year is below the calibrated minimum of 20 each.`;
    assert.equal(notMeasurableKind(text), notMeasurableKind(was));
    assert.equal(notMeasurableKind(text), "too_little_data");
    assert.ok(THIN_REASON.test(text));
    assert.equal(rewordText(text), text.replace("the calibrated minimum", "our minimum"));
    assert.ok(THIN_REASON.test(rewordText(text)));
    assert.equal(plainWords(text), printed);
  }
});

// DECISIONS.md 898: where the run window is under a year, the sets of the leads judged and of the deals closedThisYear
// counts are cut by it, and the noun says its months. A noun with a number read at run time can't be a helper's
// literal noun (882), so each site writes the helper's two forms itself, as the case paths' day does: these are they.
test("a window under a year: each site's own two forms, read as the helper's are", () => {
  const dir = join(ROOT, "src/domains");
  const found: string[] = [];
  for (const file of ["lead-funnel/index.ts", "activity/index.ts"]) {
    const text = readFileSync(join(dir, file), "utf8");
    for (const m of text.matchAll(/said`([^`]*in the last \$\{(?:months|shortWindow)\} months[^`]*is below the calibrated minimum of \$\{minSample\}[^`]*)`/g)) found.push(`${file} | ${m[1]}`);
  }
  // Each zero form beside its count form, the noun the same in both, and nothing else said with a window's months.
  assert.deepEqual(found, [
    "lead-funnel/index.ts | There are no leads with a response, made in the last ${months} months and more than ${RESPONSE_GRACE_DAYS} days ago, which is below the calibrated minimum of ${minSample}",
    "lead-funnel/index.ts | ${n} leads with a response, made in the last ${months} months and more than ${RESPONSE_GRACE_DAYS} days ago is below the calibrated minimum of ${minSample}",
    "lead-funnel/index.ts | There are no leads made in the last ${months} months and more than ${RESPONSE_GRACE_DAYS} days ago, which is below the calibrated minimum of ${minSample}",
    "lead-funnel/index.ts | ${n} leads made in the last ${months} months and more than ${RESPONSE_GRACE_DAYS} days ago is below the calibrated minimum of ${minSample}",
    "activity/index.ts | No won and no lost deals created in the last year and closed in the last ${months} months is below the calibrated minimum of ${minSample} each.",
    "activity/index.ts | No won and ${lost} lost deals created in the last year and closed in the last ${months} months is below the calibrated minimum of ${minSample} each.",
    "activity/index.ts | ${won} won and no lost deals created in the last year and closed in the last ${months} months is below the calibrated minimum of ${minSample} each.",
    "activity/index.ts | ${won} won and ${lost} lost deals created in the last year and closed in the last ${months} months is below the calibrated minimum of ${minSample} each.",
    "activity/index.ts | There are no ${category} deals created in the last year and closed in the last ${shortWindow} months, which is below the calibrated minimum of ${minSample}",
    "activity/index.ts | ${rows.length} ${category} deals created in the last year and closed in the last ${shortWindow} months is below the calibrated minimum of ${minSample}",
  ]);
  const N = 6;
  const sentences: Array<[string, string]> = [
    ["There are no leads made in the last 6 months and more than 7 days ago, which is below the calibrated minimum of 30.", "3 leads made in the last 6 months and more than 7 days ago is below the calibrated minimum of 30."],
    ["There are no leads with a response, made in the last 6 months and more than 7 days ago, which is below the calibrated minimum of 30.", "3 leads with a response, made in the last 6 months and more than 7 days ago is below the calibrated minimum of 30."],
    ["There are no won deals created in the last year and closed in the last 6 months, which is below the calibrated minimum of 30.", "3 won deals created in the last year and closed in the last 6 months is below the calibrated minimum of 30."],
    [made(() => thinBoth(0, 12, MIN, N)).text, made(() => thinBoth(3, 12, MIN, N)).text],
    [made(() => thinBoth(12, 0, MIN, N)).text, made(() => thinBoth(0, 0, MIN, N)).text],
  ];
  assert.equal(sentences[3]![0], "No won and 12 lost deals created in the last year and closed in the last 6 months is below the calibrated minimum of 30 each.");
  assert.equal(sentences[3]![1], "3 won and 12 lost deals created in the last year and closed in the last 6 months is below the calibrated minimum of 30 each.");
  for (const n of [0, 3, 12]) assert.deepEqual(made(() => thinBoth(n, 12, MIN, N)).marks, []);
  for (const pair of sentences) {
    for (const text of pair) {
      assert.equal(notMeasurableKind(text), "too_little_data", text);
      assert.ok(THIN_REASON.test(text), text);
      assert.equal(rewordText(text), text.replace("the calibrated minimum", "our minimum"));
      assert.ok(THIN_REASON.test(rewordText(text)));
      assert.match(plainWords(text), /fewer than the 30 we need for a reliable figure/);
      assert.doesNotMatch(plainWords(text), /\b0\b/);
    }
  }
  // A year or more: the template of 882 byte for byte, the months nowhere.
  for (const [w, l] of [[0, 12], [3, 12], [0, 0]] as const) assert.equal(made(() => thinBoth(w, l, MIN, null)).text, made(() => thinBoth(w, l, MIN)).text);
});
