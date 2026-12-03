import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import ts from "typescript";
import { extractFigures } from "../../numbercheck/extract.ts";

// The strict trace's own figures cleared at their cause (DECISIONS.md 892,
// KAN-102). The strict check (src/digest/strict.ts, in shadow) traces each
// figure a finding or metric writes to that finding's own computed values; a
// figure of our own wording that is no claim, or a threshold printed but never
// declared, can't trace and isn't the data's fault. So two lints, over every
// rule module (src/domains), keep them declared where they are written:
//
// 1. A said template: a figure in its fixed text is our wording, and is set
//    aside where it sits (word()), or written from the constant the code compares
//    with and named; a numeric constant it puts in is one of that sentence's
//    named values (named(said`…${LIMIT}…`, { limit: LIMIT })), never worked out
//    in the sentence.
// 2. A title, a metric's definition or an exclusion: a number word or a digit
//    it holds is set aside (aside(text, w), or word() in a said title) or the
//    text is named.
//
// An exception is allowed only for a figure the lint can't tell from a word (a
// true count written as a word), each listed below with why.

const ROOT = fileURLToPath(new URL("../../..", import.meta.url));
const DOMAINS = join(ROOT, "src", "domains");

/**
 * A number word the lint can't tell from a word of ours: a true count, in a
 * sentence named with that count (only a word: a digit is always written from
 * a value). By file, the word, a piece of the sentence's fixed text, and why.
 */
export const EXCEPTIONS: ReadonlyArray<{ file: string; figure: string; text: string; why: string }> = [
  // Thresholds written as words: each the constant the code compares with, named beside the sentence as a percentage.
  { file: "activity/index.ts", figure: "half", text: "falling by half", why: "COLLAPSE_RATIO's fall, named collapseFallPct" },
  { file: "activity/index.ts", figure: "half", text: "fallen by at least half", why: "COLLAPSE_RATIO's fall, named collapseFallPct" },
  { file: "current-pipeline/index.ts", figure: "three quarters", text: "about three quarters of won deals", why: "STUCK_PCT, named wonWithinPct" },
  { file: "historic-pipeline/process.ts", figure: "three quarters", text: "three quarters of won deals took", why: "WAIT_PCT, named wonWithinPct" },
  { file: "historic-pipeline/process.ts", figure: "Three quarters", text: "Three quarters of won deals left", why: "WAIT_PCT, named wonWithinPct" },
  { file: "historic-pipeline/drivers.ts", figure: "half", text: "more than half of won deals", why: "USUAL_SHARE, the share that makes a stage expected, named usualShare" },
  { file: "lead-funnel/index.ts", figure: "half", text: "under half of that", why: "CONVERSION_FLOOR, named floorPct" },
  // Zero as the value counted with: the constant a blank amount counts as, or the sum that is zero.
  { file: "historic-pipeline/deep-dive.ts", figure: "zero", text: "count as zero", why: "NO_AMOUNT, named countedAs" },
  { file: "historic-pipeline/metrics.ts", figure: "zero", text: "count as zero", why: "NO_AMOUNT, named countedAs" },
  { file: "forecast/index.ts", figure: "zero", text: "all zero before adjustment", why: "the sum before adjustment, which is 0 on this branch, named before" },
  { file: "revenue-opportunities/index.ts", figure: "one", text: "has one more deal in it", why: "DEALS_EACH, named dealsEach" },
  // True counts of one, on the branch where the count is 1, each named with that count.
  { file: "forecast/index.ts", figure: "One", text: "One deal open at this run's date has closed since", why: "unread is 1, named" },
  { file: "forecast/index.ts", figure: "One", text: "One deal open at this run's date and closed since is", why: "left is 1, named" },
  { file: "historic-pipeline/cohort.ts", figure: "one", text: "one stage mean", why: "one stage listed, the count named stages" },
  { file: "historic-pipeline/probability/index.ts", figure: "one", text: "the one way we could split", why: "one way, the count named ways" },
  { file: "lead-funnel/journey.ts", figure: "two", text: "With two sources", why: "the raised source and one other, named pairSources" },
  { file: "cpq/quoting.ts", figure: "One", text: "discounts", why: "one rep or team flagged, named flagged" },
  { file: "cpq/setup.ts", figure: "one", text: "is one active price rule", why: "one active rule, named active" },
  { file: "current-pipeline/index.ts", figure: "One", text: "One more open deal", why: "one left out, named leftOut" },
  { file: "technical-health/index.ts", figure: "one", text: "one of them a trigger", why: "one trigger among them, named inTriggers" },
  { file: "utilisation/index.ts", figure: "One", text: "One more user", why: "one more user, named n" },
];

/** The exceptions the lint used, each once. */
const excepted = new Set<string>();

function* sources(dir: string): Generator<string> {
  for (const e of readdirSync(dir, { withFileTypes: true })) {
    const p = join(dir, e.name);
    if (e.isDirectory()) {
      if (e.name !== "__tests__") yield* sources(p);
    } else if (e.name.endsWith(".ts")) yield p;
  }
}

/** The kinds of figure the strict check reads as a number of ours (strict.ts WRITTEN_KINDS). */
const NUMERIC = new Set(["number", "percent", "points", "currency", "ratio", "fraction", "duration", "date", "magnitude", "malformed"]);
/** What stands in for a piece put into a template: no letter, digit or figure. */
const PIECE = "\uE000";

/** The figures in a text's fixed words, read as the strict check reads them, with each one's place in the reader's text. */
function figuresIn(parts: readonly string[]): Array<{ raw: string; start: number; end: number; text: string }> {
  const read = extractFigures(parts.join(PIECE));
  return read.figures.filter((f) => NUMERIC.has(f.kind) && !f.raw.includes(PIECE)).map((f) => ({ raw: f.raw, start: f.start, end: f.end, text: read.normalised }));
}

/** Where aside(text, w) sets aside each whole w, as named.ts finds them. */
function asideSpans(text: string, words: readonly string[]): Array<{ start: number; end: number }> {
  const out: Array<{ start: number; end: number }> = [];
  for (const w of words) for (const m of text.matchAll(new RegExp(String.raw`(?<![\w-])${w.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}(?![\w-])`, "g"))) out.push({ start: m.index, end: m.index + w.length });
  return out;
}

type Locals = { said: Set<string>; named: Set<string>; aside: Set<string>; word: Set<string> };

function localsOf(file: ts.SourceFile): Locals {
  const out: Locals = { said: new Set(), named: new Set(), aside: new Set(), word: new Set() };
  for (const s of file.statements) {
    if (!ts.isImportDeclaration(s) || !ts.isStringLiteral(s.moduleSpecifier) || !/(org-words|named)\.ts$/.test(s.moduleSpecifier.text)) continue;
    const b = s.importClause?.namedBindings;
    if (!b || !ts.isNamedImports(b)) continue;
    for (const el of b.elements) {
      const name = (el.propertyName ?? el.name).text;
      if (name === "said" || name === "named" || name === "aside" || name === "word") out[name].add(el.name.text);
    }
  }
  return out;
}

const callee = (n: ts.Node, names: Set<string>): n is ts.CallExpression => ts.isCallExpression(n) && ts.isIdentifier(n.expression) && names.has(n.expression.text);
const isConstantName = (name: string): boolean => /^[A-Z][A-Z0-9_]*$/.test(name) && /[A-Z]/.test(name);

/** The names a named() call's values object gives, by the identifier each value is: `{ limit: LIMIT }` and `{ LIMIT }` both name LIMIT. */
function namedIdentifiers(call: ts.CallExpression): Set<string> {
  const out = new Set<string>();
  const values = call.arguments[1];
  if (!values || !ts.isObjectLiteralExpression(values)) return out;
  for (const p of values.properties) {
    if (ts.isShorthandPropertyAssignment(p)) out.add(p.name.text);
    else if (ts.isPropertyAssignment(p)) {
      let v: ts.Expression = p.initializer;
      // An explicit unit: [LIMIT, "percent"].
      if (ts.isArrayLiteralExpression(v) && v.elements[0]) v = v.elements[0] as ts.Expression;
      if (ts.isIdentifier(v)) out.add(v.text);
    }
  }
  return out;
}

/** The named() calls a text sits inside as their sentence: through templates, choices and groupings, never through another call. */
function enclosingNamed(n: ts.Node, l: Locals): ts.CallExpression[] {
  const out: ts.CallExpression[] = [];
  let at: ts.Node = n;
  for (let p = n.parent; p; at = p, p = p.parent) {
    if (callee(p, l.named) && p.arguments[0] === at) out.push(p);
    else if (callee(p, l.aside) && p.arguments[0] === at) continue;
    else if (ts.isTemplateSpan(p) || ts.isTemplateExpression(p) || ts.isTaggedTemplateExpression(p) || ts.isParenthesizedExpression(p) || ts.isAsExpression(p) || ts.isNonNullExpression(p)) continue;
    else if (ts.isConditionalExpression(p) && p.condition !== at) continue;
    else if (ts.isBinaryExpression(p) && (p.operatorToken.kind === ts.SyntaxKind.QuestionQuestionToken || p.operatorToken.kind === ts.SyntaxKind.BarBarToken || p.operatorToken.kind === ts.SyntaxKind.AmpersandAmpersandToken) && p.left !== at) continue;
    else break;
  }
  return out;
}

/** The said forms that write the numbers they are given (src/engine/said-forms.ts, src/engine/rule.ts). */
const PRINTERS = new Set(["plural", "grouped", "belowNeeded", "moneySaid", "seatsSaid"]);

/** Whether an expression is made of constants and literals alone. */
function onlyConstants(n: ts.Node): boolean {
  if (ts.isIdentifier(n)) return isConstantName(n.text);
  if (ts.isNumericLiteral(n)) return true;
  if (ts.isBinaryExpression(n)) return onlyConstants(n.left) && onlyConstants(n.right);
  if (ts.isParenthesizedExpression(n)) return onlyConstants(n.expression);
  return false;
}

/**
 * The numeric constants a piece prints: an upper-case name of a number,
 * as the piece itself, or as what a said form (plural, grouped) writes;
 * never one only compared with or chosen on. `worked` is true where the
 * piece works the constant out again (LIMIT * 100), which no name can carry.
 */
function printedConstants(e: ts.Expression, checker: ts.TypeChecker, l: Locals): Array<{ name: string; worked: boolean }> {
  const out: Array<{ name: string; worked: boolean }> = [];
  const numeric = (id: ts.Identifier): boolean => {
    const t = checker.getTypeAtLocation(id);
    return (t.flags & ts.TypeFlags.NumberLike) !== 0;
  };
  const visit = (n: ts.Node, worked: boolean): void => {
    if (ts.isIdentifier(n)) {
      if (isConstantName(n.text) && numeric(n)) out.push({ name: n.text, worked });
      return;
    }
    // A sentence said makes inside is read on its own.
    if (ts.isTaggedTemplateExpression(n) && ts.isIdentifier(n.tag) && l.said.has(n.tag.text)) return;
    if (ts.isArrowFunction(n) || ts.isFunctionExpression(n)) return;
    if (ts.isConditionalExpression(n)) return (visit(n.whenTrue, worked), visit(n.whenFalse, worked));
    if (ts.isBinaryExpression(n)) {
      const op = n.operatorToken.kind;
      if (op === ts.SyntaxKind.QuestionQuestionToken || op === ts.SyntaxKind.BarBarToken) return (visit(n.left, worked), visit(n.right, worked));
      if (op === ts.SyntaxKind.AmpersandAmpersandToken) return visit(n.right, worked);
      // Sums with a count of the rule's (flagged.length - MAX_LISTED) are that count, the rule's to name; only constants
      // worked out among themselves (LIMIT * 100, SPAN + 1) are the constant written again.
      if (op === ts.SyntaxKind.PlusToken || op === ts.SyntaxKind.MinusToken || op === ts.SyntaxKind.AsteriskToken || op === ts.SyntaxKind.SlashToken || op === ts.SyntaxKind.PercentToken) return onlyConstants(n) ? (visit(n.left, true), visit(n.right, true)) : undefined;
      // A comparison or any other operator: a choice, never printed.
      return;
    }
    if (ts.isCallExpression(n)) {
      // A said form writes the numbers it is given; any other call (a list's cap, a lookup) is read for what it returns.
      if (ts.isIdentifier(n.expression) && PRINTERS.has(n.expression.text)) for (const a of n.arguments) visit(a, worked);
      return;
    }
    if (ts.isPropertyAccessExpression(n)) return visit(n.expression, worked);
    if (ts.isElementAccessExpression(n)) return visit(n.expression, worked);
    n.forEachChild((c) => visit(c, worked));
  };
  visit(e, false);
  return out;
}

/** A template's fixed parts and its pieces. */
function partsOf(t: ts.TemplateLiteral): { parts: string[]; pieces: ts.Expression[] } {
  if (ts.isNoSubstitutionTemplateLiteral(t)) return { parts: [t.text], pieces: [] };
  return { parts: [t.head.text, ...t.templateSpans.map((s) => s.literal.text)], pieces: t.templateSpans.map((s) => s.expression) };
}

/** The string literals a piece puts in as written, through choices and groupings. */
function literalsOf(e: ts.Expression): Array<ts.StringLiteral | ts.NoSubstitutionTemplateLiteral> {
  if (ts.isStringLiteral(e) || ts.isNoSubstitutionTemplateLiteral(e)) return [e];
  if (ts.isParenthesizedExpression(e)) return literalsOf(e.expression);
  if (ts.isConditionalExpression(e)) return [...literalsOf(e.whenTrue), ...literalsOf(e.whenFalse)];
  if (ts.isBinaryExpression(e) && (e.operatorToken.kind === ts.SyntaxKind.QuestionQuestionToken || e.operatorToken.kind === ts.SyntaxKind.BarBarToken)) return [...literalsOf(e.left), ...literalsOf(e.right)];
  return [];
}

const TEXT_KEYS = new Set(["title", "definition", "exclusions"]);

export function lint(files: readonly string[], exceptions: typeof EXCEPTIONS = EXCEPTIONS): string[] {
  const program = ts.createProgram(files, { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.NodeNext, moduleResolution: ts.ModuleResolutionKind.NodeNext, allowImportingTsExtensions: true, noEmit: true, strict: true, skipLibCheck: true, types: [] });
  const checker = program.getTypeChecker();
  const out: string[] = [];
  for (const path of files) {
    const file = program.getSourceFile(path);
    if (!file) continue;
    const l = localsOf(file);
    const where = (n: ts.Node) => `${relative(ROOT, path)}:${file.getLineAndCharacterOfPosition(n.getStart()).line + 1}`;
    // aside(NAME, w) said on its own of a constant text, as drivers.ts does.
    const asideOf = new Map<string, string[]>();
    const namedOf = new Set<string>();
    const visitAside = (n: ts.Node): void => {
      if (callee(n, l.aside) && ts.isIdentifier(n.arguments[0]!) && n.arguments[1] && ts.isStringLiteral(n.arguments[1])) asideOf.set(n.arguments[0].text, [...(asideOf.get(n.arguments[0].text) ?? []), n.arguments[1].text]);
      // And named(NAME, values), said on its own of a constant text.
      if (callee(n, l.named) && ts.isIdentifier(n.arguments[0]!) && ts.isExpressionStatement(n.parent)) namedOf.add(n.arguments[0].text);
      n.forEachChild(visitAside);
    };
    visitAside(file);

    /** The constants each piece prints, held to the sentence's named values. */
    const constants = (t: ts.Node, pieces: readonly ts.Expression[]): void => {
      const names = new Set(enclosingNamed(t, l).flatMap((c) => [...namedIdentifiers(c)]));
      for (const piece of pieces) {
        for (const c of printedConstants(piece, checker, l)) {
          if (c.worked) out.push(`${where(piece)}: ${c.name} is worked out in the sentence (${piece.getText()}); print a constant of its own and name it`);
          else if (!names.has(c.name)) out.push(`${where(piece)}: ${c.name} is printed but not one of the sentence's named values`);
        }
      }
    };

    /** Lint 2's reading of one text: its fixed words' figures, each set aside or the text named. */
    const text = (e: ts.Expression, asideWords: string[], isNamed: boolean): void => {
      if (ts.isParenthesizedExpression(e) || ts.isAsExpression(e) || ts.isNonNullExpression(e)) return text(e.expression, asideWords, isNamed);
      if (ts.isConditionalExpression(e)) return (text(e.whenTrue, asideWords, isNamed), text(e.whenFalse, asideWords, isNamed));
      if (ts.isArrayLiteralExpression(e)) return e.elements.forEach((x) => (ts.isSpreadElement(x) ? text(x.expression, asideWords, isNamed) : text(x, asideWords, isNamed)));
      if (callee(e, l.aside) && e.arguments[1] && ts.isStringLiteral(e.arguments[1])) return text(e.arguments[0]!, [...asideWords, e.arguments[1].text], isNamed);
      if (callee(e, l.named)) return text(e.arguments[0]!, asideWords, true);
      // A said template is read by the first lint, word() and all.
      if (ts.isTaggedTemplateExpression(e)) return;
      if (ts.isIdentifier(e)) {
        const decl = checker.getSymbolAtLocation(e)?.valueDeclaration;
        if (decl && ts.isVariableDeclaration(decl) && decl.initializer && decl.getSourceFile() === file && (ts.isStringLiteral(decl.initializer) || ts.isTemplateLiteral(decl.initializer) || ts.isCallExpression(decl.initializer))) {
          return text(decl.initializer, [...asideWords, ...(asideOf.get(e.text) ?? [])], isNamed || namedOf.has(e.text));
        }
        return;
      }
      if (!ts.isStringLiteral(e) && !ts.isTemplateLiteral(e)) return;
      const { parts, pieces } = ts.isStringLiteral(e) ? { parts: [e.text], pieces: [] } : partsOf(e);
      if (!isNamed) {
        for (const f of figuresIn(parts)) {
          const spans = asideSpans(f.text, asideWords);
          if (!spans.some((s) => s.start <= f.start && f.end <= s.end)) out.push(`${where(e)}: "${f.raw}" in a title, definition or exclusion, neither named nor set aside`);
        }
      }
      if (pieces.length) constants(e, pieces);
    };

    const visit = (n: ts.Node): void => {
      // Lint 1: every said template.
      if (ts.isTaggedTemplateExpression(n) && ts.isIdentifier(n.tag) && l.said.has(n.tag.text)) {
        const { parts, pieces } = partsOf(n.template);
        for (const f of figuresIn(parts)) {
          // A true count written as a word, in a sentence named with that count: listed, with why (EXCEPTIONS).
          const sentence = parts.join("…");
          if (/\d/.test(f.raw) || !exceptions.some((x) => path.endsWith(x.file) && x.figure === f.raw && sentence.includes(x.text) && enclosingNamed(n, l).length > 0)) out.push(`${where(n)}: "${f.raw}" in said text, neither word() nor written from a named value`);
          else excepted.add(`${relative(ROOT, path)}|${f.raw}|${sentence}`);
        }
        constants(n, pieces);
        // A literal put in as a piece (`${n === 1 ? "that one" : "those"}`) is our fixed text too.
        for (const lit of pieces.flatMap(literalsOf)) {
          for (const f of figuresIn([lit.text])) {
            if (/\d/.test(f.raw) || !exceptions.some((x) => path.endsWith(x.file) && x.figure === f.raw && lit.text.includes(x.text) && enclosingNamed(n, l).length > 0)) out.push(`${where(lit)}: "${f.raw}" in a literal put into said text, neither word() nor written from a named value`);
            else excepted.add(`${relative(ROOT, path)}|${f.raw}|${lit.text}`);
          }
        }
      }
      // Lint 2: a title, a definition, an exclusion.
      if (ts.isPropertyAssignment(n) && (ts.isIdentifier(n.name) || ts.isStringLiteral(n.name)) && TEXT_KEYS.has(n.name.text)) text(n.initializer, [], false);
      // Or one held in a variable of that name, or given to a parameter of that name: `const exclusions = […]`, `base(id, label, unit, definition)`.
      if (ts.isVariableDeclaration(n) && ts.isIdentifier(n.name) && TEXT_KEYS.has(n.name.text) && n.initializer) text(n.initializer, [], false);
      if (ts.isCallExpression(n) && !(ts.isIdentifier(n.expression) && (l.named.has(n.expression.text) || l.aside.has(n.expression.text)))) {
        const params = checker.getResolvedSignature(n)?.getParameters() ?? [];
        n.arguments.forEach((a: ts.Expression, i: number) => {
          if (params[i] && TEXT_KEYS.has(params[i].name)) text(a, [], false);
        });
      }
      n.forEachChild(visit);
    };
    visit(file);
  }
  return out;
}

const FILES = [...sources(DOMAINS)];

test("every figure a rule module writes in its own words is set aside or named (DECISIONS.md 892)", () => {
  const found = lint(FILES);
  if (process.env.STRICT_FIGURES_PRINT === "1") console.log(found.join("\n"));
  assert.deepEqual(found, []);
  // And no exception outlives the sentence it was for.
  const used = [...excepted];
  assert.deepEqual(EXCEPTIONS.filter((x) => !used.some((u) => { const [file, figure, sentence] = u.split("|") as [string, string, string]; return file.endsWith(x.file) && figure === x.figure && sentence.includes(x.text); })).map((x) => `${x.file}: ${x.text}`), []);
});

test("the lints see what they should", () => {
  const dir = mkdtempSync(join(tmpdir(), "strict-figures-"));
  const probe = (body: string): string[] => {
    const path = join(dir, `p${readdirSync(dir).length}.ts`);
    const engine = join(ROOT, "src", "engine");
    writeFileSync(path, `import { said, word } from "${join(engine, "org-words.ts")}";\nimport { aside, named } from "${join(engine, "named.ts")}";\nconst LIMIT = 30;\nconst SHARE = 0.5;\nconst NAME = "Salesforce";\ndeclare const n: number;\n${body}\n`);
    return lint([path]).map((f) => f.replace(/^[^:]+:\d+: /, ""));
  };
  // Lint 1: a said template.
  assert.deepEqual(probe("said`Merge them into one rule.`;"), ['"one" in said text, neither word() nor written from a named value']);
  assert.deepEqual(probe('said`Merge them into ${word("one")} rule.`;'), []);
  assert.deepEqual(probe("said`No segment above 40%.`;"), ['"40%" in said text, neither word() nor written from a named value']);
  assert.deepEqual(probe("said`No segment above ${LIMIT}%.`;"), ["LIMIT is printed but not one of the sentence's named values"]);
  assert.deepEqual(probe("named(said`No segment above ${LIMIT}%.`, { limitPct: LIMIT });"), []);
  assert.deepEqual(probe("named(said`Under ${SHARE * 100}%.`, { n });"), ["SHARE is worked out in the sentence (SHARE * 100); print a constant of its own and name it"]);
  // A count worked out with a constant is the rule's own count, and a constant only compared with prints nothing.
  assert.deepEqual(probe("said`and ${n - LIMIT} more${n > LIMIT ? said`, past the line` : said``}`;"), []);
  assert.deepEqual(probe("said`From ${NAME}.`;"), []);
  // A literal put in as a piece is read too; a true count of one, listed, never a digit.
  assert.deepEqual(probe('said`${n === 1 ? "that one" : "those"}`;'), ['"one" in a literal put into said text, neither word() nor written from a named value']);
  assert.deepEqual(probe("n === 1 ? said`1 case` : said``;"), ['"1" in said text, neither word() nor written from a named value']);
  // Lint 2: a title, a definition, an exclusion, as a property, a variable or a parameter of that name.
  assert.deepEqual(probe('const r = { title: "More than one trigger" };'), ['"one" in a title, definition or exclusion, neither named nor set aside']);
  assert.deepEqual(probe('const r = { title: aside("More than one trigger", "one") };'), []);
  assert.deepEqual(probe('const r = { definition: named("In the last 12 months.", { months: LIMIT }) };'), []);
  assert.deepEqual(probe('const exclusions = ["Objects with one owner"];'), ['"one" in a title, definition or exclusion, neither named nor set aside']);
  assert.deepEqual(probe('const base = (definition: string) => definition;\nbase("Each of the last twelve months");'), ['"twelve months" in a title, definition or exclusion, neither named nor set aside']);
  assert.deepEqual(probe("const r = { exclusions: [`Under ${LIMIT} lines`] };"), ["LIMIT is printed but not one of the sentence's named values"]);
  assert.deepEqual(probe("const r = { exclusions: [named(`Under ${LIMIT} lines`, { limit: LIMIT })] };"), []);
});
