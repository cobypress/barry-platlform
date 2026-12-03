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
// A figure is "written from a named value" only where the sentence is named
// with a constant of that very value (DECISIONS.md 895): the lint works each
// constant out, so a named() that carries something else satisfies nothing. A
// constant is any number the code fixes, upper-case or not. word() is never a
// count's: one inside a branch chosen by comparing a count with its own value
// (`n === 1 ? word("one") : …`) is refused. An evidence note and a metric's
// assumptions are read as a title is.
//
// An exception is allowed only for a figure the lint can't tell from a word (a
// true count written as a word), each listed below with why, and only in a
// sentence named with the value the entry says.

const ROOT = fileURLToPath(new URL("../../..", import.meta.url));
const DOMAINS = join(ROOT, "src", "domains");

/**
 * A number word the lint can't tell from a word of ours: a true count, in a
 * sentence named with that count (only a word: a digit is always written from
 * a value). By file, the word, a piece of the sentence's fixed text, and why.
 */
export const EXCEPTIONS: ReadonlyArray<{ file: string; figure: string; text: string; value: string; why: string }> = [
  // The sum before adjustment, which is 0 on this branch.
  { file: "forecast/index.ts", figure: "zero", text: "all zero before adjustment", value: "before", why: "the Commit rows' sum before adjustment, 0 on this branch" },
  // True counts of one (or two), on the branch where the count is that, each named with that count.
  { file: "forecast/index.ts", figure: "One", text: "One deal open at this run's date has closed since", value: "unread", why: "unread is 1 on this branch" },
  { file: "forecast/index.ts", figure: "One", text: "One deal open at this run's date and closed since is", value: "left", why: "left is 1 on this branch" },
  { file: "historic-pipeline/cohort.ts", figure: "one", text: "one stage mean", value: "stages", why: "one stage listed on this branch" },
  { file: "historic-pipeline/index.ts", figure: "one", text: "that one", value: "unflagged", why: "one unflagged stage on this branch" },
  { file: "historic-pipeline/probability/index.ts", figure: "one", text: "the one way we could split", value: "ways", why: "one way on this branch" },
  { file: "lead-funnel/journey.ts", figure: "two", text: "With two sources", value: "pairSources", why: "the raised source and the one other, 2 on this branch" },
  { file: "cpq/quoting.ts", figure: "One", text: "discounts", value: "flagged", why: "one rep or team flagged on this branch" },
  { file: "cpq/setup.ts", figure: "one", text: "is one active price rule", value: "active", why: "one active rule on this branch" },
  { file: "current-pipeline/index.ts", figure: "One", text: "One more open deal", value: "leftOut", why: "one left out on this branch" },
  { file: "technical-health/index.ts", figure: "one", text: "one of them a trigger", value: "inTriggers", why: "one trigger among them on this branch" },
  { file: "utilisation/index.ts", figure: "One", text: "One more user", value: "n", why: "one more user on this branch" },
];

/**
 * A word() on a branch chosen by a count of its own value that isn't that count:
 * by file, the word, a piece of the sentence it sits in, and why.
 */
export const WORD_ON_COUNT: ReadonlyArray<{ file: string; word: string; text: string; why: string }> = [
  { file: "lead-funnel/journey.ts", word: "one", text: "difference seen from", why: "\"one difference seen from one side\": the gap between the two sources, said once; the count on the branch is the other sources (1), named pairSources beside it" },
];

/** The exceptions the lint used, each once. */
const excepted = new Set<string>();
const usedOnCount = new Set<string>();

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
function figuresIn(parts: readonly string[]): Array<{ raw: string; start: number; end: number; text: string; value: number | undefined }> {
  const read = extractFigures(parts.join(PIECE));
  return read.figures.filter((f) => NUMERIC.has(f.kind) && !f.raw.includes(PIECE)).map((f) => ({ raw: f.raw, start: f.start, end: f.end, text: read.normalised, value: f.value }));
}

/** The number a constant expression fixes, worked out as the code would: a literal, a const of one, sums and Math.round of them. Null for anything a run decides. */
function constValue(e: ts.Expression, checker: ts.TypeChecker, depth = 0): number | null {
  if (depth > 12) return null;
  if (ts.isNumericLiteral(e)) return Number(e.text.replace(/_/g, ""));
  if (ts.isParenthesizedExpression(e) || ts.isAsExpression(e) || ts.isNonNullExpression(e)) return constValue(e.expression, checker, depth + 1);
  if (ts.isPrefixUnaryExpression(e) && e.operator === ts.SyntaxKind.MinusToken) {
    const v = constValue(e.operand, checker, depth + 1);
    return v === null ? null : -v;
  }
  if (ts.isIdentifier(e)) {
    let symbol = checker.getSymbolAtLocation(e);
    if (symbol && symbol.flags & ts.SymbolFlags.Alias) symbol = checker.getAliasedSymbol(symbol);
    const d = symbol?.valueDeclaration;
    if (!d || !ts.isVariableDeclaration(d) || !d.initializer || !ts.isVariableDeclarationList(d.parent) || !(d.parent.flags & ts.NodeFlags.Const)) return null;
    return constValue(d.initializer, checker, depth + 1);
  }
  if (ts.isBinaryExpression(e)) {
    const [a, b] = [constValue(e.left, checker, depth + 1), constValue(e.right, checker, depth + 1)];
    if (a === null || b === null) return null;
    switch (e.operatorToken.kind) {
      case ts.SyntaxKind.PlusToken: return a + b;
      case ts.SyntaxKind.MinusToken: return a - b;
      case ts.SyntaxKind.AsteriskToken: return a * b;
      case ts.SyntaxKind.SlashToken: return a / b;
      default: return null;
    }
  }
  if (ts.isCallExpression(e) && e.getText().startsWith("Math.round(") && e.arguments.length === 1) {
    const v = constValue(e.arguments[0]!, checker, depth + 1);
    return v === null ? null : Math.round(v);
  }
  return null;
}

/** The number words word() may wrap, by value, so a branch on a count can be matched to the word it chooses. */
const WORD_VALUE: Readonly<Record<string, number>> = { one: 1, two: 2, three: 3, four: 4, five: 5, twice: 2, "that one": 1, half: 0.5 };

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

/**
 * What a named() call's values object gives: the names (each value's own
 * identifier and its key, so `{ limit: LIMIT }` gives both), and the numbers
 * of those that are constants, worked out.
 */
function namedValues(call: ts.CallExpression, checker: ts.TypeChecker): { names: Set<string>; numbers: number[] } {
  const out = { names: new Set<string>(), numbers: [] as number[] };
  const values = call.arguments[1];
  if (!values || !ts.isObjectLiteralExpression(values)) return out;
  for (const p of values.properties) {
    let v: ts.Expression | null = null;
    if (ts.isShorthandPropertyAssignment(p)) (out.names.add(p.name.text), (v = p.name));
    else if (ts.isPropertyAssignment(p)) {
      v = p.initializer;
      // An explicit unit: [LIMIT, "percent"].
      if (ts.isArrayLiteralExpression(v) && v.elements[0]) v = v.elements[0] as ts.Expression;
      out.names.add(p.name.getText());
      if (ts.isIdentifier(v)) out.names.add(v.text);
    }
    const n = v ? constValue(v, checker) : null;
    if (n !== null) out.numbers.push(n);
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

/** The said forms that write the numbers they are given (src/engine/said-forms.ts, src/engine/rule.ts): belowMinimum's noun among them, which may hold a constant (DECISIONS.md 898). */
const PRINTERS = new Set(["plural", "grouped", "belowNeeded", "belowMinimum", "moneySaid", "seatsSaid"]);

/** Whether an expression is made of constants and literals alone. */
function onlyConstants(n: ts.Node, checker: ts.TypeChecker): boolean {
  if (ts.isIdentifier(n)) return constValue(n, checker) !== null;
  if (ts.isNumericLiteral(n)) return true;
  if (ts.isBinaryExpression(n)) return onlyConstants(n.left, checker) && onlyConstants(n.right, checker);
  if (ts.isParenthesizedExpression(n)) return onlyConstants(n.expression, checker);
  return false;
}

/**
 * The numeric constants a piece prints: a name of a number the code fixes (any case),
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
      if (numeric(n) && constValue(n, checker) !== null) out.push({ name: n.text, worked });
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
      if (op === ts.SyntaxKind.PlusToken || op === ts.SyntaxKind.MinusToken || op === ts.SyntaxKind.AsteriskToken || op === ts.SyntaxKind.SlashToken || op === ts.SyntaxKind.PercentToken) return onlyConstants(n, checker) ? (visit(n.left, true), visit(n.right, true)) : undefined;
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

// The texts read as a title is: a finding's title, a metric's definition, exclusions and assumptions, an evidence note.
const TEXT_KEYS = new Set(["title", "definition", "exclusions", "assumptions", "note"]);

export function lint(files: readonly string[], exceptions: typeof EXCEPTIONS = EXCEPTIONS): string[] {
  const program = ts.createProgram(files, { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.NodeNext, moduleResolution: ts.ModuleResolutionKind.NodeNext, allowImportingTsExtensions: true, noEmit: true, strict: true, skipLibCheck: true, types: [] });
  const checker = program.getTypeChecker();
  const out: string[] = [];
  for (const path of files) {
    const file = program.getSourceFile(path);
    if (!file) continue;
    const l = localsOf(file);
    const at = relative(ROOT, path);
    const where = (n: ts.Node) => `${at}:${file.getLineAndCharacterOfPosition(n.getStart()).line + 1}`;
    // aside(NAME, w) and named(NAME, values) said on their own of a constant text, as drivers.ts does.
    const asideOf = new Map<string, string[]>();
    const namedOf = new Map<string, ts.CallExpression[]>();
    const visitAside = (n: ts.Node): void => {
      if (callee(n, l.aside) && ts.isIdentifier(n.arguments[0]!) && n.arguments[1] && ts.isStringLiteral(n.arguments[1])) asideOf.set(n.arguments[0].text, [...(asideOf.get(n.arguments[0].text) ?? []), n.arguments[1].text]);
      if (callee(n, l.named) && ts.isIdentifier(n.arguments[0]!) && ts.isExpressionStatement(n.parent)) namedOf.set(n.arguments[0].text, [...(namedOf.get(n.arguments[0].text) ?? []), n]);
      n.forEachChild(visitAside);
    };
    visitAside(file);

    /** The named values a text is said with: its own named() calls, and those said apart of the constant holding it. */
    const valuesOf = (calls: readonly ts.CallExpression[]) => {
      const all = calls.map((c) => namedValues(c, checker));
      return { names: new Set(all.flatMap((v) => [...v.names])), numbers: all.flatMap((v) => v.numbers) };
    };

    /** The constants each piece prints, held to the sentence's named values. */
    const constants = (pieces: readonly ts.Expression[], names: ReadonlySet<string>): void => {
      for (const piece of pieces) {
        for (const c of printedConstants(piece, checker, l)) {
          if (c.worked) out.push(`${where(piece)}: ${c.name} is worked out in the sentence (${piece.getText()}); print a constant of its own and name it`);
          else if (!names.has(c.name)) out.push(`${where(piece)}: ${c.name} is printed but not one of the sentence's named values`);
        }
      }
    };

    /**
     * One run of fixed words: each figure set aside, or written from a named
     * constant of its value, or a listed true count in a sentence named with it.
     * A digit in said text is never fixed: it is written from a value.
     */
    const fixed = (node: ts.Node, parts: readonly string[], kind: "said" | "piece" | "text", values: { names: ReadonlySet<string>; numbers: readonly number[] }, asideWords: readonly string[] = []): void => {
      const sentence = parts.join("…");
      for (const f of figuresIn(parts)) {
        if (asideSpans(f.text, asideWords).some((s) => s.start <= f.start && f.end <= s.end)) continue;
        const digit = /\d/.test(f.raw);
        if (!(digit && kind !== "text") && f.value !== undefined && values.numbers.some((v) => Math.abs(v - f.value!) < 1e-9)) continue;
        const listed = !digit && exceptions.find((x) => path.endsWith(x.file) && x.figure === f.raw && sentence.includes(x.text) && values.names.has(x.value));
        if (listed) {
          excepted.add(`${at}|${f.raw}|${sentence}`);
          continue;
        }
        const named = values.names.size > 0 ? `; no named value is ${f.value}` : "";
        out.push(
          kind === "said" ? `${where(node)}: "${f.raw}" in said text, neither word() nor written from a named value${named}`
          : kind === "piece" ? `${where(node)}: "${f.raw}" in a literal put into said text, neither word() nor written from a named value${named}`
          : `${where(node)}: "${f.raw}" in a title, definition, exclusion, assumption or note, neither set aside nor named with its value${named}`,
        );
      }
    };

    /** Lint 2's reading of one text, as it is set aside and named. */
    const text = (e: ts.Expression, asideWords: string[], calls: ts.CallExpression[]): void => {
      if (ts.isParenthesizedExpression(e) || ts.isAsExpression(e) || ts.isNonNullExpression(e)) return text(e.expression, asideWords, calls);
      if (ts.isConditionalExpression(e)) return (text(e.whenTrue, asideWords, calls), text(e.whenFalse, asideWords, calls));
      if (ts.isBinaryExpression(e) && (e.operatorToken.kind === ts.SyntaxKind.QuestionQuestionToken || e.operatorToken.kind === ts.SyntaxKind.BarBarToken)) return (text(e.left, asideWords, calls), text(e.right, asideWords, calls));
      if (ts.isArrayLiteralExpression(e)) return e.elements.forEach((x) => (ts.isSpreadElement(x) ? text(x.expression, asideWords, calls) : text(x, asideWords, calls)));
      if (callee(e, l.aside) && e.arguments[1] && ts.isStringLiteral(e.arguments[1])) return text(e.arguments[0]!, [...asideWords, e.arguments[1].text], calls);
      if (callee(e, l.named)) return text(e.arguments[0]!, asideWords, [...calls, e]);
      // A said template is read by the first lint, word() and all.
      if (ts.isTaggedTemplateExpression(e)) return;
      if (ts.isIdentifier(e)) {
        const decl = checker.getSymbolAtLocation(e)?.valueDeclaration;
        if (decl && ts.isVariableDeclaration(decl) && decl.initializer && decl.getSourceFile() === file && (ts.isStringLiteral(decl.initializer) || ts.isTemplateLiteral(decl.initializer) || ts.isCallExpression(decl.initializer) || ts.isArrayLiteralExpression(decl.initializer))) {
          return text(decl.initializer, [...asideWords, ...(asideOf.get(e.text) ?? [])], [...calls, ...(namedOf.get(e.text) ?? [])]);
        }
        return;
      }
      if (!ts.isStringLiteral(e) && !ts.isTemplateLiteral(e)) return;
      const { parts, pieces } = ts.isStringLiteral(e) ? { parts: [e.text], pieces: [] } : partsOf(e);
      const values = valuesOf(calls);
      fixed(e, parts, "text", values, asideWords);
      if (pieces.length) constants(pieces, values.names);
    };

    /** A word() on a branch chosen by comparing a count with the word's own value: a count set aside, never a word of ours. */
    const onCount = (call: ts.CallExpression): boolean => {
      const arg = call.arguments[0];
      const value = arg && (ts.isStringLiteral(arg) || ts.isNoSubstitutionTemplateLiteral(arg)) ? WORD_VALUE[arg.text.toLowerCase()] : undefined;
      if (value === undefined) return false;
      const compares = (c: ts.Node): boolean => {
        let hit = false;
        const look = (n: ts.Node): void => {
          if (ts.isBinaryExpression(n) && [ts.SyntaxKind.EqualsEqualsEqualsToken, ts.SyntaxKind.ExclamationEqualsEqualsToken, ts.SyntaxKind.EqualsEqualsToken, ts.SyntaxKind.ExclamationEqualsToken, ts.SyntaxKind.LessThanToken, ts.SyntaxKind.GreaterThanToken, ts.SyntaxKind.LessThanEqualsToken, ts.SyntaxKind.GreaterThanEqualsToken].includes(n.operatorToken.kind)) {
            for (const side of [n.left, n.right]) if (constValue(side, checker) === value) hit = true;
          }
          n.forEachChild(look);
        };
        look(c);
        return hit;
      };
      let from: ts.Node = call;
      for (let p = call.parent; p && !ts.isFunctionLike(p) && !ts.isSourceFile(p); from = p, p = p.parent) {
        if (ts.isConditionalExpression(p) && p.condition !== from && compares(p.condition)) return true;
        if (ts.isIfStatement(p) && p.expression !== from && compares(p.expression)) return true;
      }
      return false;
    };

    /** A word() on a count's branch listed in WORD_ON_COUNT, by the said text around it. */
    const onCountListed = (call: ts.CallExpression): boolean => {
      let t: ts.Node | undefined = call.parent;
      while (t && !ts.isTaggedTemplateExpression(t)) t = t.parent;
      const sentence = t && ts.isTaggedTemplateExpression(t) ? partsOf(t.template).parts.join("…") : "";
      const w = (call.arguments[0] as ts.StringLiteral).text;
      const hit = WORD_ON_COUNT.find((x) => path.endsWith(x.file) && x.word === w && sentence.includes(x.text));
      if (hit) usedOnCount.add(`${hit.file}|${hit.text}`);
      return hit !== undefined;
    };

    const visit = (n: ts.Node): void => {
      // Lint 1: every said template.
      if (ts.isTaggedTemplateExpression(n) && ts.isIdentifier(n.tag) && l.said.has(n.tag.text)) {
        const { parts, pieces } = partsOf(n.template);
        const values = valuesOf(enclosingNamed(n, l));
        fixed(n, parts, "said", values);
        constants(pieces, values.names);
        // A literal put in as a piece (`${n === 1 ? "that one" : "those"}`) is our fixed text too.
        for (const lit of pieces.flatMap(literalsOf)) fixed(lit, [lit.text], "piece", values);
      }
      if (callee(n, l.word) && onCount(n) && !onCountListed(n)) out.push(`${where(n)}: word(${n.arguments[0]!.getText()}) on a branch chosen by that count: it is the count, so name it`);
      // Lint 2: a title, a definition, an exclusion, an assumption, a note.
      if (ts.isPropertyAssignment(n) && (ts.isIdentifier(n.name) || ts.isStringLiteral(n.name)) && TEXT_KEYS.has(n.name.text)) text(n.initializer, [], []);
      // Or one held in a variable of that name, or given to a parameter of that name: `const exclusions = […]`, `base(id, label, unit, definition)`.
      if (ts.isVariableDeclaration(n) && ts.isIdentifier(n.name) && TEXT_KEYS.has(n.name.text) && n.initializer) text(n.initializer, [], []);
      if (ts.isCallExpression(n) && !(ts.isIdentifier(n.expression) && (l.named.has(n.expression.text) || l.aside.has(n.expression.text)))) {
        const params = checker.getResolvedSignature(n)?.getParameters() ?? [];
        n.arguments.forEach((a: ts.Expression, i: number) => {
          if (params[i] && TEXT_KEYS.has(params[i].name)) text(a, [], []);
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
  assert.deepEqual(WORD_ON_COUNT.filter((x) => !usedOnCount.has(`${x.file}|${x.text}`)).map((x) => x.file), []);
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
  const SAID = '"one" in said text, neither word() nor written from a named value';
  const TEXT = (f: string, v?: number) => `"${f}" in a title, definition, exclusion, assumption or note, neither set aside nor named with its value${v === undefined ? "" : `; no named value is ${v}`}`;
  // Lint 1: a said template.
  assert.deepEqual(probe("said`Merge them into one rule.`;"), [SAID]);
  assert.deepEqual(probe('said`Merge them into ${word("one")} rule.`;'), []);
  assert.deepEqual(probe("said`No segment above 40%.`;"), ['"40%" in said text, neither word() nor written from a named value']);
  assert.deepEqual(probe("said`No segment above ${LIMIT}%.`;"), ["LIMIT is printed but not one of the sentence's named values"]);
  assert.deepEqual(probe("named(said`No segment above ${LIMIT}%.`, { limitPct: LIMIT });"), []);
  assert.deepEqual(probe("named(said`Under ${SHARE * 100}%.`, { n });"), ["SHARE is worked out in the sentence (SHARE * 100); print a constant of its own and name it"]);
  // A threshold written as a word passes only named with a constant of its value.
  assert.deepEqual(probe("const HALF_PCT = SHARE * 100;\nnamed(said`More than half of them.`, { halfPct: HALF_PCT });"), []);
  assert.deepEqual(probe("named(said`More than half of them.`, { limit: LIMIT });"), ['"half" in said text, neither word() nor written from a named value; no named value is 50']);
  // A count worked out with a constant is the rule's own count, and a constant only compared with prints nothing.
  assert.deepEqual(probe("said`and ${n - LIMIT} more${n > LIMIT ? said`, past the line` : said``}`;"), []);
  assert.deepEqual(probe("said`From ${NAME}.`;"), []);
  // A literal put in as a piece is read too; a true count of one, listed, never a digit.
  assert.deepEqual(probe('said`${n === 1 ? "that one" : "those"}`;'), ['"one" in a literal put into said text, neither word() nor written from a named value']);
  assert.deepEqual(probe("n === 1 ? said`1 case` : said``;"), ['"1" in said text, neither word() nor written from a named value']);
  // Lint 2: a title, a definition, an exclusion, as a property, a variable or a parameter of that name.
  assert.deepEqual(probe('const r = { title: "More than one trigger" };'), [TEXT("one")]);
  assert.deepEqual(probe('const r = { title: aside("More than one trigger", "one") };'), []);
  assert.deepEqual(probe('const r = { definition: named("In the last 30 days.", { days: LIMIT }) };'), []);
  assert.deepEqual(probe('const exclusions = ["Objects with one owner"];'), [TEXT("one")]);
  assert.deepEqual(probe('const base = (definition: string) => definition;\nbase("Each of the last twelve months");'), [TEXT("twelve months")]);
  assert.deepEqual(probe("const r = { exclusions: [`Under ${LIMIT} lines`] };"), ["LIMIT is printed but not one of the sentence's named values"]);
  assert.deepEqual(probe("const r = { exclusions: [named(`Under ${LIMIT} lines`, { limit: LIMIT })] };"), []);
});

// The six the review wrote against 892's lints (DECISIONS.md 895), each refused.
test("the review's six breaches each fail the lints", () => {
  const dir = mkdtempSync(join(tmpdir(), "strict-figures-review-"));
  const engine = join(ROOT, "src", "engine");
  const head = `import { said, word } from "${join(engine, "org-words.ts")}";\nimport { aside, named } from "${join(engine, "named.ts")}";\nconst STALE_DAYS = 45;\ndeclare const n: number;\ndeclare const other: number;\n`;
  const slips: Record<string, string> = {
    "an exclusion named with an unrelated value": 'export const c = { exclusions: [named("Leads created in the last 30 days", { other })] };',
    "a count written as a word on its branch, set aside": 'export const d = said`${n === 2 ? word("two") : n} rules overlap.`;',
    "a lower-case local threshold printed, never named": "const staleDays = 30;\nexport const e = said`No activity in ${staleDays} days.`;",
    "an evidence note with a bare figure": 'export const f = { note: "Leads older than 30 days" };',
    "a definition named with a constant of another value": 'export const g = { definition: named("Cases in each of the last twelve months.", { staleDays: STALE_DAYS }) };',
    "a metric assumption with a number word": 'export const h = { assumptions: ["Deals in one stage only"] };',
  };
  const found = Object.entries(slips).map(([slip, body], i) => {
    const path = join(dir, `slip${i}.ts`);
    writeFileSync(path, `${head}${body}\n`);
    return [slip, lint([path]).map((f) => f.replace(/^[^:]+:\d+: /, ""))] as const;
  });
  assert.deepEqual(Object.fromEntries(found), {
    "an exclusion named with an unrelated value": ['"30 days" in a title, definition, exclusion, assumption or note, neither set aside nor named with its value; no named value is 30'],
    "a count written as a word on its branch, set aside": ['word("two") on a branch chosen by that count: it is the count, so name it'],
    "a lower-case local threshold printed, never named": ["staleDays is printed but not one of the sentence's named values"],
    "an evidence note with a bare figure": ['"30 days" in a title, definition, exclusion, assumption or note, neither set aside nor named with its value'],
    "a definition named with a constant of another value": ['"twelve months" in a title, definition, exclusion, assumption or note, neither set aside nor named with its value; no named value is 12'],
    "a metric assumption with a number word": ['"one" in a title, definition, exclusion, assumption or note, neither set aside nor named with its value'],
  });
  // And the review's two plain breaches, as before.
  const plain = join(dir, "plain.ts");
  writeFileSync(plain, `${head}export const a = said\`Leads with no activity in 30 days are stale.\`;\nexport const b = said\`Merge the two rules.\`;\n`);
  assert.deepEqual(lint([plain]).map((f) => f.replace(/^[^:]+:\d+: /, "")), ['"30 days" in said text, neither word() nor written from a named value', '"two" in said text, neither word() nor written from a named value']);
});
