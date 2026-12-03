// Hard limit 3 of the brief (DECISIONS.md 871): the writer stays apart from the
// engine. The tool imports nothing from src/salesforce and nothing in src
// imports the tool, so no engine code path can reach a write.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join, relative, resolve, dirname } from "node:path";

const TOOL = resolve(import.meta.dirname, "..");
const ROOT = resolve(TOOL, "..", "..");
const SRC = join(ROOT, "src");

const files = (dir: string): string[] =>
  readdirSync(dir, { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? (e.name === "node_modules" ? [] : files(join(dir, e.name))) : /\.(ts|mts|js|mjs)$/.test(e.name) ? [join(dir, e.name)] : []));

const specifiers = (file: string): string[] => [...readFileSync(file, "utf8").matchAll(/(?:\bfrom\s*|\bimport\s*\(\s*|\bimport\s+|\brequire\s*\(\s*)["'`]([^"'`]+)["'`]/g)].map((m) => m[1] as string);

test("the seeding tool imports nothing from the engine's Salesforce client", () => {
  for (const file of files(TOOL)) {
    for (const spec of specifiers(file)) {
      if (!spec.startsWith(".")) continue;
      const target = relative(ROOT, resolve(dirname(file), spec));
      assert.ok(!target.startsWith(join("src", "salesforce")), `${relative(ROOT, file)} imports ${spec}`);
      // Only read-only shapes from src/testing may be borrowed; nothing else in src.
      assert.ok(!target.startsWith("src") || target.startsWith(join("src", "testing")), `${relative(ROOT, file)} imports ${spec}`);
    }
  }
});

test("nothing under src imports the tools folder", () => {
  const all = files(SRC);
  assert.ok(all.length > 100);
  for (const file of all) {
    for (const spec of specifiers(file)) {
      if (!spec.startsWith(".")) continue;
      const target = relative(ROOT, resolve(dirname(file), spec));
      assert.ok(!target.startsWith("tools"), `${relative(ROOT, file)} imports ${spec}`);
    }
  }
});

test("the tool spawns only sf, and never asks sf for a token", () => {
  for (const file of files(TOOL).filter((f) => !f.includes("__tests__"))) {
    const text = readFileSync(file, "utf8");
    for (const m of text.matchAll(/\bspawn(?:Sync)?\(\s*["'`]([^"'`]+)["'`]/g)) assert.equal(m[1], "sf", file);
    assert.doesNotMatch(text, /(?<![.\w])exec(?:Sync)?\(|execFile|node:https?|(?<![.\w])fetch\(/, file);
    assert.doesNotMatch(text, /org display|--verbose|accessToken|access_token|sessionId|login|logout|config set/i, file);
  }
});
