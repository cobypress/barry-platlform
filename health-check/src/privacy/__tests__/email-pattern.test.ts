import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { EMAIL_SOURCE, EmailPattern, ScrubEmailPattern } from "../email.ts";
import { Pseudonymiser } from "../pseudonymiser.ts";
import { replaceMarked, scrubMarked, type Marked } from "../../fix/marked.ts";
import { ALL_MODULES } from "../../domains/index.ts";
import { runHealthCheck } from "../../engine/run.ts";
import { runFromRecording, tempDir } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration, loadRecording, syntheticProvider } from "../../testing/replay.ts";
import { buildScaleOrg, FIVE_HUNDRED_USERS, scaled } from "../../testing/scale-org.ts";
import { Simulator } from "../../testing/simulator.ts";
import { AS_OF, CONNECTED_USER } from "../../testing/synthetic-org.ts";

// The scrub's email step scans in linear time and matches exactly what the
// pattern it replaced matched, text and offset (DECISIONS.md 850). The old
// pattern is kept here, run by the backtracking engine, as the reference.

const OLD = new RegExp(EMAIL_SOURCE, "g");
type Hit = readonly [string, number];
const hits = (re: RegExp, text: string): Hit[] => [...text.matchAll(re)].map((m) => [m[0], m.index] as const);
const NEW = new EmailPattern();
/** Each text where the two differ, with both lists. Only the new matching more would be allowed, and none is expected. */
function differences(texts: Iterable<string>): Array<{ text: string; old: Hit[]; now: Hit[] }> {
  const out: Array<{ text: string; old: Hit[]; now: Hit[] }> = [];
  for (const text of texts) {
    const old = hits(OLD, text);
    const now = hits(NEW, text);
    if (JSON.stringify(old) !== JSON.stringify(now)) out.push({ text, old, now });
  }
  return out;
}

describe("the scrub's email step (DECISIONS.md 850)", () => {
  // Each with what the old pattern found, so the table reads on its own.
  const CASES: Array<[string, string[]]> = [
    ["jane.doe@example.com", ["jane.doe@example.com"]],
    ["jane+sales@example.com", ["jane+sales@example.com"]],
    ["mary-ann_o%x@my-host.example.com", ["mary-ann_o%x@my-host.example.com"]],
    ["ops@eu.mail.example.co.uk", ["ops@eu.mail.example.co.uk"]],
    ["JANE.DOE@EXAMPLE.COM", ["JANE.DOE@EXAMPLE.COM"]],
    ["Write to jane@example.com.", ["jane@example.com"]],
    ["jane@example.com, then", ["jane@example.com"]],
    ["(jane@example.com)", ["jane@example.com"]],
    ["<jane@example.com>", ["jane@example.com"]],
    ['"jane@example.com"', ["jane@example.com"]],
    ["'jane@example.com'", ["jane@example.com"]],
    ["[jane@example.com]", ["jane@example.com"]],
    ["a@b.c_x@d.e", ["a@b.c", "_x@d.e"]],
    ["a@b.cc.d@e.f", ["a@b.cc.d"]],
    ["jo@example.com;al@example.com", ["jo@example.com", "al@example.com"]],
    ["jo@example.comal@example.com", ["jo@example.comal"]],
    ["a@b", []],
    ["@name", []],
    ["name@", []],
    ["v2@3x", []],
    ["a@b.", []],
    ["a@.b", []],
    ["a@b..c", []],
    ["a@b.c..d", ["a@b.c"]],
    ["..a@b.c", ["..a@b.c"]],
    ["a@@b.c", []],
    ["é@b.c", []],
    ["xé@b.c", []],
    ["jöe@b.c", ["e@b.c"]],
    ["", []],
  ];
  test("the hand cases match as before, text and offset", () => {
    for (const [text, expected] of CASES) {
      assert.deepEqual(hits(OLD, text).map(([m]) => m), expected, `the reference on ${JSON.stringify(text)}`);
      assert.deepEqual(hits(NEW, text), hits(OLD, text), JSON.stringify(text));
    }
  });

  test("200,000 generated strings, biased to the pattern's characters, match as before", () => {
    // A fixed seed, so a failure is the same failure on every machine.
    let seed = 850;
    const random = (): number => {
      seed = (seed + 0x6d2b79f5) | 0;
      let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
    // Mostly what the pattern reads, "@" and "." often, and a little of what it doesn't.
    // Pieces as well as characters, so a good share of the strings hold an address or nearly do.
    const ALPHABET = ["a", "b", "Z", "0", "9", "-", "_", "%", "+", ".", "@", " ", ",", "(", '"', "é", "\n", "ab", "x.y", "a@b", "@b.c", "a@b.c", "..", "--"];
    let withHit = 0;
    const texts = function* () {
      for (let n = 0; n < 200_000; n++) {
        const length = Math.floor(random() * 16);
        let text = "";
        for (let i = 0; i < length; i++) text += ALPHABET[Math.floor(random() * ALPHABET.length)];
        yield text;
      }
    };
    const generated = [...texts()];
    for (const text of generated) if (hits(OLD, text).length > 0) withHit++;
    assert.deepEqual(differences(generated).slice(0, 5), []);
    // Enough of them hold an address for the equality to mean something.
    assert.ok(withHit > 50_000, `only ${withHit} generated strings held an address`);
    console.log(`generated: ${generated.length} strings, ${withHit} with an address, no difference`);
  });

  test("every text the synthetic org's runs scrub matches as before", async () => {
    // What the email step reads (after the known names), and what the scrub was given (before them): the
    // synthetic org's addresses are all known names, so the second is where its addresses are.
    const read = new Set<string>();
    const given = new Set<string>();
    class Given extends RegExp {
      exec(input: string): RegExpExecArray | null {
        given.add(String(input));
        this.lastIndex = 0;
        return null;
      }
    }
    // The scrub's step is the union scan since DECISIONS.md 854: it is what reads them.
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
    const withAddress = (texts: Set<string>): number => [...texts].filter((t) => hits(OLD, t).length > 0).length;
    console.log(`synthetic org: the email step read ${read.size} texts (${withAddress(read)} with an address); the scrub was given ${given.size} (${withAddress(given)} with an address)`);
    assert.ok(read.size > 1000, `the runs scrubbed only ${read.size} texts`);
    assert.deepEqual(differences(read).slice(0, 5), []);
    assert.deepEqual(differences(given).slice(0, 5), []);
    // The engine scrubs what it writes, which already holds tokens, so none of those holds an address: the
    // recording's every string, the org's own text with its users' addresses, is matched as well.
    const recorded = new Set<string>();
    const walk = (v: unknown): void => {
      if (typeof v === "string") recorded.add(v);
      else if (Array.isArray(v)) v.forEach(walk);
      else if (v && typeof v === "object") Object.values(v).forEach(walk);
    };
    walk(loadRecording());
    console.log(`synthetic org: the recording holds ${recorded.size} distinct strings (${withAddress(recorded)} with an address)`);
    assert.ok(withAddress(recorded) > 0, "the recording held no address");
    assert.deepEqual(differences(recorded).slice(0, 5), []);
    // The union scan (854) matches as 850 on every one of them too, which is why no recorded hash moves.
    const unionDiffers = [...read, ...given, ...recorded].filter((t) => JSON.stringify(hits(new ScrubEmailPattern(), t)) !== JSON.stringify(hits(OLD, t)));
    assert.deepEqual(unionDiffers.slice(0, 5), []);
  });

  test("marks carried through the scrub come out as they did", () => {
    const p = new Pseudonymiser();
    p.label("user", "005000000000001AAA", "Alex Morgan", ["alex.morgan@example.com"]);
    const texts: Marked[] = [
      { text: "Owner ops_team@example.com runs the flow", spans: [{ start: 6, end: 26 }] },
      { text: "Flow Lead_Router_jo@example.com_v2 by alex.morgan@example.com", spans: [{ start: 5, end: 34 }] },
      { text: "a@b.c_x@d.e and ____ then", spans: [{ start: 0, end: 5 }, { start: 16, end: 20 }] },
      { text: "Rule jo@example.com", spans: [{ start: 2, end: 10 }] },
    ];
    for (const m of texts) {
      const old = replaceMarked(m, OLD, () => "[[email]]", true, true);
      assert.deepEqual(replaceMarked(m, NEW, () => "[[email]]", true, true), old, m.text);
      assert.ok(scrubMarked(m, p).text.includes("[[email]]") || !hits(OLD, m.text).length);
    }
  });

  test("the worst cases take a moment, not seconds", () => {
    // The old pattern took about a second on 50,000 of the first five and twenty on 200,000.
    const WORST: Record<string, string> = { underscores: "_", dots: ".", letters: "a", digits: "7", '"a.b"': "a.b", '"a@"': "a@", '"@"': "@" };
    const pattern = new Pseudonymiser().scrubSteps().at(-1)![0];
    const times: string[] = [];
    for (const length of [50_000, 500_000]) {
      for (const [name, unit] of Object.entries(WORST)) {
        const text = unit.repeat(Math.ceil(length / unit.length)).slice(0, length);
        const start = performance.now();
        text.replace(pattern, () => "[[email]]");
        const ms = performance.now() - start;
        times.push(`${name} ${length}: ${ms.toFixed(1)} ms`);
        // Well under a tenth of a second on a quiet machine; a second leaves room for a loaded one.
        assert.ok(ms < 1000, `${name} at ${length} characters took ${ms.toFixed(0)} ms`);
      }
    }
    console.log(times.join("\n"));
  });
});
