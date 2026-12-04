import { said, spansIfCurrent, type MarkedSentence } from "../engine/org-words.ts";
import type { BuiltReport } from "../narrative/sections.ts";
import { DigestProbability, NAMED_PEOPLE_SENTENCE, PROBABILITY_NOT_STATED, type DigestProbabilityStage, type PROBABILITY_FIGURES, type SentenceOrgWords } from "../schemas/digest.ts";
import { checkedByCode, type Finding } from "../schemas/index.ts";
import { HISTORY_TOO_RECENT_START, historyTooRecentUnlock, saidNumbers } from "./paths.ts";

// The digest's `probability` block (DECISIONS.md 845): each stage's probability
// in Salesforce against how often the deals that reached it were won (706),
// served for the first time, on a check made by code only, as the path insights
// are (758). The rule raises one finding for every stage it names, so its one
// summary is cut here into a sentence per stage, by structure and never by
// guess: a stage's sentence starts at the org's span that is that stage's label,
// directly followed by " is set to N% in Salesforce."; the last ends where our
// closing note starts, outside every span. The rule itself is unchanged. A cut
// that isn't exact serves the whole summary unmarked, and a sentence whose
// numbers aren't exactly the ones the finding's facts name is served unmarked,
// so the checked digest withholds either, and never holds the run for it. Built
// from the stored finding, which nothing else built from the report reads, so
// the block moves no finding, score, plan or document.

type Figure = { name: (typeof PROBABILITY_FIGURES)[number]; value: number };
type NotStatedKind = (typeof PROBABILITY_NOT_STATED)[number];
type Span = { start: number; end: number };

const ENGINE_WORDS: SentenceOrgWords = { orgWordsMarked: true, orgWords: [] };
const marked = (text: string, held: MarkedSentence | undefined): SentenceOrgWords | undefined => {
  const spans = spansIfCurrent(text, held);
  return spans ? { orgWordsMarked: true, orgWords: spans } : undefined;
};
const asMarks = (spans: Span[]): SentenceOrgWords => ({ orgWordsMarked: true, orgWords: spans });
/** A stage is the org's word whole. */
const stageWords = (stage: string): SentenceOrgWords | null => (stage.length > 0 ? { orgWordsMarked: true, orgWords: [{ start: 0, end: stage.length }] } : null);

/** The rule's closing note, ours (probability/index.ts NOT_A_CAUSE): the stages' sentences end where it starts. */
const NOTE = " This compares each setting with what happened to the deals that reached the stage; it doesn't say why they differ.";
const IS_SET = /^ is set to (\d+(?:\.\d+)?)% in Salesforce\. /;
const DIRECTION = { set_higher: ", so in that period it was set higher than what happened.", set_lower: ", so in that period it was set lower than what happened." } as const;
/** The groups sentence the rule writes after each stage's (waysSaid), with the numbers it can say: in how many ways the gap held, and how many ways. */
const NO_WAYS = /^ We couldn't check this within groups: [^0-9]*\.$/;
const IN_WAYS = /^ It was on the same side of the setting in (?:every group we could compare|most groups), in (?:each of the (\d+) ways|the one way) we could split these deals \(by [^0-9()]+\)\.$/;
const SOME_WAYS = /^ It was on the same side of the setting in most groups in (\d+) of the (?:(\d+) ways|the one way) we could split these deals \(by [^0-9()]+\)\.$/;

export type Cut = { sentences: Array<{ text: string; spans: Span[] }>; note: { text: string; spans: Span[] } };

/**
 * The summary cut into one sentence per named stage, then the note, each with
 * the summary's marks shifted; or null when the cut isn't exact: marks that are
 * not current, a stage that isn't where its label and setting put it, a span
 * between the stages that is not a stage's label, or no note of ours.
 */
export function cutSummary(f: Finding): Cut | null {
  const spans = spansIfCurrent(f.summary, f.orgWords?.summary);
  const named = f.facts.named;
  const labels = f.subjects.filter((s) => s.type === "stage").map((s) => s.label);
  if (!spans || named === undefined || named < 1 || labels.length !== named) return null;
  const text = f.summary;
  const starts: Span[] = [];
  let from = 0;
  for (let i = 0; i < named; i++) {
    const p = f.facts[`stage${i + 1}Probability`];
    const span = spans.find((s) => s.start >= from && text.slice(s.start, s.end) === labels[i] && Number(IS_SET.exec(text.slice(s.end))?.[1]) === p);
    if (!span || p === undefined) return null;
    // The first starts the summary; each other directly after a space that ends the one before.
    if (i === 0 ? span.start !== 0 : text[span.start - 1] !== " ") return null;
    starts.push(span);
    from = span.end;
  }
  // Our note, after the last stage, outside every span of the org's words.
  let noteAt = -1;
  for (let at = text.indexOf(NOTE, from); at >= 0; at = text.indexOf(NOTE, at + 1)) {
    if (!spans.some((s) => s.start < at + NOTE.length && s.end > at)) {
      noteAt = at;
      break;
    }
  }
  if (noteAt < 0) return null;
  // Before the note, the org's words are the stages' labels and nothing else.
  const before = spans.filter((s) => s.start < noteAt);
  if (before.length !== named || before.some((s, i) => s.start !== starts[i]!.start || s.end !== starts[i]!.end)) return null;
  const sentences = starts.map((s, i) => {
    const end = i + 1 < named ? starts[i + 1]!.start - 1 : noteAt;
    return { text: text.slice(s.start, end), spans: [{ start: 0, end: s.end - s.start }] };
  });
  const noteFrom = noteAt + 1;
  const note = { text: text.slice(noteFrom), spans: spans.filter((s) => s.start >= noteFrom).map((s) => ({ start: s.start - noteFrom, end: s.end - noteFrom })) };
  return { sentences, note };
}

/** Which way the facts say a stage was set: higher when fewer were won than its probability claims. */
export function directionOf(f: Finding, i: number): "set_higher" | "set_lower" | null {
  const p = f.facts[`stage${i + 1}Probability`];
  const share = f.facts[`stage${i + 1}WonShare`];
  if (p === undefined || share === undefined || p === share) return null;
  return share < p ? "set_higher" : "set_lower";
}

/**
 * Each number in stage i's sentence, by what it is, from the finding's facts and
 * the groups sentence's own shape; only when they are exactly the numbers the
 * sentence says, in its order, and the sentence says the direction the facts
 * give. Otherwise none, never a guess.
 */
export function stageFigures(f: Finding, i: number, sentence: { text: string; spans: Span[] }): Figure[] | undefined {
  const x = f.facts;
  const k = i + 1;
  const [p, closed, open, share] = [x[`stage${k}Probability`], x[`stage${k}Reached`], x[`stage${k}Open`], x[`stage${k}WonShare`]];
  const direction = directionOf(f, i);
  if (p === undefined || closed === undefined || open === undefined || share === undefined || !direction) return undefined;
  const said = DIRECTION[direction];
  const at = sentence.text.indexOf(said);
  if (at < 0 || sentence.text.indexOf(said, at + 1) >= 0 || sentence.spans.some((s) => s.end > at)) return undefined;
  const list: Figure[] = [{ name: "probability", value: p }];
  if (open === 0) list.push({ name: "closed", value: closed }, { name: "wonShare", value: share });
  else list.push({ name: "reachedInPeriod", value: closed + open }, { name: "open", value: open }, { name: "wonShare", value: share }, { name: "closed", value: closed });
  const tail = sentence.text.slice(at + said.length);
  const some = SOME_WAYS.exec(tail);
  const each = IN_WAYS.exec(tail);
  if (some) list.push({ name: "waysHeld", value: Number(some[1]) }, ...(some[2] ? [{ name: "ways" as const, value: Number(some[2]) }] : []));
  else if (each) list.push(...(each[1] ? [{ name: "ways" as const, value: Number(each[1]) }] : []));
  else if (!NO_WAYS.test(tail)) return undefined;
  const own = saidNumbers(sentence.text, sentence.spans);
  return own.length === list.length && own.every((n, j) => n === list[j]!.value) ? list : undefined;
}

/** Why nothing is said, read from the engine's own sentence (probability/index.ts, cohort.ts, metrics.ts): its kind, or `other`. */
export function notStatedKind(text: string): NotStatedKind {
  if (/^None of the \d+ stages? we could test had a probability in Salesforce \d+ points or more from how often the deals that reached it were won, beyond what chance could make of them\./.test(text)) return "none_out_of_line";
  if (/^(Opportunities|OpportunityHistory) couldn't be read: /.test(text)) return "deals_not_read";
  if (/^Salesforce's stage settings couldn't be read, so the probability set on each stage isn't known: /.test(text)) return "settings_not_read";
  if (/^Salesforce refused the connected user the probability set on each stage, /.test(text)) return "probability_refused";
  if (/^Salesforce didn't give us the probability set on each stage: it answered that the field isn't there for the connected user, /.test(text)) return "probability_refused";
  // An automatic run's words for the same reasons (automatic-words.ts) are read alike.
  if (/^(The calibration doesn't say|You haven't told us) what these stages mean: /.test(text)) return "stages_not_mapped";
  if (/^Stage history isn't tracked for these deals: /.test(text)) return "history_not_tracked";
  // "There are no closed deals ..., which is below ..." is the same reason at a count of 0 (DECISIONS.md 879).
  if (/^(?:\d+ closed deals (?:created since your stage history starts|with stage history)|There are no closed deals (?:created since your stage history starts|with stage history), which) is below (?:the calibrated|our) minimum of \d+\./.test(text)) return "too_few_closed";
  if (/^None of the open stages your closed deals reached has a probability set in Salesforce\./.test(text)) return "no_probability_set";
  if (/^No open stage could be tested: too many of the deals that reached /.test(text)) return "too_many_open";
  if (/^No open stage could be tested: none with a probability set had enough deals that reached it and have since closed, with \d+ won and \d+ lost\./.test(text)) return "too_few_won_and_lost";
  if (HISTORY_TOO_RECENT_START.test(text)) return "history_too_recent";
  return "other";
}

/**
 * What would let the engine say more, only where it is plainly true of every
 * reason the kind's pattern can match (845): ours whole, fixed sentences with no
 * number and no org word, or the minimum of closed deals against how many there
 * were, both numbers the reason already says. None where nothing is missing,
 * where the reason already says what couldn't be read or set, where what
 * switches it on is a Salesforce fact we haven't verified, and for any other.
 */
const UNLOCK_LINES: Partial<Record<NotStatedKind, string>> = {
  stages_not_mapped: "Tell us what those stages mean, and your next health check can compare each stage's probability with how often its deals are won.",
  too_many_open: "This can fill in as those deals close.",
  too_few_won_and_lost: "A stage needs enough deals that reached it and have since closed, some won and some lost. It can fill in as more of them close.",
};
export function unlockOf(kind: NotStatedKind, reason: string): string | undefined {
  // Only a consultant-led run's calibration is ours to be told, so only its words have the line (DECISIONS.md 910).
  if (kind === "stages_not_mapped" && !/^The calibration doesn't say /.test(reason)) return undefined;
  const line = UNLOCK_LINES[kind];
  if (line) return line;
  if (kind === "history_too_recent") return historyTooRecentUnlock(reason);
  if (kind !== "too_few_closed") return undefined;
  const m = /^(?:(\d+) closed deals (?:created since your stage history starts|with stage history)|There are no closed deals (?:created since your stage history starts|with stage history), which) is below (?:the calibrated|our) minimum of (\d+)\./.exec(reason);
  if (!m) return undefined;
  // No digit is "There are no closed deals": a count of 0.
  const [found, needed] = [Number(m[1] ?? 0), Number(m[2])];
  return said`We need at least ${needed} closed deals with stage history to compare each stage's probability with what happened, and found ${found}.`;
}

/** A text and its marks as the engine made them, before the guard. */
type Made = { text: string; marks: SentenceOrgWords | null | undefined };
type MadeStage = { stage: Omit<DigestProbabilityStage, "orgWords">; words: { stage: Made; sentence: Made } };
type MadeBlock = {
  findingId: string;
  confidence?: "high" | "medium" | "low";
  stages: MadeStage[];
  named?: number;
  headline?: Made;
  note?: Made;
  recommendation?: Made;
  notStated?: { kind: NotStatedKind; reason: Made; unlock?: Made };
};

function madeStages(f: Finding): { stages: MadeStage[]; note?: Made } | null {
  const cut = cutSummary(f);
  const labels = f.subjects.filter((s) => s.type === "stage").map((s) => s.label);
  if (!cut) {
    // No exact cut: the whole summary as one entry, unmarked, so the checked digest withholds it (845).
    const direction = directionOf(f, 0);
    if (!labels[0] || !direction) return null;
    return { stages: [{ stage: { stage: labels[0], direction, sentence: f.summary }, words: { stage: { text: labels[0], marks: stageWords(labels[0]) }, sentence: { text: f.summary, marks: undefined } } }] };
  }
  const stages = cut.sentences.map((s, i): MadeStage | null => {
    const direction = directionOf(f, i);
    if (!direction) return null;
    const figures = stageFigures(f, i, s);
    return {
      // The note names no figure: it is served as text with its marks, or withheld whole (849).
      stage: { stage: labels[i]!, direction, sentence: s.text, ...(figures ? { figures } : {}) },
      // A sentence whose numbers can't each be named is never served as if they were: unmarked, so withheld (845).
      words: { stage: { text: labels[i]!, marks: stageWords(labels[i]!) }, sentence: { text: s.text, marks: figures ? asMarks(s.spans) : undefined } },
    };
  });
  if (stages.some((s) => s === null)) return null;
  return { stages: stages as MadeStage[], note: { text: cut.note.text, marks: asMarks(cut.note.spans) } };
}

/** The block as the engine made it, before the guard: its texts and their marks. Read again by the named wording (923). */
export function made(report: Pick<BuiltReport, "probabilityInsights">): MadeBlock | null {
  // One finding per run: the rule names every stage in it.
  const f = report.probabilityInsights?.[0];
  if (!f) return null;
  if (f.status === "issue") {
    const m = madeStages(f);
    if (!m) return null;
    const named = f.facts.named;
    return {
      findingId: f.id,
      confidence: f.confidence,
      stages: m.stages,
      // How many stages the rule named, whether or not the cut held (849).
      ...(named !== undefined && Number.isInteger(named) && named >= 0 ? { named } : {}),
      headline: { text: f.title, marks: marked(f.title, f.orgWords?.title) },
      ...(m.note ? { note: m.note } : {}),
      recommendation: { text: f.recommendation, marks: marked(f.recommendation, f.orgWords?.recommendation) },
    };
  }
  const nm = f.status === "not_measurable" && f.notMeasurableReason;
  const reason: Made = nm ? { text: f.notMeasurableReason!, marks: marked(f.notMeasurableReason!, f.orgWords?.notMeasurableReason) } : { text: f.summary, marks: marked(f.summary, f.orgWords?.summary) };
  const kind = notStatedKind(reason.text);
  const unlock = unlockOf(kind, reason.text);
  return { findingId: f.id, stages: [], notStated: { kind, reason, ...(unlock ? { unlock: { text: unlock, marks: ENGINE_WORDS } } : {}) } };
}

/** The block before the guard: codes, ids and the texts as the finding has them. Null when the run made no such comparison. */
export function digestProbability(report: BuiltReport): DigestProbability | null {
  // Only on a digest code checks (rule 10), as the paths block (758): no person approves these sentences, which no document shows.
  if (!checkedByCode(report.input.run)) return null;
  const m = made(report);
  if (!m) return null;
  return {
    findingId: m.findingId,
    ...(m.confidence ? { confidence: m.confidence } : {}),
    stages: m.stages.map((s) => s.stage),
    ...(m.named !== undefined ? { named: m.named } : {}),
    ...(m.headline ? { headline: { text: m.headline.text } } : {}),
    ...(m.note ? { note: m.note.text } : {}),
    ...(m.recommendation ? { recommendation: m.recommendation.text } : {}),
    ...(m.notStated ? { notStated: { kind: m.notStated.kind, reason: m.notStated.reason.text, ...(m.notStated.unlock ? { unlock: m.notStated.unlock.text } : {}) } } : {}),
  };
}

/**
 * The block's texts marked, each only while it reads as the engine made it. One
 * the guard replaced with its fixed sentence is ours, and a stage whose sentence
 * went takes its figures with it; anything else the guard changed is left
 * unknown, for the checked digest to withhold.
 */
export function probabilityWords(after: DigestProbability, report: BuiltReport): DigestProbability {
  const m = made(report)!;
  const words = (was: Made | undefined, now: string): SentenceOrgWords | undefined =>
    was && was.text === now ? (was.marks ?? undefined) : now === NAMED_PEOPLE_SENTENCE ? ENGINE_WORDS : undefined;
  const stages = after.stages.map((s, i): DigestProbabilityStage => {
    const w = m.stages[i]!.words;
    const stage = words(w.stage, s.stage) ?? null;
    const sentence = words(w.sentence, s.sentence);
    const { figures: _f, ...bare } = s;
    const kept = s.sentence === w.sentence.text ? s : bare;
    return { ...kept, orgWords: { stage, ...(sentence ? { sentence } : {}) } };
  });
  const headline = after.headline && (() => {
    const text = words(m.headline, after.headline.text);
    return { ...after.headline, ...(text ? { orgWords: { text } } : {}) };
  })();
  const note = after.note === undefined ? undefined : words(m.note, after.note);
  const recommendation = after.recommendation === undefined ? undefined : words(m.recommendation, after.recommendation);
  const own = { ...(note ? { note } : {}), ...(recommendation ? { recommendation } : {}) };
  const notStated = after.notStated && m.notStated && (() => {
    const reason = words(m.notStated.reason, after.notStated.reason);
    const unlock = after.notStated.unlock === undefined ? undefined : words(m.notStated.unlock, after.notStated.unlock);
    const o = { ...(reason ? { reason } : {}), ...(unlock ? { unlock } : {}) };
    return { ...after.notStated, ...(Object.keys(o).length ? { orgWords: o } : {}) };
  })();
  return { ...after, stages, ...(headline ? { headline } : {}), ...(Object.keys(own).length ? { orgWords: own } : {}), ...(notStated ? { notStated } : {}) };
}

/** How the block is made and marked: the engine's own, unless a test says otherwise. */
export type ProbabilitySteps = { made: typeof digestProbability; words: typeof probabilityWords };
export const PROBABILITY_STEPS: ProbabilitySteps = { made: digestProbability, words: probabilityWords };

/**
 * A block that can't be made, or breaks its own schema, is left out (DECISIONS.md
 * 849): one line with a fixed word for where it failed and nothing from the
 * run, and the digest is the one made with no such finding. A new block is never
 * what costs a run its digest or holds it.
 */
export function leftOut(where: "made" | "words" | "parse" | "settle"): null {
  console.warn(`The stage probability block was left out of the digest: ${where}.`);
  return null;
}

/** The block before the guard, caught and parsed apart from the digest. */
export function probabilityBefore(report: BuiltReport, steps: ProbabilitySteps = PROBABILITY_STEPS): DigestProbability | null {
  let block: DigestProbability | null;
  try {
    block = steps.made(report);
  } catch {
    return leftOut("made");
  }
  return block === null || DigestProbability.safeParse(block).success ? block : leftOut("parse");
}

/** The block after the guard, its texts marked, caught and parsed apart from the digest. */
export function probabilityAfter(after: DigestProbability, report: BuiltReport, steps: ProbabilitySteps = PROBABILITY_STEPS): DigestProbability | null {
  let block: DigestProbability;
  try {
    block = steps.words(after, report);
  } catch {
    return leftOut("words");
  }
  return DigestProbability.safeParse(block).success ? block : leftOut("parse");
}

/** The block's ids and codes by full path, never by a key's name (as the paths block's, 758): the guard and the checker skip them. */
export const PROBABILITY_CODE_PATHS: ReadonlySet<string> = new Set([
  "probability.findingId", "probability.confidence", "probability.stages[].direction", "probability.stages[].figures[].name", "probability.notStated.kind",
]);
