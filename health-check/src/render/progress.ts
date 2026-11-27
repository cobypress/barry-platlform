import type { BuiltReport } from "../narrative/sections.ts";
import { domainLabel } from "../narrative/select.ts";
import { unscoredVersion } from "../domains/scoring.ts";
import { NOT_CHECKED_HEADING, progressListed, storageSentences, stricterNote } from "../progress/compare.ts";
import { compactMoney } from "./format.ts";
import type { Render } from "./html.ts";

// "Since your last health check": what a re-check found changed (roadmap Stage 5).
// Shared by both decks. Its figures are the progress model's own.

export const PROGRESS_CSS = `
/* No top margin: the heading's own sits beside the block, where the pair's used to fold into it (DECISIONS.md 505). */
.progress .pair { display: flex; gap: 12px; margin: 0 0 16px; }
.progress .pair .stat { padding: 10px 12px; }
.progress .pair .stat b { font-size: 1.4em; }
.progress .lists { display: grid; grid-template-columns: repeat(3, 1fr); gap: 18px; }
.progress h3 { font-size: 0.85em; font-weight: 600; color: var(--muted); margin: 0 0 6px; }
.progress ul { margin: 0; padding-left: 18px; font-size: 0.75em; line-height: 1.32; }
.progress li { margin-bottom: 3px; }
.progress .note { color: var(--muted); font-size: 0.75em; margin-top: 12px; }
`;

/** The owner's approved note (27 November 2026, DECISIONS.md 780), word for word, for the one case it is true of. */
export const SCORE_MOVED_UNSCORED = "This area's score moved partly because we no longer score one of its checks.";

/**
 * Whether an area's score in the earlier run counted a finding of a rule that this run reads at a version shown and
 * not scored (UNSCORED_VERSIONS, 778): the one case where the approved note is true. Not the reverse (scored again),
 * nor a check changed another way (the lead journey's), nor one counted for the first time.
 */
export function noLongerScored(report: BuiltReport, domain: string): boolean {
  const earlier = report.input.baseline;
  const score = earlier?.scores?.find((s) => s.domain === domain);
  if (!earlier || score?.status !== "measured") return false;
  const counted = new Set(score.findingIds);
  const scoredThen = new Set(earlier.findings.filter((f) => counted.has(f.id) && !unscoredVersion(f)).map((f) => f.ruleId));
  return report.teamFindings.some((f) => f.domain === domain && scoredThen.has(f.ruleId) && unscoredVersion(f));
}

/** Empty unless the run re-checks an earlier one. */
export function progressPage(r: Render, report: BuiltReport): string {
  const p = report.progress;
  if (!p) return "";
  const m = (n: number) => compactMoney(n, report.value.currency);
  const shown = progressListed(p);
  const score =
    p.score.before !== null && p.score.after !== null
      ? `<div class="stat"><b>${p.score.before} to ${p.score.after}</b><span>Barometer score</span></div>`
      : "";
  const pair = `<div class="pair stat-row">${score}${p.worth ? `<div class="stat"><b>${m(p.worth.before)} to ${m(p.worth.after)}</b><span>${r.t("What the open issues are worth")}</span></div>` : ""}<div class="stat"><b>${p.fixed.length}</b><span>${r.t("Fixed")}</span></div><div class="stat"><b>${p.added.length}</b><span>${r.t("New")}</span></div></div>`;
  const list = (title: string, items: typeof p.fixed): string =>
    items.length
      ? `<div><h3>${r.t(`${title} (${items.length})`)}</h3><ul>${items
          .slice(0, shown)
          .map((c) => `<li>${r.t(c.title)}${r.ref(c.findingIds[0]!)}</li>`)
          .join("")}${items.length > shown ? `<li>${r.t(`And ${items.length - shown} more in the raw notes.`)}</li>` : ""}</ul></div>`
      : "";
  const moved = p.areas.filter((a) => a.before !== null && a.after !== null && a.before !== a.after).sort((a, b) => Math.abs(b.after! - b.before!) - Math.abs(a.after! - a.before!));
  // An area that scored a check in the earlier run which this run shows and doesn't score (DECISIONS.md 780): listed
  // last, so the approved sentence after it can only mean it. Never for a check that changed in any other way.
  const shownMoves = moved.slice(0, 4);
  const unscoredHere = shownMoves.find((a) => noLongerScored(report, a.domain));
  const ordered = unscoredHere ? [...shownMoves.filter((a) => a !== unscoredHere), unscoredHere] : shownMoves;
  const areas = moved.length ? `<p class="note">${r.t(`Biggest moves: ${ordered.map((a) => `${domainLabel(a.domain)} ${a.before} to ${a.after}`).join(", ")}.${unscoredHere ? ` ${SCORE_MOVED_UNSCORED}` : ""}`)}</p>` : "";
  const unknown = p.unknown.length ? `<p class="note">${r.t(`We can't tell yet for ${p.unknown.length} more, because they couldn't be measured this time. The raw notes list them.`)}</p>` : "";
  // Checks the earlier health check didn't make aren't new problems (DECISIONS.md 673).
  const firstTime = p.newlyMeasured?.length ? `<p class="note">${r.t(`We checked ${p.newlyMeasured.length} more for the first time, so they aren't counted as new. The raw notes list them.`)}</p>` : "";
  // Passes after we loosened the check aren't fixes (DECISIONS.md 732): said once a comparison, never counted.
  const n = p.ruleChanged?.length ?? 0;
  const changedCheck = n
    ? `<p class="note">${r.t(n === 1 ? "We've changed how we check one of the earlier issues, and it passes now. We can't tell from this whether it was fixed, so we don't count it as fixed or as open. The raw notes name it." : `We've changed how we check ${n} of the earlier issues, and they pass now. We can't tell from this whether they were fixed, so we don't count them as fixed or as open. The raw notes name them.`)}</p>`
    : "";
  // Issues only a stricter check found are open, not new (DECISIONS.md 754): said once a comparison, counted open only.
  const stricter = p.stricter?.length ? `<p class="note">${r.t(stricterNote(p.stricter.length))}</p>` : "";
  // One paragraph for both kinds, so the slide keeps its room (DECISIONS.md 501).
  const sentences = storageSentences(p);
  const storage = sentences.length ? `<p class="note">${r.t(sentences.join(" "))}</p>` : "";
  // The eyebrow and heading sit on the page itself, as on every other slide, so a
  // continued slide carries them (DECISIONS.md 505).
  return `<div class="eyebrow">${r.t("Since your last health check")}</div><h2>${r.t("What has changed")}</h2><div class="progress">${pair}<div class="lists">${list("Fixed", p.fixed)}${list("Still open", p.remaining)}${list("New since then", p.added)}${list(NOT_CHECKED_HEADING, p.notRunNow ?? [])}</div>${areas}${unknown}${firstTime}${changedCheck}${stricter}${storage}<p class="note">${r.t("Some of the change in money can come from the business itself, not only from fixes.")}</p></div>`;
}
