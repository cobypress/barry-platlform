// Tests only (DECISIONS.md 909): a run folder's checkpoints analysed and checked in
// a process of their own, as a run resumed after a restart is, with nothing named
// when its steps were read. Prints the digest check's counts as one JSON line.
import { checkedDigest } from "../digest/checked.ts";
import { scoreDomains } from "../domains/scoring.ts";
import type { ReportInput } from "../narrative/sections.ts";
import { automaticSyntheticCalibration } from "./automatic.ts";
import { analyseExtracts, loadExtracts } from "./harness.ts";
import { loadWithStrict, strictOfAnalysis } from "./strict-folder.ts";

const [dir, from, to] = process.argv.slice(2) as [string, string | undefined, string | undefined];
const calibration = await automaticSyntheticCalibration();
const l = loadWithStrict(dir);
// A checkpoint as another build wrote it: its sentence changed, as given.
const extracts = new Map([...loadExtracts(dir)].map(([id, v]) => [id, from && to ? JSON.parse(JSON.stringify(v).split(from).join(to)) : v]));
const analysis = analyseExtracts(extracts, { calibration, markPeriods: true });
const input: ReportInput = { ...l.input, calibration, findings: analysis.findings, metrics: analysis.metrics, scores: scoreDomains(l.input.run.modules, analysis.findings, l.input.run.ruleSetVersion) };
const c = checkedDigest({ input, pseudonyms: l.pseudonyms, inventory: null, madeAt: "2026-12-04T09:00:00.000Z", ...strictOfAnalysis(analysis) });
const said = analysis.findings.filter((f) => [f.summary, f.notMeasurableReason].some((t) => t?.includes("we read one at a time"))).length;
console.log(JSON.stringify({ held: c.held, strict: c.strict, strictFailed: c.strictFailed, said }));
