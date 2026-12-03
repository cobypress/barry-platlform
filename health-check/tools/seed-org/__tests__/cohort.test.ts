// DECISIONS.md 885: the daily cohort, the first seed's open deals closed down,
// campaign costs, `setup`, and the state written before 885 still loading.

import { test } from "node:test";
import assert from "node:assert/strict";
import { copyFileSync, existsSync, mkdtempSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { main } from "../cli.ts";
import { dayPlus, planTick } from "../tick.ts";
import { loadState, type State } from "../state.ts";
import { FakeOrg } from "./fake-sf.ts";

const ANCHOR = "2026-12-03";
const REAL_STATE = "/Users/cobypress/Desktop/Black Cloud/orchestration/health-check/seed-org-state";
const dir = () => mkdtempSync(join(tmpdir(), "seed-org-cohort-"));
const run = (fake: FakeOrg, d: string, args: string[]) => {
  const lines: string[] = [];
  const code = main([...args, "--org", "hc-seed", "--state", d], fake.runner, (l) => lines.push(l));
  return { code, out: lines.join("\n") };
};
const readState = (d: string) => JSON.parse(readFileSync(join(d, "state.json"), "utf8")) as State;
const ours = (fake: FakeOrg, sobject: string) => [...fake.records.values()].filter((r) => r.sobject === sobject).length;
const writes = (calls: string[][]) => calls.filter((a) => a[0] === "apex" || (a[0] === "api" && a[5] !== "GET") || (a[0] === "project" && a[1] === "deploy"));

function seeded(): { fake: FakeOrg; d: string } {
  const fake = new FakeOrg();
  const d = dir();
  const r = run(fake, d, ["seed", "--date", ANCHOR]);
  assert.equal(r.code, 0, r.out);
  return { fake, d };
}
function ticks(fake: FakeOrg, d: string, n: number, from = 1): void {
  for (let i = from; i < from + n; i++) {
    const day = dayPlus(ANCHOR, i);
    fake.clock = Date.parse(`${day}T12:00:00.000Z`);
    const r = run(fake, d, ["tick", "--date", day]);
    assert.equal(r.code, 0, r.out);
  }
}

test("a tick makes the day's cohort, walks and closes earlier ones, and closes the first seed's open deals within four ticks", () => {
  const { fake, d } = seeded();
  const open = () => [...fake.records].filter(([, r]) => r.sobject === "Opportunity" && !r.fields.IsClosed);
  const before = ours(fake, "Opportunity");
  ticks(fake, d, 1);
  // 40 deals, 30 leads and 20 cases made, dated the tick's day.
  assert.equal(ours(fake, "Opportunity"), before + 40);
  ticks(fake, d, 3, 2);
  const s = readState(d);
  const fromSeed = new Set(Object.keys(s.ids).filter((k) => !k.startsWith("tick-") && s.objects[k] === "Opportunity").map((k) => s.ids[k]));
  assert.deepEqual(open().filter(([id]) => fromSeed.has(id)), [], "every deal of the first seed is closed after four ticks");
  ticks(fake, d, 4, 5);
  const s2 = readState(d);
  // Deals made on the first tick are all closed within six days; leads converted on later ticks carry their deals.
  const first = Object.keys(s2.ids).filter((k) => k.startsWith(`tick-${dayPlus(ANCHOR, 1)}-opp-`));
  assert.equal(first.length, 40);
  for (const k of first) assert.equal(fake.records.get(s2.ids[k] as string)?.fields.IsClosed, true, k);
  const converted = Object.keys(s2.converted).filter((k) => k.startsWith("tick-"));
  assert.ok(converted.length > 20, `converted ${converted.length}`);
  for (const k of converted) assert.ok(s2.ids[`${k}/opportunity`] && s2.itinerary?.[`${k}/opportunity`], k);
  // Some cases were reopened and some sent back from escalated.
  assert.ok(fake.caseHistory.some((h) => h.OldValue === "Closed" && h.NewValue === "Working"));
  assert.ok(fake.caseHistory.some((h) => h.OldValue === "Escalated" && h.NewValue === "Working"));
  // A finished tick keeps only what it did.
  for (const t of Object.values(s2.ticks)) assert.ok(t.done && !t.plan && t.did);
});

for (const failAt of [6, 12, 20, 28, 36]) {
  test(`a tick stopped at its call ${failAt} resumes on the same date with no duplicates`, () => {
    const a = seeded();
    const b = seeded();
    ticks(a.fake, a.d, 2);
    ticks(b.fake, b.d, 2);
    const day = dayPlus(ANCHOR, 3);
    a.fake.clock = b.fake.clock = Date.parse(`${day}T12:00:00.000Z`);
    a.fake.failAt = a.fake.calls.length + failAt;
    const broken = run(a.fake, a.d, ["tick", "--date", day]);
    assert.notEqual(broken.code, 0, broken.out);
    a.fake.failAt = undefined;
    const again = run(a.fake, a.d, ["tick", "--date", day]);
    assert.equal(again.code, 0, again.out);
    assert.equal(run(b.fake, b.d, ["tick", "--date", day]).code, 0);
    for (const sobject of ["Opportunity", "Lead", "Case", "Contact", "Task", "Event"]) assert.equal(ours(a.fake, sobject), ours(b.fake, sobject), sobject);
    assert.equal(a.fake.oppRows.length, b.fake.oppRows.length);
    assert.equal(a.fake.caseHistory.length, b.fake.caseHistory.length);
    assert.equal(a.fake.leadHistory.length, b.fake.leadHistory.length);
    const [sa, sb] = [readState(a.d), readState(b.d)];
    assert.deepEqual(sa.itinerary, sb.itinerary);
    assert.deepEqual(sa.current, sb.current);
    assert.equal(sa.inFlight, undefined);
    // And the day then counts as ticked.
    assert.match(run(a.fake, a.d, ["tick", "--date", day]).out, /already been ticked/);
  });
}

test("a second tick on the same date writes nothing", () => {
  const { fake, d } = seeded();
  ticks(fake, d, 1);
  const before = fake.calls.length;
  const r = run(fake, d, ["tick", "--date", dayPlus(ANCHOR, 1)]);
  assert.match(r.out, /already been ticked/);
  assert.deepEqual(writes(fake.calls.slice(before)), []);
});

test("wipe on the fake removes what the ticks made too", () => {
  const { fake, d } = seeded();
  ticks(fake, d, 5);
  const r = run(fake, d, ["wipe", "--yes"]);
  assert.equal(r.code, 0, r.out);
  for (const sobject of ["Opportunity", "Lead", "Case", "Task", "Event", "Contact", "CampaignMember", "Campaign"]) assert.equal(ours(fake, sobject), 0, sobject);
  const s = readState(d);
  assert.deepEqual(Object.keys(s.ids).filter((k) => s.objects[k] !== "User"), []);
});

test("seed sets each campaign's actual cost once on a state made before costs were planned", () => {
  const { fake, d } = seeded();
  // As the first real seed left it: campaigns without a cost, and no record of costing them.
  const s = readState(d);
  delete s.costed;
  writeFileSync(join(d, "state.json"), JSON.stringify(s));
  for (const r of fake.records.values()) if (r.sobject === "Campaign") delete r.fields.ActualCost;
  const records = fake.records.size;
  const first = run(fake, d, ["seed", "--date", "2026-12-04"]);
  assert.equal(first.code, 0, first.out);
  assert.match(first.out, /campaign costs set 3/);
  assert.equal(fake.records.size, records, "seed made nothing else");
  assert.deepEqual([...fake.records.values()].filter((r) => r.sobject === "Campaign").map((r) => r.fields.ActualCost), [4200, 8800, 16350]);
  const before = fake.calls.length;
  assert.match(run(fake, d, ["seed", "--date", "2026-12-04"]).out, /campaign costs set 0/);
  assert.deepEqual(writes(fake.calls.slice(before)), []);
});

test("setup switches on Lead Status history with the two files read from the org, each changed by one element", () => {
  const { fake, d } = seeded();
  const object = fake.leadMeta.object;
  const field = fake.leadMeta.field as string;
  const r = run(fake, d, ["setup", "--date", "2026-12-04"]);
  assert.equal(r.code, 0, r.out);
  assert.ok(fake.leadHistoryOn);
  // A dry run first, then the deploy, each of exactly the two files.
  assert.deepEqual(fake.deploys.map((x) => x.dryRun), [true, false]);
  for (const x of fake.deploys) assert.deepEqual(Object.keys(x.files).sort(), ["force-app/main/default/objects/Lead/Lead.object-meta.xml", "force-app/main/default/objects/Lead/fields/Status.field-meta.xml"]);
  const sent = fake.deploys[1]!.files;
  assert.equal(sent["force-app/main/default/objects/Lead/Lead.object-meta.xml"], object.replace("<enableHistory>false</enableHistory>", "<enableHistory>true</enableHistory>"));
  assert.equal(sent["force-app/main/default/objects/Lead/fields/Status.field-meta.xml"], field.replace("<trackHistory>false</trackHistory>", "<trackHistory>true</trackHistory>"));
  assert.equal(readState(d).setup?.leadStatusHistory, "2026-12-04");
  // Run again: read, found on, nothing deployed.
  const again = run(fake, d, ["setup"]);
  assert.match(again.out, /already on/);
  assert.equal(fake.deploys.length, 2);
  // Status changes now leave LeadHistory rows.
  ticks(fake, d, 2);
  assert.ok(fake.leadHistory.length > 0);
});

test("setup adds a flag the org's file leaves out, and asks for the field by name when the object's read has none", () => {
  const { fake, d } = seeded();
  fake.leadMeta.object = fake.leadMeta.object.replace("    <enableHistory>false</enableHistory>\n", "");
  fake.fieldOnlyByName = true;
  const r = run(fake, d, ["setup"]);
  assert.equal(r.code, 0, r.out);
  assert.ok(fake.calls.some((a) => a.includes("CustomField:Lead.Status")));
  const sent = fake.deploys[1]!.files["force-app/main/default/objects/Lead/Lead.object-meta.xml"] as string;
  assert.match(sent, /<enableFeeds>false<\/enableFeeds>\n {4}<enableHistory>true<\/enableHistory>\n {4}<sharingModel>/);
  assert.ok(fake.leadHistoryOn);
});

test("setup stops with the org's own words when the org refuses, and records nothing", () => {
  const { fake, d } = seeded();
  fake.refuseDeploy = "You can't track more than 20 fields on Lead";
  const r = run(fake, d, ["setup"]);
  assert.equal(r.code, 3, r.out);
  assert.match(r.out, /the org refused the change.*Lead: Error: You can't track more than 20 fields on Lead/);
  assert.equal(fake.deploys.length, 1, "the dry run was refused, so the deploy was never sent");
  assert.equal(readState(d).setup, undefined);
  assert.ok(!fake.leadHistoryOn);
});

test("setup is behind the pin: another org id stops it before any read of metadata", () => {
  const { fake, d } = seeded();
  fake.org.Id = "00D000000000001AAA";
  const before = fake.calls.length;
  const r = run(fake, d, ["setup"]);
  assert.equal(r.code, 3);
  assert.match(r.out, /Refused/);
  assert.equal(fake.calls.length - before, 2);
  assert.deepEqual(fake.deploys, []);
  assert.deepEqual(fake.stray, []);
});

test("the real state file loads read-only, and the first seed's shape plans a tick", { skip: !existsSync(join(REAL_STATE, "state.json")) && "no real state on this machine" }, () => {
  const file = join(REAL_STATE, "state.json");
  const [text, mtime] = [readFileSync(file, "utf8"), statSync(file).mtimeMs];
  const s = loadState(REAL_STATE) as State;
  assert.equal(readFileSync(file, "utf8"), text);
  assert.equal(statSync(file).mtimeMs, mtime);
  assert.equal(s.version, 1);
  assert.ok(s.model && Object.keys(s.ids).length > 0);
  // The shape written before DECISIONS.md 885 has none of its fields; a plan still comes from it, on a copy. The copy
  // kept before the first real tick is that shape; without it, the live file is planned on as it stands.
  const before = join(REAL_STATE, "state.before-885.json");
  const copy = dir();
  copyFileSync(existsSync(before) ? before : file, join(copy, "state.json"));
  const c = loadState(copy) as State;
  const { plan, itineraries } = planTick(c, c.model!, "2026-12-04");
  assert.equal(plan.creates.filter((x) => x.sobject === "Opportunity").length, 40);
  assert.equal(plan.creates.filter((x) => x.sobject === "Lead").length, 30);
  assert.equal(plan.creates.filter((x) => x.sobject === "Case").length, 20);
  // Every open deal whose stage the state knows, and that has no planned days yet, is given its close.
  const open = Object.keys(c.current).filter((k) => c.objects[k] === "Opportunity" && !c.itinerary?.[k] && c.model!.stages.open.includes(c.current[k] as string));
  assert.deepEqual(Object.keys(itineraries).sort(), open.sort());
  for (const it of Object.values(itineraries)) assert.match((it.steps.at(-1) as { value: string }).value, /^Closed (Won|Lost)$/);
});
