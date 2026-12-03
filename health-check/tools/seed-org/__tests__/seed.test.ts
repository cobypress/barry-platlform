import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { main } from "../cli.ts";
import { buildPlan, COUNTS, summarise } from "../plan.ts";
import { PINNED_ALIAS } from "../pin.ts";
import { FakeOrg, HOME } from "./fake-sf.ts";
import type { State } from "../state.ts";

const ANCHOR = "2026-12-03";
const dir = () => mkdtempSync(join(tmpdir(), "seed-org-seed-"));
const run = (fake: FakeOrg, args: string[]) => {
  const lines: string[] = [];
  const code = main([...args, "--org", "hc-seed"], fake.runner, (l) => lines.push(l));
  return { code, out: lines.join("\n") };
};
const readState = (d: string) => JSON.parse(readFileSync(join(d, "state.json"), "utf8")) as State;
const planned = summarise(buildPlan(ANCHOR)).creates;
const posts = (fake: FakeOrg) => fake.calls.filter((a) => a[0] === "api" && a[5] === "POST").length;

test("plan is the same twice and meets the brief's minimums", () => {
  const a = buildPlan(ANCHOR);
  assert.deepEqual(buildPlan(ANCHOR), a);
  const out1: string[] = [];
  const out2: string[] = [];
  main(["plan", "--date", ANCHOR], new FakeOrg().runner, (l) => out1.push(l));
  main(["plan", "--date", ANCHOR], new FakeOrg().runner, (l) => out2.push(l));
  assert.deepEqual(out1, out2);

  const opps = a.records.filter((p) => p.sobject === "Opportunity");
  const walkedClosed = (outcome: string, path?: string) => opps.filter((p) => p.tags?.includes(outcome) && (p.walk?.steps.length ?? 0) >= 1 && (!path || p.tags?.includes(path))).length;
  assert.ok(walkedClosed("won") >= 60 && walkedClosed("lost") >= 60);
  for (const path of ["straight", "skipped", "backwards"]) assert.ok(walkedClosed("won", path) >= 5 && walkedClosed("lost", path) >= 5, path);
  // A backwards path really goes back.
  const back = opps.find((p) => p.tags?.includes("backwards") && p.tags.includes("won"));
  const steps = [back?.fields.StageName, ...(back?.walk?.steps ?? [])].map((t) => Number(String((t as { token: string }).token).split(":")[1]));
  assert.ok(steps.some((s, i) => i > 0 && s < (steps[i - 1] as number)));
  const open = opps.filter((p) => p.tags?.includes("open"));
  assert.equal(open.length, 120);
  for (let s = 0; s < 8; s++) assert.ok(open.filter((p) => p.tags?.includes(`at:${s}`)).length >= 10, `stage ${s}`);
  assert.ok(open.some((p) => p.tags?.includes("past-due")));
  assert.ok(open.some((p) => p.fields.NextStep === null));

  // Made-up data only: every email at example.com.
  for (const p of a.records) for (const f of ["Email", "Username"]) if (p.fields[f] !== undefined) assert.match(String(p.fields[f]), /@example\.com$/);
  assert.equal(a.records.filter((p) => p.convert).length, COUNTS.converted);
});

test("seed creates each planned count, walks the history, and a second run creates nothing", () => {
  const fake = new FakeOrg();
  const d = dir();
  const first = run(fake, ["seed", "--state", d, "--date", ANCHOR]);
  assert.equal(first.code, 0, first.out);
  const conv = COUNTS.converted;
  const extraOpps = buildPlan(ANCHOR).records.filter((p) => p.convert?.createOpportunity).length;
  const newAccounts = buildPlan(ANCHOR).records.filter((p) => p.convert && !p.convert.account).length;
  for (const [sobject, n] of Object.entries(planned)) {
    const expected = n + (sobject === "Contact" ? conv : sobject === "Opportunity" ? extraOpps : sobject === "Account" ? newAccounts : 0);
    assert.equal(fake.count(sobject), expected, sobject);
  }
  const closedWalked = new Map<string, number>();
  for (const id of fake.history) closedWalked.set(id, (closedWalked.get(id) ?? 0) + 1);
  const closedTwoPlus = [...closedWalked].filter(([id, n]) => n >= 2 && fake.records.get(id)?.fields.IsClosed).length;
  assert.ok(closedTwoPlus >= 240, `closed with two or more history rows: ${closedTwoPlus}`);
  assert.equal([...fake.records.values()].filter((r) => r.sobject === "Lead" && r.fields.IsConverted).length, conv);
  assert.match(first.out, /sf calls made: \d+/);
  const calls = Number(first.out.match(/sf calls made: (\d+)/)?.[1]);
  assert.ok(calls < 5000, `calls ${calls}`);
  // One alias lookup, then every call named the username behind the pinned alias.
  assert.deepEqual(fake.calls[0], ["alias", "list", "--json"]);
  assert.equal(fake.aliases[PINNED_ALIAS], HOME);
  for (const args of fake.calls.slice(1)) assert.equal(args[args.indexOf("--target-org") + 1], HOME);

  const before = fake.records.size;
  const postsBefore = posts(fake);
  const second = run(fake, ["seed", "--state", d, "--date", "2026-12-09"]);
  assert.equal(second.code, 0, second.out);
  assert.equal(fake.records.size, before);
  assert.equal(posts(fake), postsBefore);
  assert.equal(readState(d).anchor, ANCHOR);

  const status = run(fake, ["status", "--state", d]);
  assert.match(status.out, /Opportunity\s+\d+\s+\d+\s+\d+/);
  assert.doesNotMatch(status.out, /ids in the state are not in the org/);
});

for (const failAt of [3, 9, 15, 30, 60, 90]) {
  test(`a seed stopped at call ${failAt} resumes without duplicates`, () => {
    const fake = new FakeOrg();
    const d = dir();
    fake.failAt = failAt;
    const broken = run(fake, ["seed", "--state", d, "--date", ANCHOR]);
    assert.notEqual(broken.code, 0);
    fake.failAt = undefined;
    const again = run(fake, ["seed", "--state", d, "--date", "2026-12-04"]);
    assert.equal(again.code, 0, again.out);
    const clean = new FakeOrg();
    run(clean, ["seed", "--state", dir(), "--date", ANCHOR]);
    for (const sobject of Object.keys(planned)) assert.equal(fake.count(sobject), clean.count(sobject), sobject);
    assert.equal(fake.history.length, clean.history.length);
    assert.equal(readState(d).inFlight, undefined);
  });
}

test("a refused user creation stops the seed and reports the org's words", () => {
  const fake = new FakeOrg();
  fake.refuseUsers = "No more licences";
  const r = run(fake, ["seed", "--state", dir(), "--date", ANCHOR]);
  assert.equal(r.code, 3);
  assert.match(r.out, /LICENSE_LIMIT_EXCEEDED: No more licences/);
  assert.equal(fake.count("Account"), 0);
});

test("wipe deletes only ids in the state", () => {
  const fake = new FakeOrg();
  const d = dir();
  run(fake, ["seed", "--state", d, "--date", ANCHOR]);
  const state = readState(d);
  // Someone else's records, one of them a contact on one of our accounts.
  const foreignAccount = fake.add("Account", { Name: "Not ours" });
  const ourAccount = state.ids["acct-001"] as string;
  const foreignContact = fake.add("Contact", { LastName: "Not ours", AccountId: ourAccount });
  const ourIds = new Set(Object.values(state.ids));

  assert.equal(run(fake, ["wipe", "--state", d]).code, 2); // needs --yes
  const before = fake.calls.length;
  const r = run(fake, ["wipe", "--state", d, "--yes"]);
  const deletes = fake.calls.slice(before).filter((a) => a[0] === "api" && a[5] === "DELETE");
  assert.ok(deletes.length > 0);
  for (const a of deletes) {
    for (const id of (new URL(`https://x${a[3]}`).searchParams.get("ids") ?? "").split(",")) assert.ok(ourIds.has(id), `deleted ${id}`);
  }
  assert.ok(fake.records.has(foreignAccount));
  assert.ok(fake.records.has(foreignContact));
  assert.ok(fake.records.has(ourAccount), "an account holding someone else's contact is kept");
  assert.match(r.out, /Account: KEPT: 1 still hold records the state does not hold/);
  // Users are deactivated, never deleted.
  assert.equal(fake.count("User"), 12);
  assert.equal([...fake.records.values()].filter((x) => x.sobject === "User" && x.fields.IsActive === false).length, 12);
  assert.equal(fake.count("Task"), 0);
  assert.equal(fake.count("Opportunity"), 0);
});

test("tick is decided by the state and the date, and a date runs once", () => {
  const a = new FakeOrg();
  const b = new FakeOrg();
  const da = dir();
  const db = dir();
  run(a, ["seed", "--state", da, "--date", ANCHOR]);
  run(b, ["seed", "--state", db, "--date", ANCHOR]);
  const ra = run(a, ["tick", "--state", da, "--date", "2026-12-04"]);
  const rb = run(b, ["tick", "--state", db, "--date", "2026-12-04"]);
  assert.equal(ra.code, 0, ra.out);
  assert.deepEqual(readState(da).ticks, readState(db).ticks);
  assert.deepEqual(readState(da).itinerary, readState(db).itinerary);
  const did = readState(da).ticks["2026-12-04"]?.did;
  // A cohort of 40 deals, 30 leads and 20 cases, and 16 activities; the seed's open deals start closing.
  assert.ok(did && did.updates > 0 && did.creates === 106, JSON.stringify(did));
  const size = a.records.size;
  const history = a.history.length;
  assert.match(run(a, ["tick", "--state", da, "--date", "2026-12-04"]).out, /already been ticked/);
  assert.equal(a.records.size, size);
  assert.equal(a.history.length, history);
  const next = run(a, ["tick", "--state", da, "--date", "2026-12-05"]);
  assert.equal(next.code, 0);
  assert.ok(a.history.length > history);
  assert.equal(rb.code, 0);
});

test("a campaign member left unmade whose lead has since been converted is left out, not refused on every run", () => {
  const fake = new FakeOrg();
  const d = dir();
  assert.equal(run(fake, ["seed", "--state", d, "--date", ANCHOR]).code, 0);
  const plan = buildPlan(ANCHOR);
  const state = readState(d);
  const members = plan.records.filter((p) => p.sobject === "CampaignMember");
  const onConverted = members.filter((p) => state.converted[(p.fields.LeadId as { ref?: string } | undefined)?.ref ?? ""]);
  const onOpen = members.find((p) => p.fields.LeadId && !onConverted.includes(p));
  assert.ok(onConverted.length > 0 && onOpen, "the plan has members on both kinds of lead");
  // As after a run cut off before these were made: the state no longer holds them.
  for (const p of [...onConverted, onOpen as (typeof members)[number]]) {
    delete state.ids[p.key];
    delete state.objects[p.key];
    delete state.walked[p.key];
  }
  writeFileSync(join(d, "state.json"), JSON.stringify(state));
  const before = posts(fake);
  const again = run(fake, ["seed", "--state", d, "--date", ANCHOR]);
  assert.equal(again.code, 0, again.out);
  assert.match(again.out, new RegExp(`CampaignMember: ${onConverted.length} left out, their leads are already converted\\.`));
  assert.match(again.out, /The org refused nothing\./);
  const after = readState(d);
  assert.ok(after.ids[(onOpen as (typeof members)[number]).key], "the member on an unconverted lead is made");
  for (const p of onConverted) assert.equal(after.ids[p.key], undefined);
  assert.equal(posts(fake) - before, 1, "one create call, for the one member that can be made");
});
