// The fixes after the tool's review (DECISIONS.md 872): the org held by username,
// every state id checked before use, and parents kept when a delete would take
// someone else's record with them.

import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { main } from "../cli.ts";
import { FakeOrg, HOME, OTHER } from "./fake-sf.ts";
import type { State } from "../state.ts";

const ANCHOR = "2026-12-03";
const dir = () => mkdtempSync(join(tmpdir(), "seed-org-review-"));
const run = (fake: FakeOrg, args: string[]) => {
  const lines: string[] = [];
  const code = main([...args, "--org", "hc-seed"], fake.runner, (l) => lines.push(l));
  return { code, out: lines.join("\n") };
};
const stateFile = (d: string) => join(d, "state.json");
const readState = (d: string) => JSON.parse(readFileSync(stateFile(d), "utf8")) as State;
const writes = (calls: string[][]) => calls.filter((a) => a[0] === "apex" || (a[0] === "api" && a[5] !== "GET"));

function seeded(): { fake: FakeOrg; d: string } {
  const fake = new FakeOrg();
  const d = dir();
  const r = run(fake, ["seed", "--state", d, "--date", ANCHOR]);
  assert.equal(r.code, 0, r.out);
  return { fake, d };
}

test("the alias re-pointed between the pin read and the writes: every write still goes to the first username", () => {
  const fake = new FakeOrg();
  let flipped = false;
  fake.onCall = (args) => {
    if (!flipped && /FROM Organization/.test(args.join(" "))) {
      flipped = true;
      fake.aliases["hc-seed"] = OTHER;
    }
  };
  const r = run(fake, ["seed", "--state", dir(), "--date", ANCHOR]);
  assert.equal(r.code, 0, r.out);
  assert.ok(flipped);
  assert.deepEqual(fake.stray, []);
  assert.equal(fake.calls.filter((a) => a[0] === "alias").length, 1, "the alias is looked up once per command");
  for (const a of fake.calls.filter((x) => x[0] !== "alias")) assert.equal(a[a.indexOf("--target-org") + 1], HOME);
  assert.ok(writes(fake.calls).length > 10);
});

test("a command started after the alias was re-pointed stops at the pin and writes nothing", () => {
  const { fake, d } = seeded();
  fake.aliases["hc-seed"] = OTHER;
  const before = fake.calls.length;
  for (const command of ["seed", "tick", "status", "wipe"]) {
    const r = run(fake, [command, "--state", d, "--yes"]);
    assert.equal(r.code, 3, `${command}: ${r.out}`);
    assert.match(r.out, /Refused: the org id is/);
  }
  assert.deepEqual(fake.stray, []);
  assert.deepEqual(writes(fake.calls.slice(before)), []);
});

test("an alias that is missing or names no user is refused before any org call", () => {
  for (const aliases of [{}, { "hc-seed": "" }, { "hc-seed": "not a username" }]) {
    const fake = new FakeOrg();
    fake.aliases = aliases as Record<string, string>;
    const r = run(fake, ["status", "--state", dir()]);
    assert.equal(r.code, 3);
    assert.match(r.out, /does not name exactly one signed-in user/);
    assert.deepEqual(fake.calls, [["alias", "list", "--json"]]);
  }
});

test("the username is never printed or stored, even when sf's own error text carries it", () => {
  const low = HOME.toLowerCase();
  for (const failAt of [5, 9, 17]) {
    const fake = new FakeOrg();
    const d = dir();
    fake.failAt = failAt;
    const broken = run(fake, ["seed", "--state", d, "--date", ANCHOR]);
    fake.failAt = undefined;
    const again = run(fake, ["seed", "--state", d, "--date", ANCHOR]);
    const status = run(fake, ["status", "--state", d]);
    for (const out of [broken.out, again.out, status.out]) assert.ok(!out.toLowerCase().includes(low), out);
    assert.match(broken.out, /fake failure for \[hc-seed user\]/i);
    assert.ok(!readFileSync(stateFile(d), "utf8").toLowerCase().includes(low));
  }
});

const badStates: [string, (s: State) => void][] = [
  ["an id with the wrong prefix", (s) => (s.ids["task-001"] = s.ids["acct-001"] as string)],
  ["an id carrying a query string", (s) => (s.ids["task-001"] = "00T000000000001&x=1")],
  ["a key whose object is not recorded", (s) => delete s.objects["task-001"]],
  ["the org's own user", (s) => (s.ids["user-01"] = "005000000000902AAA")],
  ["the user sf signs in as", (s) => (s.ids["user-01"] = "005000000000901AAA")],
];

for (const [name, spoil] of badStates) {
  test(`wipe stops with nothing deleted on ${name}`, () => {
    const { fake, d } = seeded();
    const s = readState(d);
    spoil(s);
    writeFileSync(stateFile(d), JSON.stringify(s));
    const size = fake.records.size;
    const before = fake.calls.length;
    const r = run(fake, ["wipe", "--state", d, "--yes"]);
    assert.equal(r.code, 3, r.out);
    assert.match(r.out, /Stopped before writing anything/);
    assert.deepEqual(writes(fake.calls.slice(before)), []);
    assert.equal(fake.records.size, size);
    assert.equal(fake.records.size, size);
  });
}

test("wipe keeps an account holding anyone else's task, event, contact, deal or case, and a campaign holding anyone else's member", () => {
  const { fake, d } = seeded();
  const s = readState(d);
  const acct = (n: number) => s.ids[`acct-${String(n).padStart(3, "0")}`] as string;
  const foreign = [
    fake.add("Task", { Subject: "Not ours", WhatId: acct(1) }),
    fake.add("Event", { Subject: "Not ours", WhatId: acct(2) }),
    fake.add("Contact", { LastName: "Not ours", AccountId: acct(3) }),
    fake.add("Opportunity", { Name: "Not ours", AccountId: acct(4), StageName: "Prospecting" }),
    fake.add("Case", { Subject: "Not ours", AccountId: acct(5) }),
    fake.add("CampaignMember", { CampaignId: s.ids["camp-01"], ContactId: fake.add("Contact", { LastName: "Elsewhere" }) }),
  ];
  const r = run(fake, ["wipe", "--state", d, "--yes"]);
  for (const id of foreign) assert.ok(fake.records.has(id), `foreign record ${id} survived`);
  for (let n = 1; n <= 5; n++) assert.ok(fake.records.has(acct(n)), `account ${n} kept`);
  assert.ok(fake.records.has(s.ids["camp-01"] as string), "campaign kept");
  assert.ok(!fake.records.has(acct(6)), "an account holding only our records is deleted");
  assert.ok(!fake.records.has(s.ids["camp-02"] as string), "a campaign holding only our members is deleted");
  assert.match(r.out, /Account: KEPT: 5 /);
  assert.match(r.out, /Campaign: KEPT: 1 /);
});
