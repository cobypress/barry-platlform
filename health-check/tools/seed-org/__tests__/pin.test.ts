import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { main } from "../cli.ts";
import { Sf } from "../sf.ts";
import { PinRefused, PINNED_ORG_ID } from "../pin.ts";
import { FakeOrg } from "./fake-sf.ts";

const dir = () => mkdtempSync(join(tmpdir(), "seed-org-pin-"));
const writes = (fake: FakeOrg) => fake.calls.filter((a) => a[0] === "api" || a[0] === "apex");

test("refuses any alias but hc-seed before spawning sf", () => {
  const fake = new FakeOrg();
  for (const alias of ["BlackCloudProd", "hc-seed ", "HC-SEED", undefined]) {
    assert.throws(() => new Sf(fake.runner, alias), PinRefused);
    const lines: string[] = [];
    assert.equal(main(["seed", ...(alias === undefined ? [] : ["--org", alias]), "--state", dir()], fake.runner, (l) => lines.push(l)), 3);
  }
  assert.equal(fake.calls.length, 0);
});

const refusals: [string, Record<string, unknown>][] = [
  ["another org id", { Id: "00D000000000001AAA" }],
  ["the 15-character form of the id", { Id: PINNED_ORG_ID.slice(0, 15) }],
  ["another edition", { OrganizationType: "Enterprise Edition" }],
  ["a sandbox", { IsSandbox: true }],
  ["IsSandbox missing", { IsSandbox: undefined }],
];

for (const [name, change] of refusals) {
  test(`refuses ${name}, and writes nothing`, () => {
    for (const command of ["seed", "tick", "status", "wipe"]) {
      const fake = new FakeOrg();
      Object.assign(fake.org, change);
      const lines: string[] = [];
      assert.equal(main([command, "--org", "hc-seed", "--state", dir(), "--yes"], fake.runner, (l) => lines.push(l)), 3, command);
      assert.match(lines.join("\n"), /Refused/);
      assert.deepEqual(writes(fake), []);
      // The only calls were the alias lookup and the read of Organization.
      assert.equal(fake.calls.length, 2);
      assert.deepEqual(fake.calls[0], ["alias", "list", "--json"]);
      assert.match(fake.calls[1]?.join(" ") ?? "", /FROM Organization/);
    }
  });
}

test("refuses when the Organization row cannot be read", () => {
  const fake = new FakeOrg();
  fake.failAt = 2; // call 1 is the alias lookup, call 2 the Organization read
  const lines: string[] = [];
  assert.equal(main(["seed", "--org", "hc-seed", "--state", dir()], fake.runner, (l) => lines.push(l)), 3);
  assert.deepEqual(writes(fake), []);
});

test("re-reads the org before every write, and stops when it changes mid-run", () => {
  const fake = new FakeOrg();
  const sf = new Sf(fake.runner, "hc-seed");
  sf.create([{ sobject: "Account", fields: { Name: "Example" } }]);
  assert.match(fake.calls[1]?.join(" ") ?? "", /FROM Organization/);
  assert.equal(fake.calls[2]?.[0], "api");
  fake.org.Id = "00D000000000009AAA";
  assert.throws(() => sf.update([{ sobject: "Account", id: "001000000000001AAA", fields: { Name: "x" } }]), PinRefused);
  assert.throws(() => sf.remove("Account", ["001000000000001AAA"]), PinRefused);
  assert.throws(() => sf.apex("System.debug(1);"), PinRefused);
  assert.equal(writes(fake).length, 1);
});

test("the state folder must be outside the repo", () => {
  const fake = new FakeOrg();
  const lines: string[] = [];
  assert.equal(main(["status", "--org", "hc-seed", "--state", join(import.meta.dirname, "state")], fake.runner, (l) => lines.push(l)), 1);
  assert.match(lines.join("\n"), /outside the repo/);
  assert.equal(main(["status", "--org", "hc-seed"], fake.runner, (l) => lines.push(l)), 1);
  assert.match(lines.join("\n"), /--state <dir> is required/);
  assert.equal(fake.calls.length, 0);
});
