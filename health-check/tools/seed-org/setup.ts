// `setup`: switches on field history for Lead Status in the pinned org, and
// nothing else (DECISIONS.md 885). Without it the org keeps no Lead Status
// history, so the lead response checks never have a change to read. The Lead
// object's own settings and its Status field are read from the org first, the
// one flag each needs is set, and only those two files are deployed: every other
// setting in them goes back exactly as the org gave it.

import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Stop, type Log } from "./seed.ts";
import { loadState, saveState } from "./state.ts";
import { API_VERSION, SfCallError, type Sf } from "./sf.ts";

const OBJECT = join("force-app", "main", "default", "objects", "Lead");
const OBJECT_FILE = join(OBJECT, "Lead.object-meta.xml");
const FIELD_FILE = join(OBJECT, "fields", "Status.field-meta.xml");

function project(): string {
  const dir = mkdtempSync(join(tmpdir(), "seed-org-setup-"));
  // sf refuses a project whose package folder is missing.
  mkdirSync(join(dir, "force-app"));
  writeFileSync(join(dir, "sfdx-project.json"), JSON.stringify({ packageDirectories: [{ path: "force-app", default: true }], sourceApiVersion: API_VERSION }));
  return dir;
}

/**
 * Sets one top-level boolean to true and changes nothing else. Present as false,
 * the word is changed; absent, the element is added where the org's own files keep
 * their elements (alphabetical order). Returns null when it is already true.
 */
export function setTrue(xml: string, tag: string): string | null {
  if (new RegExp(`^\\s{4}<${tag}>true</${tag}>\\s*$`, "m").test(xml)) return null;
  const off = new RegExp(`^(\\s{4})<${tag}>false</${tag}>(\\s*)$`, "m");
  if (off.test(xml)) return xml.replace(off, `$1<${tag}>true</${tag}>$2`);
  const lines = xml.split("\n");
  const close = lines.findLastIndex((l) => /^<\/\w+>\s*$/.test(l));
  if (close < 0) throw new Stop(`the org's metadata for ${tag} is not in the shape we expect, so nothing was deployed`);
  let at = close;
  for (let i = 0; i < close; i++) {
    const m = /^ {4}<(\w+)[ >]/.exec(lines[i] as string);
    if (m && (m[1] as string) > tag) {
      at = i;
      break;
    }
  }
  lines.splice(at, 0, `    <${tag}>true</${tag}>`);
  return lines.join("\n");
}

/** The two texts differ in nothing but the one element. */
function onlyChanged(before: string, after: string, tag: string): boolean {
  const without = (x: string) => x.split("\n").filter((l) => !new RegExp(`^\\s*<${tag}>(true|false)</${tag}>\\s*$`).test(l)).join("\n");
  return without(before) === without(after);
}

export type SetupResult = { deployed: string[]; already: boolean; calls: number };

export function setup(sf: Sf, dir: string, today: string, log: Log): SetupResult {
  const start = sf.calls;
  sf.pin();
  const state = loadState(dir);
  if (!state) throw new Stop(`no state in ${dir}: run seed first`);
  const read = project();
  const send = project();
  try {
    sf.retrieve(read, ["CustomObject:Lead"]);
    // A standard field is not always in the object's retrieve; asked for by name if not.
    if (!existsSync(join(read, FIELD_FILE))) sf.retrieve(read, ["CustomField:Lead.Status"]);
    for (const f of [OBJECT_FILE, FIELD_FILE]) if (!existsSync(join(read, f))) throw new Stop(`the org gave no ${f.split("/").pop()} when asked, so nothing was deployed`);
    const changes: [string, string, string][] = [];
    for (const [file, tag] of [[OBJECT_FILE, "enableHistory"], [FIELD_FILE, "trackHistory"]] as const) {
      const before = readFileSync(join(read, file), "utf8");
      const after = setTrue(before, tag);
      if (after === null) continue;
      if (!onlyChanged(before, after, tag)) throw new Stop(`setting ${tag} would have changed more than that one element, so nothing was deployed`);
      changes.push([file, tag, after]);
    }
    if (!changes.length) {
      log("Lead Status history is already on in this org; nothing deployed.");
      return { deployed: [], already: true, calls: sf.calls - start };
    }
    for (const [file, , after] of changes) {
      mkdirSync(join(send, file, ".."), { recursive: true });
      writeFileSync(join(send, file), after);
    }
    const deployed = changes.map(([file, tag]) => `${file.split("/").pop()} (${tag})`);
    try {
      sf.deploy(send, "force-app", true);
      sf.deploy(send, "force-app", false);
    } catch (e) {
      if (e instanceof SfCallError) throw new Stop(`the org refused the change, so Lead Status history is not on: ${e.message}`);
      throw e;
    }
    state.setup = { leadStatusHistory: today };
    log(`Deployed ${deployed.join(" and ")}: Lead Status history is on from ${today}.`);
    return { deployed, already: false, calls: sf.calls - start };
  } finally {
    state.calls += sf.calls - start;
    saveState(dir, state);
    rmSync(read, { recursive: true, force: true });
    rmSync(send, { recursive: true, force: true });
  }
}
