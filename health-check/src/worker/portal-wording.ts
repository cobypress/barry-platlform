import { NAMED_SEALED_MAX, NAMED_WORDING_VERSION, sealNamed, type NamedOutcome } from "../digest/named.ts";
import type { RunDigest } from "../schemas/digest.ts";
import { addMonths } from "./retention.ts";

// The portal's named wording sealed for the store (DECISIONS.md 840). The
// plaintext lives only between its build and the seal here; what goes on is
// sealed under an HKDF subkey of HC_MICROSITE_KEY with the run and the
// digest's madeAt bound in. Nothing here can hold a run or fail a save: any
// fault gives null, which deletes an earlier row, and the log says counts and
// an error's name, never a text.

/** A row of the console's "HealthCheckPortalWording", as the worker writes it. */
export type SealedWording = { digestMadeAt: string; version: number; sealed: string; madeAt: string; expiresAt: string };

/** The row's life: 12 calendar months from when it was made, its madeAt the digest's own. */
export const WORDING_MONTHS = 12;

/**
 * Seals a run's named wording, made by `make` only now there is a key. Null
 * with no key, no digest, nothing to name, or any fault; the digest and the
 * run's results never depend on it.
 */
export function sealedWording(runId: string, digest: RunDigest | null, key: Buffer | null | undefined, make: () => NamedOutcome | null, log: (line: string) => void): SealedWording | null {
  if (!key || !digest) return null;
  // The console's view and opener match madeAt only in toISOString()'s own
  // form; any other would store a wording that never opens (842). Treated as
  // no wording, so an earlier row is deleted; said by a fixed word, no value.
  if (!isoForm(digest.madeAt)) {
    log("A run's portal wording isn't sealed: madeAt_form.");
    return null;
  }
  try {
    const made = make();
    if (!made) return null;
    const out = Object.entries(made.leftOut).filter(([, n]) => n > 0);
    if (made.kept > 0 || out.length > 0) log(`Run ${runId}'s portal wording names ${made.kept} field${made.kept === 1 ? "" : "s"}${out.length ? `, and leaves out ${out.map(([why, n]) => `${n} (${why})`).join(", ")}` : ""}.`);
    const wording = made.wording;
    if (!wording || wording.runId !== runId || wording.digestMadeAt !== digest.madeAt) return null;
    let sealed = sealNamed(wording, key);
    // Too big with the two blocks (923): sealed again without them, so the
    // findings' names are kept and the blocks show the digest's sentence.
    // Without findings to name there is nothing left to seal.
    if (Buffer.byteLength(sealed, "utf8") > NAMED_SEALED_MAX && (wording.probability || wording.paths) && Object.keys(wording.findings).length > 0) {
      const { probability: _p, paths: _q, ...findings } = wording;
      log(`Run ${runId}'s portal wording is too long with its stage and path rows, so it's saved without them.`);
      sealed = sealNamed(findings, key);
    }
    if (Buffer.byteLength(sealed, "utf8") > NAMED_SEALED_MAX) {
      log(`Run ${runId}'s portal wording is too long to store, so it isn't saved.`);
      return null;
    }
    return { digestMadeAt: digest.madeAt, version: NAMED_WORDING_VERSION, sealed, madeAt: digest.madeAt, expiresAt: addMonths(new Date(digest.madeAt), WORDING_MONTHS).toISOString() };
  } catch (err) {
    // The error's name alone: a message can quote a text.
    log(`Run ${runId}'s portal wording couldn't be made (${err instanceof Error ? err.name : "error"}), so its portal reads by role.`);
    return null;
  }
}

/** True only for the exact form `Date.prototype.toISOString()` gives. */
function isoForm(madeAt: string): boolean {
  const at = new Date(madeAt);
  return !Number.isNaN(at.getTime()) && at.toISOString() === madeAt;
}
