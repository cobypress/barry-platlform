// The one org this tool may write to (DECISIONS.md 871). This machine's `sf` is
// also signed in to customer orgs and production, so every command and every
// write first reads Organization through the alias and refuses unless all four
// facts match. There is deliberately no flag, variable or argument that
// overrides any of them: to point the tool at another org, change this file in
// a reviewed commit.

export const PINNED_ALIAS = "hc-seed";
export const PINNED_ORG_ID = "00Dd300000AoOm9EAF";
export const PINNED_ORG_TYPE = "Developer Edition";

export class PinRefused extends Error {
  constructor(reason: string) {
    super(`Refused: ${reason}. This tool writes only to the org with alias ${PINNED_ALIAS} and id ${PINNED_ORG_ID}.`);
    this.name = "PinRefused";
  }
}

/** Refuses before anything is spawned if the alias is not exactly the pinned one. */
export function assertAlias(alias: unknown): asserts alias is typeof PINNED_ALIAS {
  if (alias !== PINNED_ALIAS) throw new PinRefused(`the org alias is ${JSON.stringify(alias)}, not ${PINNED_ALIAS}`);
}

export type OrgRow = { Id?: unknown; OrganizationType?: unknown; IsSandbox?: unknown };

/** Checks the Organization row read through the alias. Throws on any mismatch. */
export function assertOrgRow(row: OrgRow | undefined): void {
  if (!row) throw new PinRefused("the Organization row could not be read");
  if (row.Id !== PINNED_ORG_ID) throw new PinRefused(`the org id is ${JSON.stringify(row.Id)}`);
  if (row.OrganizationType !== PINNED_ORG_TYPE) throw new PinRefused(`the org type is ${JSON.stringify(row.OrganizationType)}`);
  if (row.IsSandbox !== false) throw new PinRefused(`IsSandbox is ${JSON.stringify(row.IsSandbox)}`);
}
