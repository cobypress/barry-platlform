// Every id the tool takes from its state is checked before it goes into a write,
// a delete, a query or a URL (DECISIONS.md 872): the state is a file anyone can
// edit, so it is never trusted to hold only our own Salesforce ids.

export const PREFIX: Record<string, string> = {
  Account: "001",
  Contact: "003",
  Opportunity: "006",
  Lead: "00Q",
  Case: "500",
  Task: "00T",
  Event: "00U",
  Campaign: "701",
  CampaignMember: "00v",
  User: "005",
};

export class UnsafeId extends Error {
  constructor(message: string) {
    super(`Stopped before writing anything: ${message}`);
    this.name = "UnsafeId";
  }
}

const SHAPE = /^[a-zA-Z0-9]{15,18}$/;

/** Throws unless `id` is a 15 or 18 character Salesforce id with this object's prefix. */
export function checkId(id: unknown, sobject: string): string {
  const prefix = PREFIX[sobject];
  if (!prefix) throw new UnsafeId(`no known id prefix for ${sobject}`);
  if (typeof id !== "string" || !SHAPE.test(id) || (id.length !== 15 && id.length !== 18)) throw new UnsafeId(`${JSON.stringify(id)} is not a Salesforce id`);
  if (!id.startsWith(prefix)) throw new UnsafeId(`${id} is not a ${sobject} id`);
  return id;
}

/** A SOQL `IN (...)` list of checked ids. */
export function inList(ids: string[], sobject: string): string {
  return `('${ids.map((id) => checkId(id, sobject)).join("','")}')`;
}
