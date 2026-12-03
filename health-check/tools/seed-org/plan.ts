// The made-up data set, built from a seeded generator so two runs plan exactly
// the same records. Names are invented here (hard rule 8): no name comes from a
// real org, and every email is at example.com. Values that depend on the org
// (stage names, statuses, picklist values, the profile id) are tokens here and
// are resolved against the org's own describe when `seed` writes them.

export const SEED = 871;

/** A field value that points at another planned record, resolved to its id. */
export type Ref = { ref: string };
/**
 * A field value resolved against the org: `stage:<open index>`, `stage:won`,
 * `stage:lost`, `lead:<open|working|unqualified>`, `case:<new|working|escalated|closed>`,
 * `pick:<Object.Field>:<n>` (the nth active value, wrapping), `task:<open|closed>`,
 * `profile:<name>`.
 */
export type Token = { token: string };
export type Value = string | number | boolean | null | Ref | Token;

export type Planned = {
  key: string;
  sobject: string;
  fields: Record<string, Value>;
  /** Values the walked field takes, one update each, after the insert. */
  walk?: { field: string; steps: Value[] };
  /** Converted after its walk; `account` is an existing account to merge into. */
  convert?: { account?: Ref; createOpportunity: boolean };
  /** Tags for tests and the plan printout (opportunity path, open/closed). */
  tags?: string[];
};

export type Plan = { anchor: string; openStages: number; records: Planned[] };

/** Mulberry32: small, seeded and identical on every platform. */
export function seeded(seed: number): () => number {
  let a = seed;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const FIRST = ["Ava", "Ben", "Cara", "Dev", "Elin", "Finn", "Gita", "Hal", "Isla", "Jude", "Kira", "Leo", "Mira", "Noah", "Orla", "Pip", "Quin", "Rosa", "Seb", "Tara", "Uma", "Vic", "Wren", "Xav", "Yara", "Zac", "Ada", "Bram", "Cleo", "Dara", "Eben", "Faye", "Gus", "Hana", "Ivo", "Jada", "Kit", "Lina", "Milo", "Nell"];
// Invented surnames: none is taken from a real org.
const LAST = ["Ashcombe", "Brindlow", "Carrowby", "Dunmarsh", "Elstowe", "Fenwright", "Garrowfield", "Hollinsby", "Ivesdale", "Jessop-Vane", "Kettlewick", "Larchmont", "Marrowby", "Netherby", "Oakhurst", "Pellow", "Quarrendon", "Rookwell", "Saltmarsh", "Thistlecombe", "Upwell", "Varrick", "Wetherden", "Yarrowby", "Zennick", "Ambrell", "Brackwood", "Cindale", "Dovecote", "Emberly", "Foxmere", "Glendower-Ash", "Harrowgate", "Inchbold", "Juniperwell", "Kestrelby", "Lowenna", "Mossford", "Nettlecombe", "Orrinby"];
const LEAD_LAST = ["Alderbrook", "Birchmoor", "Coldwater", "Driftwell", "Eastwick-Lowe", "Fallowmere", "Greystoke-Hale", "Heathcote-Rye", "Ironwood", "Juddmere", "Kingsmoor", "Lindenfold", "Millbrook", "Northwold", "Oxenhope", "Pennydale", "Quillfield", "Ravensworth", "Stonebridge", "Thornbury-Kale", "Underhill", "Valemont", "Willowby", "Yewcroft", "Zelmore", "Amberfield", "Bramblecote", "Cresswold", "Dunbarrow", "Elmstead"];
const USER_NAMES: [string, string][] = [["Rhea", "Calloway-Stent"], ["Otis", "Varnell"], ["Mabel", "Quorrin"], ["Jasper", "Thwaite-Ollen"], ["Saffi", "Drummore"], ["Teddy", "Brannoch"], ["Inez", "Holloway-Prue"], ["Rufus", "Kendrow"], ["Delia", "Ashmoor"], ["Arlo", "Penhallow"], ["Greta", "Moxley-Dunn"], ["Basil", "Corrigan-Vey"]];
const CO_PREFIX = ["Larkspur", "Quillon", "Northmere", "Bramblewick", "Copperfen", "Duskwater", "Emberton", "Falconridge", "Glimmerdale", "Hartwell", "Ironvale", "Juniper Bay", "Kestrel Point", "Lanternfield", "Mistral", "Nettlebank", "Oakenshaw", "Pebblebrook", "Quarry Lane", "Redfern", "Silverholt", "Thornfield", "Umberlake", "Vantage Moor", "Windlass", "Yellowcliff", "Zephyr Ridge", "Ashgrove", "Bellhaven", "Cobalt Hill"];
const CO_SUFFIX = ["Freight", "Dairy", "Analytics", "Joinery", "Clinics", "Outfitters", "Engineering", "Foods", "Lettings", "Print Works", "Labs", "Textiles"];
const CASE_SUBJECTS = ["Invoice does not match the order", "Delivery arrived damaged", "Cannot log in to the portal", "Request to change billing contact", "Product stopped working", "Question about the renewal", "Missing items in shipment", "Warranty claim"];
const TASK_SUBJECTS = ["Call", "Email", "Send Quote", "Follow up on proposal", "Check in after demo", "Send Letter"];
const EVENT_SUBJECTS = ["Meeting", "Call", "Discovery meeting", "Demo", "Quarterly review"];

const pick = <T>(xs: T[], r: () => number): T => xs[Math.floor(r() * xs.length)] as T;
const int = (lo: number, hi: number, r: () => number): number => lo + Math.floor(r() * (hi - lo + 1));
const pad = (n: number, w = 3): string => String(n).padStart(w, "0");
const DAY = 86_400_000;
const dateFrom = (anchor: string, days: number): string => new Date(Date.parse(`${anchor}T00:00:00Z`) + days * DAY).toISOString().slice(0, 10);
const ref = (key: string): Ref => ({ ref: key });
const tok = (token: string): Token => ({ token });
const stage = (s: number | "won" | "lost"): Token => tok(`stage:${s}`);

/** What each campaign actually cost (DECISIONS.md 885), a little off its budget so cost per lead has something to read. */
export const CAMPAIGN_COSTS = [4200, 8800, 16350];

export const COUNTS = { users: 12, accounts: 120, contacts: 300, opportunities: 400, leads: 300, converted: 60, cases: 200, campaigns: 3, membersPerCampaign: 40, tasks: 800, events: 300 };

/** The opportunity paths, as open-stage indexes ending in won or lost. */
function closedPath(kind: string, won: boolean, s: number, r: () => number): (number | "won" | "lost")[] {
  const end: "won" | "lost" = won ? "won" : "lost";
  // A lost deal stops somewhere along the way; a won one reaches the last open stage.
  const top = won ? s - 1 : int(1, s - 1, r);
  const straight = Array.from({ length: top + 1 }, (_, i) => i);
  switch (kind) {
    case "straight":
      return [...straight, end];
    case "skipped": {
      // Drop one or two stages from the middle, never the first or the last.
      const middle = straight.slice(1, -1);
      const drop = new Set<number>();
      const n = Math.min(middle.length, int(1, 2, r));
      while (drop.size < n) drop.add(pick(middle, r));
      const path = straight.filter((x) => !drop.has(x));
      return [...(path.length < 2 ? [0] : path), end];
    }
    case "backwards": {
      // Forward to some stage, back one, then forward again.
      if (top < 2) return [0, 1, 0, 1, end];
      const turn = int(2, top, r);
      return [...straight.slice(0, turn + 1), turn - 1, ...straight.slice(turn), end];
    }
    case "late-start": {
      const start = Math.min(int(1, 2, r), top);
      return [...straight.slice(start), end];
    }
    case "direct":
      return [end];
    default:
      throw new Error(`unknown path ${kind}`);
  }
}

function openPath(kind: string, at: number): number[] {
  const straight = Array.from({ length: at + 1 }, (_, i) => i);
  if (kind === "straight" || at < 2) return straight;
  if (kind === "skipped") return straight.filter((x) => x !== Math.max(1, at - 1));
  if (kind === "backwards") return [...straight, at - 1, at];
  return [at]; // "direct": inserted at its current stage
}

/**
 * Builds the whole data set. `anchor` (YYYY-MM-DD) is the day dates are counted
 * from; `seed` stores it so a resumed run plans the same dates. `openStages` is
 * the number of open opportunity stages in the org (8 in a new org).
 */
export function buildPlan(anchor: string, openStages = 8): Plan {
  if (openStages < 3) throw new Error("the org needs at least 3 open opportunity stages");
  const r = seeded(SEED);
  const out: Planned[] = [];
  const S = openStages;

  // Users: ten reps and two support agents, all on the standard profile.
  const userKeys: string[] = [];
  USER_NAMES.slice(0, COUNTS.users).forEach(([first, last], i) => {
    const key = `user-${pad(i + 1, 2)}`;
    userKeys.push(key);
    const local = `${first}.${last}`.toLowerCase().replace(/[^a-z.]/g, "");
    out.push({
      key,
      sobject: "User",
      fields: {
        FirstName: first,
        LastName: last,
        Username: `${local}.hcseed871@example.com`,
        Email: `${local}@example.com`,
        Alias: `hcs${pad(i + 1, 2)}`,
        CommunityNickname: `hcseed-${pad(i + 1, 2)}`,
        Title: i < 10 ? "Account Executive" : "Support Agent",
        Department: i < 10 ? "Sales" : "Support",
        ProfileId: tok("profile:Standard User"),
        TimeZoneSidKey: "Europe/London",
        LocaleSidKey: "en_GB",
        EmailEncodingKey: "UTF-8",
        LanguageLocaleKey: "en_US",
      },
    });
  });
  const reps = userKeys.slice(0, 10);
  const support = userKeys.slice(10);
  // Uneven ownership, so a few reps carry most of the book.
  const repWeights = [6, 5, 4, 4, 3, 3, 2, 2, 1, 1];
  const weightedRep = (): string => {
    let x = r() * repWeights.reduce((a, b) => a + b, 0);
    for (let i = 0; i < reps.length; i++) {
      x -= repWeights[i] as number;
      if (x < 0) return reps[i] as string;
    }
    return reps[0] as string;
  };

  // Accounts.
  const accountKeys: string[] = [];
  const accountOwner = new Map<string, string>();
  for (let i = 0; i < COUNTS.accounts; i++) {
    const key = `acct-${pad(i + 1)}`;
    accountKeys.push(key);
    const owner = weightedRep();
    accountOwner.set(key, owner);
    const name = `${CO_PREFIX[i % CO_PREFIX.length]} ${CO_SUFFIX[Math.floor(i / CO_PREFIX.length) % CO_SUFFIX.length]}`;
    out.push({
      key,
      sobject: "Account",
      fields: { Name: name, Industry: tok(`pick:Account.Industry:${int(0, 30, r)}`), Type: tok(`pick:Account.Type:${int(0, 9, r)}`), NumberOfEmployees: int(5, 2000, r), AnnualRevenue: int(2, 400, r) * 100_000, BillingCountry: "United Kingdom", Website: `https://${name.toLowerCase().replace(/[^a-z]+/g, "-")}.example.com`, OwnerId: ref(owner) },
    });
  }

  // Contacts: two or three per account.
  const contactKeys: string[] = [];
  const contactsOf = new Map<string, string[]>();
  for (let i = 0; i < COUNTS.contacts; i++) {
    const key = `cont-${pad(i + 1)}`;
    contactKeys.push(key);
    const account = accountKeys[Math.floor((i * COUNTS.accounts) / COUNTS.contacts)] as string;
    contactsOf.set(account, [...(contactsOf.get(account) ?? []), key]);
    const first = FIRST[i % FIRST.length] as string;
    const last = LAST[(i + 3 * Math.floor(i / FIRST.length)) % LAST.length] as string;
    out.push({
      key,
      sobject: "Contact",
      fields: { FirstName: first, LastName: last, Email: `${first}.${last}`.toLowerCase().replace(/[^a-z.]/g, "") + "@example.com", Title: pick(["Operations Manager", "Finance Director", "Head of IT", "Buyer", "Office Manager", "Managing Director"], r), AccountId: ref(account), OwnerId: ref(accountOwner.get(account) as string) },
    });
  }

  // Campaigns.
  const campaignKeys: string[] = [];
  ["Spring Webinar Series", "Autumn Trade Show", "Winter Renewal Mailing"].slice(0, COUNTS.campaigns).forEach((name, i) => {
    const key = `camp-${pad(i + 1, 2)}`;
    campaignKeys.push(key);
    out.push({ key, sobject: "Campaign", fields: { Name: name, IsActive: true, Status: tok(`pick:Campaign.Status:${i + 1}`), Type: tok(`pick:Campaign.Type:${i}`), StartDate: dateFrom(anchor, -300 + i * 100), EndDate: dateFrom(anchor, -270 + i * 100), BudgetedCost: 5000 * (i + 1), ActualCost: CAMPAIGN_COSTS[i] as number } });
  });

  // Opportunities. Closed: equal won and lost, each over five path kinds;
  // all but "direct" walk through two or more stages.
  const oppKeys: string[] = [];
  const noActivity = new Set<string>();
  const closedKinds: [string, number][] = [["straight", 35], ["skipped", 35], ["backwards", 30], ["late-start", 20], ["direct", 20]];
  const closedTotal = COUNTS.opportunities - 120;
  const perOutcome = closedTotal / 2;
  let o = 0;
  const addOpp = (path: (number | "won" | "lost")[], tags: string[], closeDate: string, opts: { nextStep: boolean }) => {
    o++;
    const key = `opp-${pad(o)}`;
    oppKeys.push(key);
    const account = accountKeys[int(0, accountKeys.length - 1, r)] as string;
    const owner = r() < 0.8 ? (accountOwner.get(account) as string) : weightedRep();
    const [first, ...rest] = path;
    out.push({
      key,
      sobject: "Opportunity",
      fields: {
        Name: `${pick(["Renewal", "Expansion", "New licences", "Pilot", "Services", "Upgrade"], r)} ${pad(o)}`,
        AccountId: ref(account),
        OwnerId: ref(owner),
        StageName: stage(first as number | "won" | "lost"),
        CloseDate: closeDate,
        Amount: int(5, 150, r) * 1000,
        LeadSource: tok(`pick:Opportunity.LeadSource:${int(0, 9, r)}`),
        Type: tok(`pick:Opportunity.Type:${int(0, 9, r)}`),
        NextStep: opts.nextStep ? pick(["Send proposal", "Book demo", "Agree pricing", "Legal review", "Confirm budget"], r) : null,
      },
      walk: rest.length ? { field: "StageName", steps: rest.map((x) => stage(x)) } : undefined,
      tags,
    });
    return key;
  };
  for (const won of [true, false]) {
    let made = 0;
    for (const [kind, n] of closedKinds) {
      const take = Math.round((n * perOutcome) / 140);
      for (let i = 0; i < take && made < perOutcome; i++, made++) {
        addOpp(closedPath(kind, won, S, r), ["closed", won ? "won" : "lost", kind], dateFrom(anchor, -int(10, 360, r)), { nextStep: r() < 0.3 });
      }
    }
  }
  // Open: spread over every open stage, at least 10 each.
  const openKinds = ["straight", "straight", "skipped", "backwards", "direct"];
  for (let i = 0; i < 120; i++) {
    const at = i % S;
    const kind = openKinds[Math.floor(i / S) % openKinds.length] as string;
    const pastDue = r() < 0.2;
    const key = addOpp(openPath(kind, at), ["open", kind, `at:${at}`, ...(pastDue ? ["past-due"] : [])], dateFrom(anchor, pastDue ? -int(5, 60, r) : int(10, 150, r)), { nextStep: r() >= 0.25 });
    if (r() < 0.2) noActivity.add(key);
  }

  // Leads over every source, statuses walked by update; a fifth converted.
  const leadKeys: string[] = [];
  for (let i = 0; i < COUNTS.leads; i++) {
    const key = `lead-${pad(i + 1)}`;
    leadKeys.push(key);
    const first = FIRST[(i + 11) % FIRST.length] as string;
    const last = LEAD_LAST[(i + 7 * Math.floor(i / FIRST.length)) % LEAD_LAST.length] as string;
    const converted = i % 5 === 0;
    const steps: Value[] = converted ? [tok("lead:working")] : i % 5 === 1 ? [] : i % 5 === 2 ? [tok("lead:working")] : i % 5 === 3 ? [tok("lead:working"), tok("lead:unqualified")] : r() < 0.5 ? [tok("lead:unqualified")] : [tok("lead:working")];
    out.push({
      key,
      sobject: "Lead",
      fields: { FirstName: first, LastName: last, Company: `${LEAD_LAST[(i * 3) % LEAD_LAST.length]} ${pick(CO_SUFFIX, r)}`, Email: `${first}.${last}.${pad(i + 1)}`.toLowerCase().replace(/[^a-z0-9.]/g, "") + "@example.com", LeadSource: tok(`pick:Lead.LeadSource:${i + Math.floor(i / 5)}`), Status: tok("lead:open"), Rating: tok(`pick:Lead.Rating:${int(0, 2, r)}`), OwnerId: ref(weightedRep()) },
      walk: steps.length ? { field: "Status", steps } : undefined,
      convert: converted ? { account: i % 10 === 0 ? ref(accountKeys[int(0, accountKeys.length - 1, r)] as string) : undefined, createOpportunity: i % 15 === 0 } : undefined,
      tags: converted ? ["converted"] : [],
    });
  }

  // Cases with their statuses walked.
  const casePaths: string[][] = [[], ["working"], ["working", "escalated"], ["working", "closed"], ["closed"], ["working", "escalated", "working", "closed"]];
  const caseWeights = [40, 50, 20, 60, 15, 15];
  const caseKeys: string[] = [];
  let c = 0;
  casePaths.forEach((path, pi) => {
    for (let i = 0; i < (caseWeights[pi] as number); i++) {
      c++;
      const key = `case-${pad(c)}`;
      caseKeys.push(key);
      const account = accountKeys[int(0, accountKeys.length - 1, r)] as string;
      const contacts = contactsOf.get(account) ?? [];
      out.push({
        key,
        sobject: "Case",
        fields: { Subject: pick(CASE_SUBJECTS, r), AccountId: ref(account), ContactId: contacts.length ? ref(pick(contacts, r)) : null, Origin: tok(`pick:Case.Origin:${int(0, 9, r)}`), Priority: tok(`pick:Case.Priority:${int(0, 9, r)}`), Status: tok("case:new"), OwnerId: ref(r() < 0.7 ? (pick(support, r) as string) : weightedRep()) },
        walk: path.length ? { field: "Status", steps: path.map((s) => tok(`case:${s}`)) } : undefined,
      });
    }
  });

  // Campaign members: half leads, half contacts, distinct within a campaign.
  campaignKeys.forEach((camp, ci) => {
    for (let i = 0; i < COUNTS.membersPerCampaign; i++) {
      const lead = i % 2 === 0;
      const who = lead ? (leadKeys[(ci * 97 + i * 7) % leadKeys.length] as string) : (contactKeys[(ci * 89 + i * 7) % contactKeys.length] as string);
      out.push({ key: `cmem-${pad(ci + 1, 2)}-${pad(i + 1)}`, sobject: "CampaignMember", fields: { CampaignId: ref(camp), [lead ? "LeadId" : "ContactId"]: ref(who) } });
    }
  });

  // Activities over the last twelve months, against the records above.
  const oppOwner = new Map(out.filter((p) => p.sobject === "Opportunity").map((p) => [p.key, (p.fields.OwnerId as Ref).ref]));
  const oppAccount = new Map(out.filter((p) => p.sobject === "Opportunity").map((p) => [p.key, (p.fields.AccountId as Ref).ref]));
  const leadOwner = new Map(out.filter((p) => p.sobject === "Lead").map((p) => [p.key, (p.fields.OwnerId as Ref).ref]));
  const caseOwner = new Map(out.filter((p) => p.sobject === "Case").map((p) => [p.key, (p.fields.OwnerId as Ref).ref]));
  const activeOpps = oppKeys.filter((k) => !noActivity.has(k));
  const target = (): { what?: string; who?: string; owner: string } => {
    const x = r();
    if (x < 0.5) {
      const opp = pick(activeOpps, r);
      const contacts = contactsOf.get(oppAccount.get(opp) as string) ?? [];
      return { what: opp, who: contacts.length && r() < 0.5 ? pick(contacts, r) : undefined, owner: oppOwner.get(opp) as string };
    }
    if (x < 0.7) {
      const account = pick(accountKeys, r);
      const contacts = contactsOf.get(account) ?? [];
      return { what: account, who: contacts.length ? pick(contacts, r) : undefined, owner: accountOwner.get(account) as string };
    }
    if (x < 0.85) {
      const lead = pick(leadKeys, r);
      return { who: lead, owner: leadOwner.get(lead) as string };
    }
    const kase = pick(caseKeys, r);
    return { what: kase, owner: caseOwner.get(kase) as string };
  };
  for (let i = 0; i < COUNTS.tasks; i++) {
    const t = target();
    const days = int(-365, 14, r); // a few due in the next fortnight
    out.push({
      key: `task-${pad(i + 1)}`,
      sobject: "Task",
      fields: { Subject: pick(TASK_SUBJECTS, r), ActivityDate: dateFrom(anchor, days), Status: tok(days < 0 ? "task:closed" : "task:open"), Priority: tok(`pick:Task.Priority:${int(0, 2, r)}`), OwnerId: ref(t.owner), ...(t.what ? { WhatId: ref(t.what) } : {}), ...(t.who ? { WhoId: ref(t.who) } : {}) },
    });
  }
  for (let i = 0; i < COUNTS.events; i++) {
    const t = target();
    const day = dateFrom(anchor, int(-365, 21, r));
    out.push({
      key: `evt-${pad(i + 1)}`,
      sobject: "Event",
      fields: { Subject: pick(EVENT_SUBJECTS, r), StartDateTime: `${day}T${pad(int(8, 16, r), 2)}:${pick(["00", "30"], r)}:00.000Z`, DurationInMinutes: pick([30, 45, 60, 90], r), OwnerId: ref(t.owner), ...(t.what ? { WhatId: ref(t.what) } : {}), ...(t.who ? { WhoId: ref(t.who) } : {}) },
    });
  }

  return { anchor, openStages: S, records: out };
}

/** Counts per object, and the work `seed` will do, for `plan` to print. */
export function summarise(plan: Plan): { creates: Record<string, number>; updates: number; walkedClosed: Record<string, number>; conversions: number; estimatedCalls: number } {
  const creates: Record<string, number> = {};
  let updates = 0;
  const walkedClosed: Record<string, number> = {};
  for (const p of plan.records) {
    creates[p.sobject] = (creates[p.sobject] ?? 0) + 1;
    updates += p.walk?.steps.length ?? 0;
    if (p.tags?.includes("closed") && p.walk) {
      const k = `${p.tags[1]} ${p.tags[2]}`;
      walkedClosed[k] = (walkedClosed[k] ?? 0) + 1;
    }
  }
  const conversions = plan.records.filter((p) => p.convert).length;
  // Creates in 200s, walks in rounds of at most 200 per object, each write with its pin read.
  const createCalls = Object.values(creates).reduce((a, n) => a + Math.ceil(n / 200), 0);
  const rounds = (sobject: string) => {
    const walked = plan.records.filter((p) => p.sobject === sobject && p.walk);
    let calls = 0;
    for (let step = 0; ; step++) {
      const n = walked.filter((p) => (p.walk?.steps.length ?? 0) > step).length;
      if (!n) break;
      calls += Math.ceil(n / 200);
    }
    return calls;
  };
  const writeCalls = createCalls + rounds("Opportunity") + rounds("Lead") + rounds("Case") + 1;
  return { creates, updates, walkedClosed, conversions, estimatedCalls: writeCalls * 2 + 20 };
}
