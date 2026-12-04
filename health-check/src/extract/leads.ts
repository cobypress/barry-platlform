import { named } from "../engine/named.ts";
import { said, type Said } from "../engine/org-words.ts";
import { grouped } from "../engine/said-forms.ts";
import { FIELD_SPECS, planFields } from "./fields.ts";
import { tooLarge } from "./forecast.ts";
import { readCapped } from "./opportunities.ts";
import { readSoql, soqlWindow, type Extractor, type Sourced } from "./types.ts";

// No names, emails, phone numbers or company names: a funnel is counts and dates.
export type LeadRow = {
  Id: string;
  OwnerId: string;
  LeadSource: string | null;
  CreatedDate: string;
  IsConverted: boolean;
  ConvertedDate: string | null;
  ConvertedOpportunityId: string | null;
  ConvertedContactId: string | null;
};
export type LeadStatusChange = { Id: string; LeadId: string; CreatedDate: string };
export type CampaignRow = {
  Id: string;
  Type: string | null;
  ActualCost?: number | null;
  /** Its ActualCost was not finite or past MONEY_LIMIT, so it is read as none, as a blank one is (DECISIONS.md 919). Absent otherwise. */
  ActualCostTooLarge?: true;
};

/** A campaign whose cost is no real figure, read as none and marked (DECISIONS.md 919). Any other campaign as it is. */
export const campaignRead = (c: CampaignRow): CampaignRow => (tooLarge(c.ActualCost) ? { ...c, ActualCost: null, ActualCostTooLarge: true } : c);

/** What a figure that read campaign costs says of those it counted as not recorded for being too large (DECISIONS.md 919). Null when none were. */
export function campaignsTooLargeNote(campaignsTooLarge: number): Said | null {
  if (campaignsTooLarge === 1) return named(said`1 campaign has an actual cost too large to be a real figure, so we count it as having no cost recorded.`, { campaignsTooLarge });
  if (campaignsTooLarge > 1) return named(said`${grouped(campaignsTooLarge)} campaigns have an actual cost too large to be a real figure, so we count them as having no cost recorded.`, { campaignsTooLarge });
  return null;
}
export type CampaignMemberRow = { Id: string; CampaignId: string; LeadId: string | null };
export type LeadExtract = { leads: Sourced<LeadRow[]>; statusChanges: Sourced<LeadStatusChange[]>; campaigns: Sourced<CampaignRow[]>; members: Sourced<CampaignMemberRow[]> };

export const leadsExtractor: Extractor<LeadExtract> = {
  id: "leads",
  // 4: a campaign's ActualCost past MONEY_LIMIT is read as none and the campaign marked (DECISIONS.md 919),
  // so a checkpoint from 3, which may hold one as read, is read again rather than summed into spend.
  version: 4,
  partialKeys: ["leads", "lead-status", "campaign-members"],
  async run(ctx) {
    const since = soqlWindow("CreatedDate", ctx.windowStart, ctx.now);
    const campaignPlan = planFields(ctx, FIELD_SPECS.campaign);
    const costed = (read: Sourced<CampaignRow[]>): Sourced<CampaignRow[]> => (read.status === "ok" ? { ...read, data: read.data.map(campaignRead) } : read);
    return {
      leads: await readCapped<LeadRow>(ctx, "leads", "Id, OwnerId, LeadSource, CreatedDate, IsConverted, ConvertedDate, ConvertedOpportunityId, ConvertedContactId", "Lead", since),
      // Only that a status changed, and when: the old and new values aren't needed.
      statusChanges: await readCapped<LeadStatusChange>(ctx, "lead-status", "Id, LeadId, CreatedDate", "LeadHistory", `Field = 'Status' AND ${since}`),
      // The campaign's Name can name a partner, and no rule needs it.
      campaigns: campaignPlan.ok
        ? costed(await readSoql<CampaignRow>(ctx, `SELECT ${campaignPlan.select} FROM Campaign`, { missingFields: campaignPlan.missing }))
        : { status: "unavailable", reason: campaignPlan.reason, source: { kind: "soql", api: "rest", query: `SELECT ${FIELD_SPECS.campaign.required.join(", ")} FROM Campaign` } },
      members: await readCapped<CampaignMemberRow>(ctx, "campaign-members", "Id, CampaignId, LeadId", "CampaignMember", `LeadId != null AND ${since}`),
    };
  },
};
