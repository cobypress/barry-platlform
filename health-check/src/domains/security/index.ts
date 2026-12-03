import { fieldDescribeExtractor } from "../../extract/fields.ts";
import { aside, named } from "../../engine/named.ts";
import { userKinds } from "../user-kinds.ts";
import { loginsExtractor, usersExtractor, type UserRow } from "../../extract/users.ts";
import { customObjectsExtractor, orgExtractor, recordCountsExtractor, type SharingDefaults } from "../../extract/configuration.ts";
import { orgDocumentationExtractor } from "../../extract/documentation.ts";
import { accessExtractor, holdersOf, PRIVILEGED_RULES, privilegedHolding, privilegedPermissionsExtractor, securityHealthExtractor, type AccessData, type HealthRiskRow, type PrivilegedPermission } from "../../extract/security.ts";
import { notSized, plural, segmentRate, type NotMeasurableResult, type Rule, type RuleContext, type RuleResult } from "../../engine/rule.ts";
import type { DomainModule } from "../types.ts";
import { WHERE } from "../where.ts";
import { joinSaid, org, passedOn, said, type Said, word } from "../../engine/org-words.ts";

// Every title, summary, recommendation and reason is written with `said`, and
// every name the org chose with `org`, so the digest can say which words are the
// org's (DECISIONS.md 655, 657). A reason passed on from an extract quotes
// Salesforce and stays plain: unknown.

// Working limits, stated in findings as our judgement rather than Salesforce's.
const HEALTH_SCORE_TARGET = 80;
const HEALTH_SCORE_POOR = 60;
const PRIVILEGED_SHARE_LIMIT = 10;
const PRIVILEGED_MIN_USERS = 3;
const MAX_LISTED_SETTINGS = 5;
const ADMIN_PROFILE = "System Administrator";
const EXPECTED_PRIVILEGED_KINDS = new Set(["admin", "integration", "system"]);
const OPEN_ACCESS = new Set(["Edit", "ReadEditTransfer"]);
// Our judgement: in a smaller profile, one person's extra access is too ordinary to flag.
const MIN_PEERS = 5;
const MAX_LISTED = 8;
// Our own fixed names for the core objects, held as literals so a sentence can quote them as ours.
const SHARING_FIELDS = [["Account", "DefaultAccountAccess"], ["Contact", "DefaultContactAccess"], ["Opportunity", "DefaultOpportunityAccess"], ["Lead", "DefaultLeadAccess"]] as const satisfies ReadonlyArray<readonly [string, keyof SharingDefaults]>;

const riskGroups = (risks: HealthRiskRow[]): number => new Set(risks.map((r) => r.SettingGroup ?? "No group")).size;
const kindOf = (ctx: RuleContext, id: string): string | undefined => userKinds(ctx).find((u) => u.userId.slice(0, 15) === id.slice(0, 15))?.kind;

const healthScore: Rule = {
  id: "sec.health-check-score",
  version: 1,
  domain: "security",
  title: "Salesforce Security Health Check score",
  where: WHERE.securityHealthCheck,
  evaluate(ctx): RuleResult | RuleResult[] {
    const { score, risks } = ctx.data(securityHealthExtractor);
    if (score.status !== "ok") return { outcome: "not_measurable", reason: `The Health Check score couldn't be read: ${score.reason}`, evidence: [ctx.ev(score.source, { count: null })] };
    const raw = score.data[0]?.Score;
    const value = raw === null || raw === undefined || raw.trim() === "" ? NaN : Number(raw);
    if (!Number.isFinite(value)) return { outcome: "not_measurable", reason: said`Salesforce returned no Health Check score for this org.`, evidence: [ctx.ev(score.source, { count: score.data.length })] };
    const evidence = [ctx.ev(score.source, { count: 1, note: aside("Scored by Salesforce against its own baseline, unless the org has imported a custom one", "one") })];
    if (value >= HEALTH_SCORE_TARGET) {
      // A good score can sit on a high risk the weighting hides, so it needs the settings behind it.
      if (risks.status !== "ok") return { outcome: "not_measurable", reason: named(said`The score is ${value}, but the settings behind it couldn't be read: ${passedOn(risks.reason)}`, { value }), evidence };
      return { outcome: "pass", summary: named(said`The Health Check score is ${value}, at or above our working target of ${HEALTH_SCORE_TARGET}.`, { value, healthScoreTarget: HEALTH_SCORE_TARGET }), evidence, segmentsChecked: [{ dimension: "setting group", segments: riskGroups(risks.data) }], facts: { score: value } };
    }
    return {
      outcome: "issue",
      title: said`Salesforce rates your security settings below target`,
      summary: named(said`Your Health Check score is ${value}. We use ${HEALTH_SCORE_TARGET} as a working target, which is our judgement rather than a Salesforce threshold.`, { value, healthScoreTarget: HEALTH_SCORE_TARGET }),
      recommendation: said`Work through the high-risk settings first, because they carry the most weight in the score.`,
      recommendationType: "change",
      severity: value < HEALTH_SCORE_POOR ? "high" : "medium",
      confidence: "high",
      evidence,
      value: notSized(said`A security gap is a risk to manage, not a figure we can put in revenue or hours.`),
      effort: { size: "M" },
      owner: "Salesforce admin",
      dependencies: ["Check each change with whoever owns single sign-on and integrations, because session and password settings can lock out logins"],
      segmentsChecked: risks.status === "ok" ? [{ dimension: "setting group", segments: riskGroups(risks.data) }] : [],
      facts: { score: value, target: HEALTH_SCORE_TARGET },
    };
  },
};

const healthRisks: Rule = {
  id: "sec.health-check-risks",
  version: 1,
  domain: "security",
  title: "Security settings below Salesforce's standard",
  where: WHERE.securityHealthCheck,
  evaluate(ctx): RuleResult | RuleResult[] {
    const { risks } = ctx.data(securityHealthExtractor);
    if (risks.status !== "ok") return { outcome: "not_measurable", reason: `Health Check settings couldn't be read: ${risks.reason}`, evidence: [ctx.ev(risks.source, { count: null })] };
    if (risks.data.length === 0) return { outcome: "not_measurable", reason: said`Salesforce returned no Health Check settings, so we can't say they meet the standard.`, evidence: [ctx.ev(risks.source, { count: 0 })] };
    const high = risks.data.filter((r) => r.RiskType === "HIGH_RISK");
    const medium = risks.data.filter((r) => r.RiskType === "MEDIUM_RISK");
    const known = new Set(["HIGH_RISK", "MEDIUM_RISK", "MEETS_STANDARD"]);
    const other = risks.data.filter((r) => !known.has(r.RiskType)).length;
    const evidence = [ctx.ev(risks.source, { count: risks.data.length, exclusions: other ? [`${plural(other, "setting")} with a risk type other than high, medium or meets standard`] : [] })];
    const segments = [{ dimension: "setting group", segments: riskGroups(risks.data) }, { dimension: "risk type", segments: new Set(risks.data.map((r) => r.RiskType)).size }];
    if (high.length === 0 && medium.length === 0) return { outcome: "pass", summary: named(said`None of the ${risks.data.length} settings Salesforce checks is rated high or medium risk.`, { data: risks.data.length }), evidence, segmentsChecked: segments };
    const label = (r: HealthRiskRow): string => `${r.SettingGroup ?? "No group"}: ${r.Setting}${r.OrgValue || r.StandardValue ? ` (yours: ${r.OrgValue ?? "not set"}, standard: ${r.StandardValue ?? "not stated"})` : ""}`;
    return {
      outcome: "issue",
      title: high.length > 0 ? said`High-risk security settings need changing` : said`Some security settings are below Salesforce's standard`,
      summary: named(said`Of ${plural(risks.data.length, "setting")} Salesforce checks, ${high.length} ${high.length === 1 ? "is" : "are"} rated high risk and ${medium.length} medium risk.`, { data: risks.data.length, high: high.length, medium: medium.length }),
      recommendation: said`Bring the high-risk settings up to Salesforce's standard value, then plan the medium-risk ones.`,
      recommendationType: "change",
      severity: high.length > 0 ? "high" : "low",
      confidence: "high",
      evidence,
      value: notSized(said`A security gap is a risk to manage, not a figure we can put in revenue or hours.`),
      effort: { size: high.length > MAX_LISTED_SETTINGS ? "M" : "S" },
      owner: "Salesforce admin",
      dependencies: ["Check each change with whoever owns single sign-on and integrations"],
      segmentsChecked: segments,
      subjects: [...high, ...medium].slice(0, MAX_LISTED_SETTINGS).map((r) => ({ type: "setting", label: label(r) })),
      facts: { highRisk: high.length, mediumRisk: medium.length, settings: risks.data.length },
    };
  },
};

/** `label` and `why` are our own sentences, made with said where each rule is declared. */
function privilegeRule(options: { id: (typeof PRIVILEGED_RULES)[PrivilegedPermission]; title: string; permission: PrivilegedPermission; label: Said; severity: "high" | "medium"; why: Said }): Rule {
  return {
    id: options.id,
    version: 1,
    domain: "security",
    title: options.title,
    evaluate(ctx): RuleResult | RuleResult[] {
      const privileged = ctx.data(privilegedPermissionsExtractor);
      // The inventory's holders count the same way, so its figure is this one (DECISIONS.md 735).
      const held = privilegedHolding(privileged, ctx.data(usersExtractor), options.permission);
      if (!held.ok) return { outcome: "not_measurable", reason: held.reason, evidence: [ctx.ev(held.source, { count: null })] };
      const { sets, assignments } = privileged;
      if (sets.status !== "ok" || assignments.status !== "ok") throw new Error("unreachable");
      const { active, holders, holds, fromProfile, fromSet } = held.holding;
      const granting = sets.data.filter((s) => s[options.permission]);
      const expected = (u: UserRow): boolean => {
        const kind = kindOf(ctx, u.Id);
        if (kind) return EXPECTED_PRIVILEGED_KINDS.has(kind);
        return u.Profile?.Name === ADMIN_PROFILE;
      };

      const result = segmentRate(active, holds, { profile: (u) => u.Profile?.Name ?? "No profile", "how it's granted": (u) => (fromSet.has(u.Id) ? "permission set" : fromProfile(u) ? "profile" : "not held") }, { segmentLimit: 100, minSegment: 1 });
      const unexpected = holders.filter((u) => !expected(u));
      const tooMany = holders.length >= PRIVILEGED_MIN_USERS && result.rate > PRIVILEGED_SHARE_LIMIT;
      const evidence = [ctx.ev(sets.source, { count: granting.length }), ctx.ev(assignments.source, { count: assignments.data.length, exclusions: ["Inactive users", "Non-standard user types"] })];
      if (!tooMany && unexpected.length === 0) {
        return { outcome: "pass", summary: named(said`${options.label}: ${holders.length} of ${active.length} active users, all of them admins or calibrated system accounts.`, { holders: holders.length, active: active.length }), evidence, segmentsChecked: result.segmentsChecked, facts: { holders: holders.length, active: active.length, unexpected: 0 } };
      }
      return {
        outcome: "issue",
        title: unexpected.length > 0 ? said`${options.label} is held by people outside your admin team` : said`Too many people hold ${options.label}`,
        summary: named(said`${options.label}: ${holders.length} of ${active.length} active users (${result.rate}%), ${unexpected.length} of them outside the admin profile and the accounts calibrated as admin or system. ${options.why}`, { holders: holders.length, active: active.length, rate: [result.rate, "percent"], unexpected: unexpected.length }),
        recommendation: said`Remove ${options.label} from anyone who doesn't need it, and give them the specific object access they do need.`,
        recommendationType: "change",
        severity: options.severity,
        confidence: "high",
        evidence,
        value: notSized(said`A security gap is a risk to manage, not a figure we can put in revenue or hours.`),
        effort: { size: "S" },
        owner: "Salesforce admin",
        dependencies: ["Check what each person uses this access for before removing it"],
        segmentsChecked: result.segmentsChecked,
        subjects: (unexpected.length > 0 ? unexpected : holders).map((u) => ({ type: "user", label: ctx.userLabel(u.Id) })),
        facts: { holders: holders.length, active: active.length, unexpected: unexpected.length, rate: result.rate },
      };
    },
  };
}

const modifyAllData = privilegeRule({
  id: PRIVILEGED_RULES.PermissionsModifyAllData,
  title: "Who can change every record",
  permission: "PermissionsModifyAllData",
  label: said`Modify All Data`,
  severity: "high",
  why: said`This overrides sharing, so ${word("one")} compromised or careless login can change or delete anything.`,
});

const viewAllData = privilegeRule({
  id: PRIVILEGED_RULES.PermissionsViewAllData,
  title: "Who can read every record",
  permission: "PermissionsViewAllData",
  label: said`View All Data`,
  severity: "medium",
  why: said`This overrides sharing, so these people can read and export every record.`,
});

const sharingDefaults: Rule = {
  id: "sec.sharing-defaults",
  version: 1,
  domain: "security",
  title: "Organisation-wide sharing defaults",
  where: WHERE.sharingSettings,
  evaluate(ctx): RuleResult | RuleResult[] {
    const sharing = ctx.data(orgExtractor);
    if (sharing.status !== "ok") return { outcome: "not_measurable", reason: `Sharing defaults couldn't be read: ${sharing.reason}`, evidence: [ctx.ev(sharing.source, { count: null })] };
    const row = sharing.data[0];
    const read = SHARING_FIELDS.map(([object, field]) => ({ object, access: row?.[field] ?? null })).filter((r) => r.access !== null);
    if (read.length === 0) return { outcome: "not_measurable", reason: said`Salesforce returned no sharing defaults.`, evidence: [ctx.ev(sharing.source, { count: 0 })] };
    const open = read.filter((r) => OPEN_ACCESS.has(r.access!));
    const evidence = [ctx.ev(sharing.source, { count: read.length, exclusions: ["Custom objects", "Sharing rules, which can only widen these defaults"] })];
    const segments = [{ dimension: "object", segments: read.length }];
    if (open.length === 0) return { outcome: "pass", summary: named(said`None of the ${read.length} core objects is public read/write by default.`, { read: read.length }), evidence, segmentsChecked: segments };
    return {
      outcome: "issue",
      title: said`Everyone can edit some core records by default`,
      summary: said`${joinSaid(open.map((r) => said`${r.object}`), ", ")} ${open.length === 1 ? "is" : "are"} public read/write, so every internal user can change those records. Salesforce's guidance is to set defaults at the most restrictive level the business can work with, then open access up with roles and sharing rules.`,
      recommendation: said`Decide with the business who needs to edit these records. Small teams may choose this on purpose, and if so, record that decision.`,
      recommendationType: "investigate",
      severity: "medium",
      // Open sharing can be a deliberate choice, and only the customer can say.
      confidence: "medium",
      evidence,
      value: notSized(said`A security gap is a risk to manage, not a figure we can put in revenue or hours.`),
      effort: { size: "M", note: "Tightening a default recalculates sharing and can change what people see" },
      owner: "Salesforce admin",
      dependencies: ["Test any change in a sandbox, because reports and automation can depend on this access"],
      segmentsChecked: segments,
      subjects: open.map((r) => ({ type: "object", label: r.object })),
      facts: { openObjects: open.length, objects: read.length },
    };
  },
};


// Least privilege beyond Modify and View All Data (roadmap 3.2, DECISIONS.md 202).
// Only custom profiles for internal users, and only permission sets of the org's
// own: a standard profile or a package's set isn't the customer's to remove.

/** The org's own permission sets, by id, and who holds each, directly or through an assigned group. */
function holdings(access: AccessData, sets: Array<{ Id: string; Label: string; IsCustom: boolean; NamespacePrefix: string | null }>): { ours: Map<string, string>; holders: Map<string, Set<string>> } {
  return { ours: new Map(sets.filter((s) => s.IsCustom && !s.NamespacePrefix).map((s) => [s.Id, s.Label])), holders: holdersOf(access) ?? new Map() };
}

function accessGap(ctx: RuleContext): NotMeasurableResult | null {
  const { permissionSets } = ctx.data(orgDocumentationExtractor);
  const access = ctx.data(accessExtractor);
  const users = ctx.data(usersExtractor);
  for (const [what, read] of [["Users", users], ["Permission sets", permissionSets], ["Profiles", access.profiles], ["Permission set assignments", access.assignments], ["Permission set groups", access.groupComponents]] as const) {
    if (read.status !== "ok") return { outcome: "not_measurable", reason: said`${what} couldn't be read: ${passedOn(read.reason)}`, evidence: [ctx.ev(read.source, { count: null })] };
  }
  return null;
}

const unusedAccess: Rule = {
  id: "sec.unused-access",
  version: 1,
  domain: "security",
  title: "Profiles and permission sets nobody uses",
  evaluate(ctx): RuleResult {
    const gap = accessGap(ctx);
    if (gap) return gap;
    const { permissionSets } = ctx.data(orgDocumentationExtractor);
    const access = ctx.data(accessExtractor);
    const users = ctx.data(usersExtractor);
    if (permissionSets.status !== "ok" || access.profiles.status !== "ok" || users.status !== "ok") throw new Error("unreachable");
    const inUse = new Set(users.data.filter((u) => u.IsActive).map((u) => u.Profile?.Name ?? ""));
    // Internal users only: the users read holds no portal or community users, so their profiles would all look empty.
    const custom = access.profiles.data.filter((p) => p.IsCustom && p.Profile && (p.Profile.UserType ?? "Standard") === "Standard");
    const emptyProfiles = custom.filter((p) => !inUse.has(p.Profile!.Name)).map((p) => p.Profile!.Name).sort();
    const { ours, holders } = holdings(access, permissionSets.data);
    const emptySets = [...ours].filter(([id]) => !holders.get(id)?.size).map(([, label]) => label).sort();
    const evidence = [
      ctx.ev(access.profiles.source, { count: custom.length, exclusions: ["Standard profiles", "Profiles for portal and community users"] }),
      ctx.ev(permissionSets.source, { count: ours.size, exclusions: ["Standard permission sets", "Installed packages' permission sets"] }),
      ctx.ev(access.assignments.source, { count: access.assignments.status === "ok" ? access.assignments.data.length : null, exclusions: ["Inactive users"], note: "A set inside a permission set group counts as held by everyone the group is assigned to" }),
    ];
    const segments = [{ dimension: "kind", segments: 2 }, { dimension: "profile", segments: custom.length }];
    const facts = { emptyProfiles: emptyProfiles.length, customProfiles: custom.length, emptySets: emptySets.length, ownSets: ours.size };
    if (emptyProfiles.length + emptySets.length === 0) {
      return { outcome: "pass", summary: named(said`All ${plural(custom.length, "custom profile")} ${custom.length === 1 ? "has" : "have"} active users, and all ${plural(ours.size, "permission set")} of your own ${ours.size === 1 ? "is" : "are"} held by someone.`, { custom: custom.length, size: ours.size }), evidence, segmentsChecked: segments, facts };
    }
    const profilesPart = emptyProfiles.length ? named(said`${emptyProfiles.length} of ${plural(custom.length, "custom profile")} ${emptyProfiles.length === 1 ? "has" : "have"} no active users`, { emptyProfiles: emptyProfiles.length, custom: custom.length }) : null;
    const setsPart = emptySets.length ? named(said`${emptySets.length} of ${plural(ours.size, "permission set")} of your own ${emptySets.length === 1 ? "is" : "are"} held by nobody, directly or through a group`, { emptySets: emptySets.length, size: ours.size }) : null;
    const parts = profilesPart && setsPart ? said`${profilesPart}, and ${setsPart}` : (profilesPart ?? setsPart ?? said``);
    return {
      outcome: "issue",
      title: said`Some profiles and permission sets aren't used by anyone`,
      summary: said`${parts}. Each one is more to review whenever access changes, and an unused ${word("one")} can be given out again without anyone checking what it grants.`,
      recommendation: said`Check each with whoever set it up, then delete the ones nobody needs, starting with any that grant wide access.`,
      recommendationType: "investigate",
      severity: "low",
      confidence: "high",
      evidence,
      value: notSized(said`A security gap is a risk to manage, not a figure we can put in revenue or hours.`),
      effort: { size: "S" },
      owner: "Salesforce admin",
      dependencies: ["Check that no automation, flow or integration relies on a profile or set before deleting it"],
      segmentsChecked: segments,
      subjects: [...emptyProfiles.map((label) => ({ type: "profile", label })), ...emptySets.map((label) => ({ type: "permission set", label }))],
      facts,
    };
  },
};

const peerOutliers: Rule = {
  id: "sec.peer-outlier-access",
  version: 2,
  domain: "security",
  title: "People with access nobody else on their profile has",
  evaluate(ctx): RuleResult {
    const gap = accessGap(ctx);
    if (gap) return gap;
    const { permissionSets } = ctx.data(orgDocumentationExtractor);
    const access = ctx.data(accessExtractor);
    const users = ctx.data(usersExtractor);
    if (permissionSets.status !== "ok" || users.status !== "ok") throw new Error("unreachable");
    const { ours, holders } = holdings(access, permissionSets.data);
    // Sets granting Modify or View All Data are judged by their own checks, so they aren't counted twice.
    const { sets: privileged } = ctx.data(privilegedPermissionsExtractor);
    if (privileged.status === "ok") for (const set of privileged.data) ours.delete(set.Id);
    // Admins hold what they need to run the org, so they're nobody's peers here.
    const people = users.data.filter((u) => u.IsActive && u.Profile && u.Profile.Name !== ADMIN_PROFILE);
    const byProfile = new Map<string, UserRow[]>();
    for (const u of people) byProfile.set(u.Profile!.Name, [...(byProfile.get(u.Profile!.Name) ?? []), u]);
    const compared = [...byProfile].filter(([, members]) => members.length >= MIN_PEERS).sort(([a], [b]) => a.localeCompare(b));
    const outliers: Array<{ user: UserRow; profile: string; set: string }> = [];
    for (const [profile, members] of compared) {
      for (const [id, label] of [...ours].sort(([, a], [, b]) => a.localeCompare(b))) {
        const holding = members.filter((u) => holders.get(id)?.has(u.Id));
        if (holding.length === 1) outliers.push({ user: holding[0]!, profile, set: label });
      }
    }
    const evidence = [
      ctx.ev(access.assignments.source, { count: access.assignments.status === "ok" ? access.assignments.data.length : null, exclusions: ["Inactive users", "System administrators", named(`Profiles with fewer than ${MIN_PEERS} active users`, { minPeers: MIN_PEERS }), "Standard and installed packages' permission sets", privileged.status === "ok" ? "Sets granting Modify or View All Data, which have their own checks" : "Which sets grant Modify or View All Data couldn't be read, so they're compared like any other"] }),
      ctx.ev(users.source, { count: people.length }),
    ];
    const segments = [{ dimension: "profile", segments: compared.length }, { dimension: "permission set", segments: ours.size }];
    const facts = { people: new Set(outliers.map((o) => o.user.Id)).size, grants: outliers.length, profiles: compared.length };
    if (compared.length === 0) return { outcome: "pass", summary: named(said`No profile has ${MIN_PEERS} or more active users to compare.`, { minPeers: MIN_PEERS }), evidence, segmentExemptReason: `Profiles with fewer than ${MIN_PEERS} active users aren't compared.` };
    if (outliers.length === 0) return { outcome: "pass", summary: named(said`Across ${plural(compared.length, "profile")} with ${MIN_PEERS} or more people, nobody holds a permission set of your own that no colleague on the same profile has.`, { compared: compared.length, minPeers: MIN_PEERS }), evidence, segmentsChecked: segments, facts };
    const listed = outliers.slice(0, MAX_LISTED).map((o) => said`${org(o.set)} (${org(o.profile)})`);
    return {
      outcome: "issue",
      title: said`Some people hold access nobody else on their profile has`,
      summary: named(said`${plural(facts.people, "person", "people")} ${facts.people === 1 ? "holds" : "hold"} a permission set that nobody else on their profile does: ${joinSaid(listed, ", ")}${outliers.length > MAX_LISTED ? said`, and ${outliers.length - MAX_LISTED} more` : ""}. Access given to ${word("one")} person for ${word("one")} job tends to stay after the job is done.`, { people: facts.people }),
      recommendation: said`Check with each person's manager whether they still need it, and remove it if not. If they do, write down why.`,
      recommendationType: "investigate",
      severity: "low",
      // One person's extra access can be right: a team lead, or a temporary job.
      confidence: "medium",
      evidence,
      value: notSized(said`A security gap is a risk to manage, not a figure we can put in revenue or hours.`),
      effort: { size: "S" },
      owner: "Salesforce admin",
      segmentsChecked: segments,
      subjects: [...new Map(outliers.map((o) => [o.user.Id, { type: "user", label: ctx.userLabel(o.user.Id) }])).values()],
      facts,
      records: { object: "User", rows: outliers.map((o) => ({ id: o.user.Id, problem: `Holds ${o.set}, which nobody else on the ${o.profile} profile has` })), fix: "Ask their manager whether they still need it, and remove it if not" },
    };
  },
};

export const securityModule: DomainModule = {
  id: "security",
  cloud: "sales",
  label: "Security and access",
  extractors: [usersExtractor, fieldDescribeExtractor, loginsExtractor, securityHealthExtractor, privilegedPermissionsExtractor, recordCountsExtractor, customObjectsExtractor, orgDocumentationExtractor, accessExtractor],
  rules: [healthScore, healthRisks, modifyAllData, viewAllData, sharingDefaults, unusedAccess, peerOutliers],
};
