import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { plainWords, ukDates } from "../format.ts";
import { fieldsUnseen, objectAbsent, refusalSentence } from "../../salesforce/refusal-words.ts";
import { readableReason } from "../../extract/types.ts";
import { COUNTS_DISAGREE, NOT_SEEN_WHOLE, ONLY_OWN_TOKENS } from "../../extract/inventory.ts";

// Engine sentences as a customer reads them (night 3 reading pass, DECISIONS.md 328).

const say = (text: string): string => plainWords(ukDates(text));

describe("the calibration, in sentences the generic swap used to break", () => {
  test("each reads as English", () => {
    assert.equal(say("The expected stages are the ones the calibration marks as required: Legal Review"), "The expected stages are the ones you told us are required: Legal Review");
    assert.equal(say("4 of them at 10 minutes a year each, agreed in the calibration"), "4 of them at 10 minutes a year each, as agreed with you");
    assert.equal(say("The calibration has no price for a seat of: acmecpq."), "We have no agreed price for a seat of acmecpq.");
    assert.equal(say("Marked as an integration in the calibration"), "Marked by you as integrations");
    for (const text of ["the ones the calibration marks as required", "agreed in the calibration", "The calibration has no price"]) assert.doesNotMatch(say(text), /what we agreed with you (marks|has)|in what we agreed/);
  });
});

describe("engine words and formats", () => {
  test("guards are checks, and Health Check is Salesforce's tool", () => {
    assert.equal(say("Every guard passed: no owned records."), "Every check passed: no owned records.");
    assert.equal(say("These seats can't be counted as savings until their guards pass."), "These seats can't be counted as savings until every check on them passes.");
    assert.equal(say("Your Health Check score is 62. We use 80 as a working target."), "Salesforce's own security tool, Health Check, scores your settings at 62. We use 80 as a working target.");
  });

  test("months, seat prices, one deal, and a campaign shortfall read as a person writes them", () => {
    assert.equal(say("from 8 in 2026-02 to 5 in 2026-09"), "from 8 in Feb 2026 to 5 in Sep 2026");
    assert.equal(say("a run on 2026-02-03 and run hc-2026-10-31-ab12cd34"), "a run on 3 Feb 2026 and run hc-2026-10-31-ab12cd34");
    assert.equal(say("15 Salesforce seats at 1200 GBP a year, from the calibration"), "15 Salesforce seats at £1,200 a year, from what we agreed with you");
    assert.equal(say("1 deals affected"), "1 deal affected");
    assert.equal(say("12 deals affected"), "12 deals affected");
    assert.equal(say("£315,000 campaign spend to date"), "£315,000 more spent than won back, to date");
    assert.equal(say("2 of the 21 affected deals have no amount. We don't impute one"), "2 of the 21 affected deals have no amount. We don't estimate one");
  });
});

// Every engine sentence holding "the connected user" or "isn't available in
// this org", found by grep and filled in, and what a customer reads of it
// (DECISIONS.md 829). Salesforce won't say whether a refused object is missing
// or hidden, so neither may the printed words. The engine's sentences are its
// own functions' output where it exports one, so a change there shows here.

const VIEW_ALL_DATA = "SELECT PermissionSet.PermissionsViewAllData FROM PermissionSetAssignment WHERE AssigneeId = '<the connected user>' AND PermissionSet.HasActivationRequired = false";

const REFUSAL_TABLE: ReadonlyArray<readonly [string, string]> = [
  // salesforce/refusal-words.ts refusalSentence: an INVALID_TYPE refusal.
  [refusalSentence("CronTrigger", "not_available", "INVALID_TYPE"), "CronTrigger can't be read through Salesforce's API in this org."],
  [refusalSentence("SetupAuditTrail", "refused", "INVALID_TYPE"), "SetupAuditTrail can't be read through Salesforce's API in this org."],
  [refusalSentence("ForecastingType", "not_available", "INVALID_TYPE"), "Forecasting isn't switched on in this org, or the access we were given doesn't include it."],
  // salesforce/refusal-words.ts objectAbsent, with the describe's reason after it.
  [objectAbsent("ActivityUsrConnectionStatus", "Salesforce's describe doesn't list it."), "ActivityUsrConnectionStatus can't be read through Salesforce's API in this org: Salesforce's describe doesn't list it."],
  // salesforce/refusal-words.ts fieldsUnseen, one field and several.
  [fieldsUnseen(["Case.Origin"]), "Case.Origin couldn't be seen in this org: it may not exist, or the access we were given may not include it, so this can't be measured."],
  [fieldsUnseen(["Opportunity.Probability", "OpportunityStage.DefaultProbability"]), "Opportunity.Probability and OpportunityStage.DefaultProbability couldn't be seen in this org: they may not exist, or the access we were given may not include them, so this can't be measured."],
  // extract/types.ts readableReason, and the sentences that pass a refusal on after their own words.
  [readableReason("sObject type 'ForecastingQuota' is not supported."), "ForecastingQuota can't be read through Salesforce's API in this org."],
  ["The Apex code couldn't be read: ApexClass isn't available in this org, or to the connected user.", "The Apex code couldn't be read: ApexClass can't be read through Salesforce's API in this org."],
  ["Apex triggers couldn't be read, so only classes were checked: ApexTrigger isn't available in this org, or to the connected user.", "Apex triggers couldn't be read, so only classes were checked: ApexTrigger can't be read through Salesforce's API in this org."],
  ["Page layouts, which couldn't be read: Layout isn't available in this org, or to the connected user.", "Page layouts, which couldn't be read: Layout can't be read through Salesforce's API in this org."],
  ["The Metadata API refused this connection, and reading the same through the Tooling API didn't work either: FlowDefinition isn't available in this org, or to the connected user.", "The Metadata API refused this connection, and reading the same through the Tooling API didn't work either: FlowDefinition can't be read through Salesforce's API in this org."],
  // domains/utilisation: Einstein Activity Capture, and the reports rule's exclusion.
  ["Einstein Activity Capture isn't switched on in this org, or the connected user can't see it, so there's nothing to check.", "Einstein Activity Capture isn't switched on in this org, or the access we were given doesn't include it, so there's nothing to check."],
  ["Private reports the connected user can't see", "Private reports kept by individual users"],
  // domains/adoption partialHistory, at a sentence's start and after words already begun.
  ["The login history shows logins for 3 of the 12 people who logged in during the window, so the connection can probably see only its own logins. Give the connected user the Monitor Login History permission, then run the check again.", "The login history shows logins for 3 of the 12 people who logged in during the window, so the connection can probably see only its own logins. Give the person who connected Salesforce the Monitor Login History permission, then run the check again."],
  // domains/historic-pipeline/probability: the probabilities refused, or answered as not there.
  ["Salesforce refused the connected user the probability set on each stage, so there's nothing to hold how often deals are won against.", "Salesforce refused the person who connected Salesforce the probability set on each stage, so there's nothing to hold how often deals are won against."],
  ["Salesforce didn't give us the probability set on each stage: it answered that the field isn't there for the connected user, so there's nothing to hold how often deals are won against.", "Salesforce didn't give us the probability set on each stage: it answered that the field isn't there for the person who connected Salesforce, so there's nothing to hold how often deals are won against."],
  // domains/lead-funnel: no Lead Status history.
  ["We couldn't measure first responses: we found no recorded change to Lead Status on any of the 40 leads converted in the window. Either Salesforce isn't keeping a history of that field, or we can't see it. A lead answered only by a change of status would look unanswered. Check that field history tracking is on for Lead Status and that the connected user can see the field. Later runs will measure from the day it's kept.", "We couldn't measure first responses: we found no recorded change to Lead Status on any of the 40 leads converted in the window. Either Salesforce isn't keeping a history of that field, or we can't see it. A lead answered only by a change of status would look unanswered. Check that field history tracking is on for Lead Status and that the person who connected Salesforce can see the field. Later runs will measure from the day it's kept."],
  // extract/report-definitions.ts: private reports uncounted.
  ["Only a user who can manage all private reports can count other people's, and the connected user can't.", "Only a user who can manage all private reports can count other people's, and the person who connected Salesforce can't."],
  // extract/inventory.ts.
  [NOT_SEEN_WHOLE, "The person who connected Salesforce can't see every record, so a count would show only part."],
  [COUNTS_DISAGREE, "Salesforce's record count and the records the person who connected Salesforce can count differ by more than a tenth, so some records may be hidden from them."],
  ["We couldn't tell whether the connected user sees every record: No permission set assignments were visible for the connected user.", "We couldn't tell whether the person who connected Salesforce sees every record: No permission set assignments were visible for the person who connected Salesforce."],
  [ONLY_OWN_TOKENS, "The person who connected Salesforce can only see its own authorisations."],
  // extract/record-types.ts accessOf: why the user's access is unknown.
  ["We couldn't look the connected user up by their username: User couldn't be read, because Salesforce refused this read.", "We couldn't look the person who connected Salesforce up by their username: User couldn't be read, because Salesforce refused this read."],
  ["We couldn't find the connected user by their username.", "We couldn't find the person who connected Salesforce by their username."],
  ["The connected user's id isn't the shape of a Salesforce id.", "The person who connected Salesforce's id isn't the shape of a Salesforce id."],
  ["The connected user's permission set assignments couldn't be read: PermissionSetAssignment couldn't be read, because Salesforce refused this read.", "The person who connected Salesforce's permission set assignments couldn't be read: PermissionSetAssignment couldn't be read, because Salesforce refused this read."],
  ["No permission set assignments were visible for the connected user.", "No permission set assignments were visible for the person who connected Salesforce."],
  ["The connected user's object permissions couldn't be read: ObjectPermissions couldn't be read, because Salesforce refused this read.", "The person who connected Salesforce's object permissions couldn't be read: ObjectPermissions couldn't be read, because Salesforce refused this read."],
  // domains/data-quality record-type use: the access evidence, its exclusion, and the reasons.
  ["We couldn't tell which objects the connected user sees every record of. The run wasn't told which user connected.", "We couldn't tell which objects the person who connected Salesforce sees every record of. The run wasn't told which user connected."],
  [`Objects the connected user holds View All Records on. They hold View All Data, so they see every record on the objects we count. View All Data read with: ${VIEW_ALL_DATA}`, `Objects the person who connected Salesforce holds View All Records on. They hold View All Data, so they see every record on the objects we count. View All Data read with: ${VIEW_ALL_DATA.replace("<the connected user>", "<the person who connected Salesforce>")}`],
  ["Objects the connected user holds View All Records on. They don't hold View All Data, so we count only objects among these, and they see every record on the objects we count.", "Objects the person who connected Salesforce holds View All Records on. They don't hold View All Data, so we count only objects among these, and they see every record on the objects we count."],
  ["Objects where the connected user can't see every record: 2 (Empty_Object__c and Invoice__c)", "Objects where the person who connected Salesforce can't see every record: 2 (Empty_Object__c and Invoice__c)"],
  ["We couldn't tell which records the connected user can see, so finding none on a record type would prove nothing. The run wasn't told which user connected.", "We couldn't tell which records the person who connected Salesforce can see, so finding none on a record type would prove nothing. The run wasn't told which user connected."],
  ["None of your 6 record types could be judged: the connected user can't see every record on 4 objects.", "None of your 6 record types could be judged: the person who connected Salesforce can't see every record on 4 objects."],
  // extract/org-profile.ts: where the Metadata API's presence comes from.
  ["Professional Edition includes the Metadata API; whether the connected user may use it is learned by reading.", "Professional Edition includes the Metadata API; whether the person who connected Salesforce may use it is learned by reading."],
  // Not the connected user: connected apps' users stay as they are.
  ["All 4 connected users are healthy.", "All 4 connected users are healthy."],
];

describe("what a customer reads when Salesforce won't say whether a thing is missing or hidden (DECISIONS.md 829)", () => {
  for (const [engine, printed] of REFUSAL_TABLE) {
    test(engine, () => {
      assert.equal(plainWords(engine), printed);
      assert.doesNotMatch(printed, /the connected user|  | ,|exist may/i);
    });
  }

  test("the engine's sentences are its own: the table holds them as rules know them", () => {
    assert.equal(refusalSentence("CronTrigger", "not_available", "INVALID_TYPE"), "CronTrigger isn't available in this org, or to the connected user.");
    assert.equal(fieldsUnseen(["Case.Origin"]), "Case.Origin couldn't be seen in this org: it may not exist, or the connected user may not have access to it, so this can't be measured.");
  });

  test("no printed sentence says the object isn't in the org", () => {
    for (const [, printed] of REFUSAL_TABLE) assert.doesNotMatch(printed, /isn't available in this org/);
  });
});
