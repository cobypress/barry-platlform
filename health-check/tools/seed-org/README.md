# Seed org

This tool fills our own Salesforce test org with made-up records, so a real check of it gives the rules something to find (DECISIONS.md 871, KAN-135). It is separate from the engine. The engine stays read-only. This tool imports nothing from `src/salesforce/`, nothing under `src/` imports it, and it reaches Salesforce only by running the `sf` command line tool. Our code never sees a token.

## The pin: one org only

This machine's `sf` is also signed in to customer orgs and to our production org. So before every command, and again before every single write, the tool reads the org's `Organization` row through the alias. It stops unless all of these are true:

- the alias given is exactly `hc-seed`
- the org id is exactly `00Dd300000AoOm9EAF`
- the org type is `Developer Edition`
- the org is not a sandbox

Nothing overrides the pin: no flag, environment variable or argument. To point the tool at another org, someone has to change `pin.ts` in a reviewed commit.

## Commands

```bash
node tools/seed-org/cli.ts plan
node tools/seed-org/cli.ts setup  --org hc-seed --state "/Users/cobypress/Desktop/Black Cloud/orchestration/health-check/seed-org-state"
node tools/seed-org/cli.ts seed   --org hc-seed --state "/Users/cobypress/Desktop/Black Cloud/orchestration/health-check/seed-org-state"
node tools/seed-org/cli.ts tick   --org hc-seed --state "<same folder>"
node tools/seed-org/cli.ts status --org hc-seed --state "<same folder>"
node tools/seed-org/cli.ts wipe   --org hc-seed --state "<same folder>" --yes
```

`--state` is required for every command except `plan`, and it must be a folder outside the repo. A worktree is deleted after merge, and the state has to outlive it. `--date YYYY-MM-DD` is optional and defaults to today.

- **plan** prints what `seed` would create: counts per object, the number of stage and status updates, the closed deals by outcome and path, and an estimate of the `sf` calls. It writes nothing and doesn't need an org.
- **setup** switches on field history for Lead Status in this one org, and changes nothing else (DECISIONS.md 885). It reads the Lead object's own settings and its Status field from the org (`sf project retrieve start`), sets `enableHistory` on the object and `trackHistory` on the field, checks that nothing else in either file changed, and deploys just those two files (`sf project deploy start`), with a dry run first. If both are already on, it deploys nothing. If the org refuses, it stops and prints the org's words. Set Audit Fields stays off.
- **seed** creates the data set. It keeps every id it makes in `state.json`, under our own key, and saves after every call. Run it again and it creates only what's missing. If it was stopped partway, it carries on from where it stopped. The org's stage names, lead and case statuses and picklist values are read from the org, not assumed. It prints a count of the `sf` calls it made. A full seed takes about 100.
- **tick** moves time forward by one day of ordinary work (DECISIONS.md 885). Each day it makes a cohort: 40 deals, 30 leads and 20 cases dated that day, owned across our users. Each is given its days ahead when it is made. A deal walks one or two stages a day along one of four paths (straight through, skipping Needs Analysis, sent back from Id. Decision Makers to Value Proposition, or starting late) and closes three to six days after it was made. It is won or lost by a rate that differs by path (deals that skip a stage or are sent back are won less often) and by owner. Half of the worked leads are converted into an existing account one or two days after they were made, and their deals are walked and closed the same way. Every case is worked and closed within ten days; some are escalated and sent back to Working, some closed and reopened. On its first run it also closes down the first seed's open deals over the next three days, so no stage is left holding them, after reading from the org the stage of any deal the seed did not record. The first seed's own leads and cases change now and then as before, and it logs 12 tasks and 4 events dated that day. What it does depends only on the state and the date. The plan is saved before the first write; a tick stopped partway carries on from where it stopped when run again on the same date, and a date already ticked does nothing. Everything it makes goes in the state, so `wipe` removes it too. A tick makes about 40 `sf` calls and prints the count; the tests check every day stays under 600. Run it once a day.
- **status** reads counts per object from the org and from the state and says where they differ. It also reads the number of opportunity, lead and case history rows, how many closed deals have two or more history rows, data storage used and API requests used.
- **wipe** sends a delete only for ids in the state, never for the result of a query. A delete also takes whatever Salesforce removes along with that record, such as contact roles, line items, history and activities attached to it. To keep that small, it deletes children before parents, and it keeps any account that holds a task, event, contact, deal or case the state doesn't hold. It also keeps any campaign with a member the state doesn't hold. Salesforce never deletes users, so ours are deactivated instead, which frees their licences. A later `seed` turns them back on. `wipe` needs `--yes`.

## What the tool checks before it uses the state

The state is a file anyone can edit, so the tool doesn't trust it.

- Every id in it must be a 15 or 18 character Salesforce id with its own object's prefix (for example 001 for an account, 00T for a task). If one isn't, the command stops before it writes or deletes anything.
- A user is deactivated or reactivated only if the org, read at that moment, shows it is one of ours: its email is at example.com, its username carries our marker, and it isn't the user `sf` signs in as. Anything else stops the command first.

The tool looks up the username behind `hc-seed` once per command, with `sf alias list`. It then gives that username, not the alias, to the pin read and to every write. A username belongs to one org, so if another session re-points the alias partway through a run, the writes still can't go elsewhere. The username is never printed or stored, and it is removed from any `sf` error text the tool prints.

## What it makes (version 1, records only)

Every name is invented and every email is at `example.com`. There are no phone numbers.

- 12 users on the Standard User profile: 10 sales reps and 2 support agents. They never sign in.
- 120 accounts and 300 contacts.
- 400 opportunities. 140 are closed won and 140 closed lost. Of each, 120 were walked through their stages one update at a time, along four kinds of path: straight through, skipping a stage, going backwards, and starting late. The other 20 were created already closed. The 120 open deals are spread over every open stage, 15 per stage in a new org. Some have close dates in the past, some have no next step and some have no activity.
- 300 leads, 60 from each source, with statuses walked by update. 60 are converted. 30 of them join an existing account and 30 make a new one. 20 of the conversions also create an opportunity.
- 200 cases with status changes made by update.
- 800 tasks and 300 events over the last 12 months, plus a few in the coming weeks.
- 3 campaigns with 40 members each, each with an actual cost (4,200, 8,800 and 16,350) so cost per lead can be read. The first seed made them without one; running `seed` again sets it, once, and makes nothing else. Salesforce creates campaigns only for a user with the Marketing User box ticked. On the first real run (3 December 2026) the signed-in user didn't have it, so the org refused the campaigns and their members were skipped. Once someone ticks that box on the user `sf` signs in as, running `seed` again will add them.

Leads are converted with a short piece of anonymous Apex (`sf apex run`). The REST API has no way to convert a lead.

## When the history-based checks first have something to read

A simulation in the tests (`tools/seed-org-sim/`) runs `seed`, `setup` and a `tick` a day against the fake org, and each evening puts the fake org's records through the engine's own analysis with the run's date set to that day. It lives apart from this folder because it reads the engine, which this tool may not. Counted in ticks after the seed (tick 1 is the day after it):

| Check | First tick |
|---|---|
| Stage probability: every open stage tested | 2 or 3 |
| Stage probability: first stage named (Qualification, Needs Analysis) | 5 |
| Stage probability: Prospecting named | 7 |
| Stage probability: Negotiation/Review named | 23 |
| Stage probability: Perception Analysis named | 29 |
| Path insights: first insight (deals that skipped Needs Analysis won less often) | 7 |
| Lead response checks (Lead Status history, after `setup`) | 7 |
| Case status paths measured | 15 |
| Lead journey measured | 32 |

Value Proposition, Id. Decision Makers and Proposal/Price Quote are tested but not named in 32 ticks: the share of their deals that were won sits too close to the 50%, 60% and 75% Salesforce sets on them. The case status paths wait for their own least lag of 14 days, and the lead journey for its 30 days, counted from the day after history begins; no cohort size can hurry either. The days hold on the fake org with every tick run once a day; on the real org a missed day moves them on.

## What it can't do: the time limit

Salesforce stamps a history row with the moment the change is made. After `seed`, every stage and status change happened on the day of the seed. Time in stage, stuck deals, stage velocity and lead response time only look real as `tick` runs day after day. What Salesforce stamps itself can't be hurried at all: login history needs four whole months, reports older than 90 days and cases over six full months take that long. No created date is back-dated, and no org setting is switched on to allow it. Task and event dates are spread over the past year because those fields can be set freely.

Salesforce archives tasks and events more than a year old, so the oldest seeded activity will gradually drop out of ordinary queries.

## Tests

```bash
node --test "tools/seed-org/**/*.test.ts"
```

```bash
node --test "tools/seed-org-sim/**/*.test.ts"   # the simulation, about 30 seconds
```

The tests run against a fake `sf` and never touch an org. They cover the pin's refusals, a plan that's the same twice, a seed that creates each planned count and nothing more on a second run, a seed that fails partway and resumes without duplicates, a wipe that sends deletes only for ids in the state and keeps parents holding other records, a state with bad ids or someone else's user stopping wipe before anything is deleted, the alias being re-pointed in the middle of a run, the username never being printed or stored, a tick, and the import boundary between this tool and the engine, the daily cohort and the first seed's deals closed down, a tick stopped partway resuming with no duplicates, `wipe` removing what ticks made, campaign costs set once on an old state, `setup` changing only its one element per file and stopping on the org's refusal, and the real state file loading read-only.
