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
node tools/seed-org/cli.ts seed   --org hc-seed --state "/Users/cobypress/Desktop/Black Cloud/orchestration/health-check/seed-org-state"
node tools/seed-org/cli.ts tick   --org hc-seed --state "<same folder>"
node tools/seed-org/cli.ts status --org hc-seed --state "<same folder>"
node tools/seed-org/cli.ts wipe   --org hc-seed --state "<same folder>" --yes
```

`--state` is required for every command except `plan`, and it must be a folder outside the repo. A worktree is deleted after merge, and the state has to outlive it. `--date YYYY-MM-DD` is optional and defaults to today.

- **plan** prints what `seed` would create: counts per object, the number of stage and status updates, the closed deals by outcome and path, and an estimate of the `sf` calls. It writes nothing and doesn't need an org.
- **seed** creates the data set. It keeps every id it makes in `state.json`, under our own key, and saves after every call. Run it again and it creates only what's missing. If it was stopped partway, it carries on from where it stopped. The org's stage names, lead and case statuses and picklist values are read from the org, not assumed. It prints a count of the `sf` calls it made. A full seed takes about 100.
- **tick** moves time forward by one day of ordinary work. It moves a few open deals on a stage and closes some won and some lost, changes some lead and case statuses, and logs 12 tasks and 4 events dated that day. What it does depends only on the state and the date. It is saved before the first write, and a date that has already been ticked does nothing. Run it once a day.
- **status** reads counts per object from the org and from the state and says where they differ. It also reads the number of opportunity, lead and case history rows, how many closed deals have two or more history rows, data storage used and API requests used.
- **wipe** deletes only the records whose ids are in the state. It never deletes the result of a query. It deletes children before parents. It keeps any account that still has a contact, deal or case the state doesn't hold, because deleting the account would take that record with it. Salesforce never deletes users, so ours are deactivated instead, which frees their licences. A later `seed` turns them back on. `wipe` needs `--yes`.

## What it makes (version 1, records only)

Every name is invented and every email is at `example.com`. There are no phone numbers.

- 12 users on the Standard User profile: 10 sales reps and 2 support agents. They never sign in.
- 120 accounts and 300 contacts.
- 400 opportunities. 140 are closed won and 140 closed lost. Of each, 120 were walked through their stages one update at a time, along four kinds of path: straight through, skipping a stage, going backwards, and starting late. The other 20 were created already closed. The 120 open deals are spread over every open stage, 15 per stage in a new org. Some have close dates in the past, some have no next step and some have no activity.
- 300 leads, 60 from each source, with statuses walked by update. 60 are converted. 30 of them join an existing account and 30 make a new one. 20 of the conversions also create an opportunity.
- 200 cases with status changes made by update.
- 800 tasks and 300 events over the last 12 months, plus a few in the coming weeks.
- 3 campaigns with 40 members each. Salesforce creates campaigns only for a user with the Marketing User box ticked. On the first real run (3 December 2026) the signed-in user didn't have it, so the org refused the campaigns and their members were skipped. Once someone ticks that box on the user `sf` signs in as, running `seed` again will add them.

Leads are converted with a short piece of anonymous Apex (`sf apex run`). The REST API has no way to convert a lead.

## What it can't do: the time limit

Salesforce stamps a history row with the moment the change is made. After `seed`, every stage and status change happened on the day of the seed. Time in stage, stuck deals, stage velocity, lead response time and any rule based on logins won't look real until `tick` has run over many days. No created date is back-dated, and no org setting is switched on to allow it. Task and event dates are spread over the past year because those fields can be set freely.

Salesforce archives tasks and events more than a year old, so the oldest seeded activity will gradually drop out of ordinary queries.

## Tests

```bash
node --test "tools/seed-org/**/*.test.ts"
```

The tests run against a fake `sf` and never touch an org. They cover the pin's refusals, a plan that's the same twice, a seed that creates each planned count and nothing more on a second run, a seed that fails partway and resumes without duplicates, a wipe that touches only ids in the state, a tick, and the import boundary between this tool and the engine.
