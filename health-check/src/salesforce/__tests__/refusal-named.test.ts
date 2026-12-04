import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { MAX_ITEM_READS } from "../../extract/metadata-tooling.ts";
import { tooManyFlows, tooManyRules, toolingCountsIn } from "../refusal-words.ts";

// The Tooling read's two "too many" sentences are made when the step reads,
// outside any rule, and may come back from a checkpoint in another process
// (DECISIONS.md 909): their counts are worked out from the sentence as a
// finding's text holds it, only for our exact shape and limit; "one" in "one at
// a time" is set aside, no figure.

describe("the Tooling read's sentences give back what they write (DECISIONS.md 909)", () => {
  const rules = tooManyRules(2005, 8, MAX_ITEM_READS);
  const flows = tooManyFlows(2003, MAX_ITEM_READS);
  const one = (s: string) => [{ start: s.indexOf("one at a time"), end: s.indexOf("one at a time") + 3 }];

  test("a text holding the sentence gives its counts and the \"one\" set aside", () => {
    assert.deepEqual(toolingCountsIn([`Workflow Rules couldn't be read: ${rules}`], MAX_ITEM_READS), { values: { workflowRules: 2005, flows: 8, maxItemReads: MAX_ITEM_READS }, notFigures: [{ sentence: rules, spans: one(rules) }] });
    assert.deepEqual(toolingCountsIn([`Metadata couldn't be retrieved: ${flows}`], MAX_ITEM_READS), { values: { flows: 2003, maxItemReads: MAX_ITEM_READS }, notFigures: [{ sentence: flows, spans: one(flows) }] });
  });

  test("the rules sentence isn't also read as the flows one", () => {
    assert.deepEqual(toolingCountsIn([rules], MAX_ITEM_READS)?.values, { workflowRules: 2005, flows: 8, maxItemReads: MAX_ITEM_READS });
  });

  test("another limit, another shape, or no sentence: nothing", () => {
    assert.equal(toolingCountsIn([tooManyRules(2005, 8, MAX_ITEM_READS - 1)], MAX_ITEM_READS), null);
    assert.equal(toolingCountsIn(["There are 2005 Workflow Rules.", "We read one at a time.", null], MAX_ITEM_READS), null);
  });
});
