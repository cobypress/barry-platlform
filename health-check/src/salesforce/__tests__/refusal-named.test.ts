import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { namedIn, notFiguresIn, withNamedValues } from "../../engine/named.ts";
import { MAX_ITEM_READS } from "../../extract/metadata-tooling.ts";
import { tooManyFlows, tooManyRules } from "../refusal-words.ts";

// The Tooling read's two "too many" sentences are made when the step reads,
// outside any rule (DECISIONS.md 909): their counts are named there, and a
// finding takes them only where its own text holds the sentence whole, only the
// values the sentence writes; "one" in "one at a time" is set aside, no figure.

describe("the Tooling read's sentences name what they write (DECISIONS.md 909)", () => {
  const rules = tooManyRules(2005, 8, MAX_ITEM_READS);
  const flows = tooManyFlows(2003, MAX_ITEM_READS);
  const one = (s: string) => [{ start: s.indexOf("one at a time"), end: s.indexOf("one at a time") + 3 }];

  test("a finding whose text holds the sentence whole takes its counts and the \"one\" set aside", () => {
    withNamedValues(() => {
      assert.deepEqual(namedIn([`Workflow Rules couldn't be read: ${rules}`], "aut.legacy-workflow-rules"), { workflowRules: 2005, flows: 8, maxItemReads: MAX_ITEM_READS });
      assert.deepEqual(namedIn([`Flows couldn't be read: ${flows}`], "aut.flow-count"), { flows: 2003, maxItemReads: MAX_ITEM_READS });
      assert.deepEqual(notFiguresIn([`Workflow Rules couldn't be read: ${rules}`], "aut.legacy-workflow-rules"), [{ sentence: rules, spans: one(rules) }]);
      assert.deepEqual(notFiguresIn([`Flows couldn't be read: ${flows}`], "aut.flow-count"), [{ sentence: flows, spans: one(flows) }]);
    });
  });

  test("a text that doesn't hold the sentence whole takes nothing from it", () => {
    withNamedValues(() => {
      assert.equal(namedIn(["There are 2005 Workflow Rules."], "aut.legacy-workflow-rules"), null);
      assert.equal(notFiguresIn(["We read one at a time."], "aut.legacy-workflow-rules"), null);
    });
  });
});
