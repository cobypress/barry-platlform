import type { RuleContext } from "../engine/rule.ts";
import { holdsNameOrSecret } from "../narrative/guard.ts";

/** Any pseudonym token, an email, or a Salesforce id's shape: what the digest's name guard reads as a person or a secret. */
const GUARDED = [/\[\[[a-z]+[:\]]/, /@/, /\b(?=[a-zA-Z0-9]*\d)[a-zA-Z0-9]{15}(?:[a-zA-Z0-9]{3})?\b/];

/**
 * Whether an org's name can be written into a sentence: never one the privacy
 * pass or the digest's name guard would take for a person or a secret. A
 * status or stage named like an email or an id is no person, and saying so
 * would be false, so the sentence leaves that name out instead.
 */
export const sayable = (ctx: Pick<RuleContext, "pseudonyms">, name: string): boolean => !GUARDED.some((re) => re.test(name)) && !holdsNameOrSecret(name, ctx.pseudonyms) && ctx.pseudonyms.scrub(name) === name;
