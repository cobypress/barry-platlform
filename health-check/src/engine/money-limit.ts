/**
 * The largest amount the engine takes as a real figure (DECISIONS.md 916): far past any real org's, and
 * below 2^53, so every whole unit up to it is held exactly. A deal's Amount past it is read as no amount
 * (extract/opportunities.ts); a printed sum past it, from many deals each just under it, isn't printed.
 */
export const MONEY_LIMIT = 1e15;

/** Whether an amount is a real figure: a number, within MONEY_LIMIT either way. */
export const printableMoney = (amount: number): boolean => Number.isFinite(amount) && Math.abs(amount) <= MONEY_LIMIT;
