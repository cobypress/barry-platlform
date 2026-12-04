import { SalesforceError, type CompositeAnswer, type CompositeRead } from "../salesforce/client.ts";

// A test's fake client answers the Composite call (DECISIONS.md 908) from its own
// describe and queryBatch, so a fake written for the route before 908 gives the
// fill-rate step the same answers through the new one. A whole-call failure of
// either (a throw that isn't Salesforce's answer to one read) fails the call.

type QueryAnswer = { ok: true; result: { records: unknown[]; totalSize: number } } | { ok: false; error: SalesforceError };
type Fake = { describe?: (object: string) => Promise<unknown>; queryBatch?: (soqls: string[]) => Promise<QueryAnswer[]> };

export function withCompositeRead<C extends object>(fake: C): C & { compositeRead: (reads: CompositeRead[]) => Promise<Map<string, CompositeAnswer>> } {
  const client = fake as Fake;
  return {
    ...fake,
    compositeRead: async (reads: CompositeRead[]) => {
      const out = new Map<string, CompositeAnswer>();
      const queries = reads.filter((r) => r.query !== undefined);
      const answers = queries.length ? await client.queryBatch!(queries.map((r) => r.query!)) : [];
      queries.forEach((r, i) => {
        const a = answers[i]!;
        out.set(r.referenceId, a.ok ? { ok: true, body: { records: a.result.records, totalSize: a.result.totalSize } } : { ok: false, error: a.error });
      });
      for (const r of reads) {
        if (r.describe === undefined) continue;
        try {
          out.set(r.referenceId, { ok: true, body: await client.describe!(r.describe) });
        } catch (err) {
          if (!(err instanceof SalesforceError)) throw err;
          out.set(r.referenceId, { ok: false, error: err });
        }
      }
      return new Map(reads.map((r) => [r.referenceId, out.get(r.referenceId)!]));
    },
  };
}
