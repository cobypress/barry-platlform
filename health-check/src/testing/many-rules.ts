import { Simulator, type SimulatorOptions } from "./simulator.ts";
import type { Transport, TransportRequest, TransportResponse } from "../salesforce/transport.ts";

/** The simulator, with this many more Workflow Rules listed than it holds: as an org past the item reads' limit. Tests only. */
export class ManyRules implements Transport {
  readonly #inner: Simulator;
  readonly #extra: number;
  constructor(options: SimulatorOptions, extra: number) {
    this.#inner = new Simulator(options);
    this.#extra = extra;
  }
  async send(request: TransportRequest): Promise<TransportResponse> {
    const r = await this.#inner.send(request);
    if (!/FROM\+WorkflowRule(?!\+WHERE)/.test(request.url) && !/FROM WorkflowRule(?! WHERE)/.test(decodeURIComponent(request.url).replace(/\+/g, " "))) return r;
    const body = JSON.parse(r.text) as { totalSize: number; records: unknown[] };
    for (let i = 0; i < this.#extra; i++) body.records.push({ attributes: { type: "WorkflowRule" }, Id: `01Q${String(i).padStart(15, "0")}`, Name: `Rule_${i}`, TableEnumOrId: "Account", NamespacePrefix: null });
    body.totalSize = body.records.length;
    return { status: r.status, header: (name) => r.header(name), text: JSON.stringify(body) };
  }
}
