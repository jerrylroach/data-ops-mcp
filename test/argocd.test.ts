import { afterEach, describe, expect, it } from "vitest";
import { parseLogStream } from "../src/servers/argocd.js";
import { call, harness, type Harness } from "./helpers.js";

let h: Harness;
afterEach(async () => {
  await h.close();
});

describe("argocd tools", () => {
  it("lists slim application rows and filters by project", async () => {
    h = await harness("argocd");
    const all = (await call(h.client, "list_applications")).json() as { total: number };
    expect(all.total).toBe(2);
    const fin = (await call(h.client, "list_applications", { project: "finance" })).json() as { applications: { name: string; health_status: string }[] };
    expect(fin.applications).toEqual([expect.objectContaining({ name: "ledger-worker", health_status: "Degraded" })]);
  });

  it("gets one application with resource health", async () => {
    h = await harness("argocd");
    const app = (await call(h.client, "get_application", { name: "payments-api" })).json() as { resources: { kind: string }[] };
    expect(app.resources.map((r) => r.kind)).toEqual(["Deployment", "Service"]);
  });

  it("gotcha (e): get_logs returns the tail window, not the head", async () => {
    h = await harness("argocd");
    const out = (await call(h.client, "get_logs", { name: "payments-api", tail_lines: 10 })).json() as { log: string; total_lines: number };
    expect(h.standin.requests.at(-1)?.query.get("tailLines")).toBe("10");
    expect(out.total_lines).toBe(10);
    expect(out.log).toContain("worker line 1000");
    expect(out.log).not.toContain("worker line 990");
    expect(out.log).toContain("worker line 991");
  });

  it("surfaces an error frame in the log stream", () => {
    expect(() => parseLogStream('{"error":{"message":"pod gone"}}')).toThrow(/pod gone/);
  });
});
