import { afterEach, describe, expect, it } from "vitest";
import { call, harness, type Harness } from "./helpers.js";

let h: Harness;
afterEach(async () => {
  await h.close();
});

describe("spark history tools", () => {
  it("gotcha (d): list_applications requires a name filter and makes no upstream call without one", async () => {
    h = await harness("spark_history");
    for (const args of [{}, { name: "" }, { name: "   " }]) {
      const res = await call(h.client, "list_applications", args);
      expect(res.isError).toBe(true);
    }
    expect(h.standin.requests).toHaveLength(0);
  });

  it("filters by name case-insensitively", async () => {
    h = await harness("spark_history");
    const out = (await call(h.client, "list_applications", { name: "nightly" })).json() as { matched: number; applications: { id: string }[] };
    expect(out.matched).toBe(2);
    expect(out.applications.map((a) => a.id)).not.toContain("app-20260111-0003");
  });

  it("gets one application and lists failed stages", async () => {
    h = await harness("spark_history");
    const app = (await call(h.client, "get_application", { app_id: "app-20260110-0001" })).json() as { name: string };
    expect(app.name).toBe("nightly-aggregate");
    const st = (await call(h.client, "list_stages", { app_id: "app-20260110-0001" })).json() as { stages: { status: string; failureReason?: string }[] };
    expect(st.stages.find((s) => s.status === "FAILED")?.failureReason).toContain("synthetic");
  });

  it("unknown application is a clear error", async () => {
    h = await harness("spark_history");
    const res = await call(h.client, "get_application", { app_id: "nope" });
    expect(res.isError).toBe(true);
    expect(res.text).toContain("not found");
  });
});
