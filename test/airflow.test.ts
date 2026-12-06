import { afterEach, describe, expect, it } from "vitest";
import { MASK } from "../src/servers/airflow.js";
import { call, harness, type Harness } from "./helpers.js";

let h: Harness;
afterEach(async () => {
  await h.close();
});

interface Runs {
  dag_runs: { dag_run_id: string; state: string }[];
}

describe("airflow tools", () => {
  it("lists DAGs as slim rows", async () => {
    h = await harness("airflow");
    const out = (await call(h.client, "list_dags")).json() as { dags: { dag_id: string }[] };
    expect(out.dags.map((d) => d.dag_id)).toContain("etl_daily");
  });

  it("gotcha (a): list_variables masks values by default", async () => {
    h = await harness("airflow");
    const res = await call(h.client, "list_variables");
    expect(res.text).not.toContain("synthetic-secret-1");
    expect(res.text).not.toContain("ops@example.test");
    const out = res.json() as { revealed: boolean; variables: { key: string; value: string }[] };
    expect(out.revealed).toBe(false);
    expect(out.variables.every((v) => v.value === MASK)).toBe(true);
  });

  it("gotcha (a): reveal needs both the flag and allow_secrets", async () => {
    h = await harness("airflow");
    const refused = await call(h.client, "list_variables", { reveal: true });
    expect(refused.isError).toBe(true);
    expect(refused.text).toContain("allow_secrets");
    expect(refused.text).not.toContain("synthetic-secret-1");
    expect(h.standin.requests).toHaveLength(0); // refused before any upstream call
    await h.close();

    h = await harness("airflow", { allow_secrets: true });
    const shown = await call(h.client, "list_variables", { reveal: true });
    expect(shown.text).toContain("synthetic-secret-1");
    const still = await call(h.client, "list_variables");
    expect(still.text).not.toContain("synthetic-secret-1"); // default stays masked even with allow_secrets
  });

  it("gotcha (b): list_dag_runs sends no start_date filter, so queued runs with null start_date stay visible", async () => {
    h = await harness("airflow");
    const out = (await call(h.client, "list_dag_runs", { dag_id: "etl_daily" })).json() as Runs;
    const sent = h.standin.requests.at(-1)?.query ?? new URLSearchParams();
    expect([...sent.keys()].some((k) => k.startsWith("start_date"))).toBe(false);
    expect(out.dag_runs.map((r) => r.dag_run_id)).toContain("run_waiting");
  });

  it("gotcha (b): the state filter is exposed and forwarded", async () => {
    h = await harness("airflow");
    const out = (await call(h.client, "list_dag_runs", { dag_id: "etl_daily", state: ["queued"] })).json() as Runs;
    expect(h.standin.requests.at(-1)?.query.getAll("state")).toEqual(["queued"]);
    expect(out.dag_runs.map((r) => r.state)).toEqual(["queued"]);
  });

  it("gotcha (c): diagnose_stalled_dag checks is_paused first and stops there", async () => {
    h = await harness("airflow");
    const out = (await call(h.client, "diagnose_stalled_dag", { dag_id: "report_weekly" })).json() as { verdict: string };
    expect(out.verdict).toBe("paused");
    expect(h.standin.requests.map((r) => r.path)).toEqual(["/api/v2/dags/report_weekly"]); // no run/task lookups
  });

  it("diagnoses an unpaused DAG whose runs are queued but never started", async () => {
    h = await harness("airflow");
    const out = (await call(h.client, "diagnose_stalled_dag", { dag_id: "stuck_pipeline" })).json() as { verdict: string };
    expect(out.verdict).toBe("runs_queued_not_started");
    expect(h.standin.requests[0]?.path).toBe("/api/v2/dags/stuck_pipeline");
  });

  it("task log returns only the tail and reports dropped lines", async () => {
    h = await harness("airflow");
    const out = (await call(h.client, "get_task_log", { dag_id: "etl_daily", dag_run_id: "run_ok", task_id: "extract", tail_lines: 5 })).json() as {
      dropped_head_lines: number;
      log: string;
    };
    expect(out.dropped_head_lines).toBe(395);
    expect(out.log.split("\n")).toHaveLength(5);
    expect(out.log).toContain("line 400");
  });

  it("lists task instances including tasks with no state", async () => {
    h = await harness("airflow");
    const out = (await call(h.client, "list_task_instances", { dag_id: "etl_daily", dag_run_id: "run_live" })).json() as { task_instances: unknown[] };
    expect(out.task_instances).toHaveLength(3);
  });

  it("trigger_dag_run is refused unless allow_writes is true", async () => {
    h = await harness("airflow");
    const refused = await call(h.client, "trigger_dag_run", { dag_id: "etl_daily" });
    expect(refused.isError).toBe(true);
    expect(h.standin.requests.filter((r) => r.method === "POST")).toHaveLength(0);
    await h.close();

    h = await harness("airflow", { allow_writes: true });
    const done = (await call(h.client, "trigger_dag_run", { dag_id: "etl_daily", conf: { x: 1 } })).json() as { dag_run_id: string };
    expect(done.dag_run_id).toBe("manual__synthetic");
    expect(h.standin.requests.find((r) => r.method === "POST")?.body).toMatchObject({ conf: { x: 1 } });
  });

  it("surfaces a rejected credential as a clear tool error", async () => {
    h = await harness("airflow", {}, { env: { TEST_TOKEN: "wrong" } });
    const res = await call(h.client, "list_dags");
    expect(res.isError).toBe(true);
    expect(res.text).toContain("credential rejected");
    expect(res.text).not.toContain("wrong");
  });

  it("wait_for_dag_run times out on a queued run without real sleeping", async () => {
    let t = 0;
    const slept: number[] = [];
    h = await harness("airflow", {}, {
      now: () => t,
      sleep: (ms) => {
        slept.push(ms);
        t += ms;
        return Promise.resolve();
      },
    });
    const out = (await call(h.client, "wait_for_dag_run", { dag_id: "etl_daily", dag_run_id: "run_waiting", timeout_s: 60, poll_interval_s: 20 })).json() as { timed_out: boolean };
    expect(out.timed_out).toBe(true);
    expect(slept).toEqual([20000, 20000, 20000]);
    const ok = (await call(h.client, "wait_for_dag_run", { dag_id: "etl_daily", dag_run_id: "run_ok" })).json() as { timed_out: boolean };
    expect(ok.timed_out).toBe(false);
  });
});
