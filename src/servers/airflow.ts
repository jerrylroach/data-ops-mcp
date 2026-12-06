import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";
import { arr, fail, instancesSummary, ok, pick, READ_ONLY, rec, safe, str, WRITE, type Runtime } from "../runtime.js";
import { pollUntil } from "../wait.js";

const API = "/api/v2";
export const MASK = "***MASKED***";
export const RUN_STATES = ["queued", "running", "success", "failed"] as const;
const TERMINAL = new Set(["success", "failed"]);
const instance = z.string().optional().describe("Instance name from config; omit for the default");

export const AIRFLOW_TOOLS = [
  "list_instances",
  "list_dags",
  "list_dag_runs",
  "list_task_instances",
  "get_task_log",
  "diagnose_stalled_dag",
  "wait_for_dag_run",
  "list_variables",
  "trigger_dag_run",
] as const;

const enc = encodeURIComponent;

export function registerAirflow(server: McpServer, rt: Runtime): void {
  server.registerTool(
    "list_instances",
    { title: "List instances", description: "Configured Airflow instances (no credentials).", inputSchema: {}, annotations: READ_ONLY },
    safe(() => Promise.resolve(ok(instancesSummary(rt)))),
  );

  server.registerTool(
    "list_dags",
    {
      title: "List DAGs",
      description: "Read-only. DAGs with paused flag and schedule summary.",
      inputSchema: {
        instance,
        name_pattern: z.string().optional().describe("Substring match on dag_id"),
        paused: z.boolean().optional().describe("Filter by paused flag"),
        limit: z.number().int().min(1).max(200).default(50),
      },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, name_pattern, paused, limit }) => {
      const { client } = await rt.client(inst);
      const body = rec(await client.json({ path: `${API}/dags`, query: { limit, dag_id_pattern: name_pattern, paused } }));
      return ok({
        total: body["total_entries"],
        dags: arr(body["dags"]).map((d) =>
          pick(rec(d), ["dag_id", "is_paused", "timetable_summary", "next_dagrun_run_after", "tags", "last_parsed_time"]),
        ),
      });
    }),
  );

  server.registerTool(
    "list_dag_runs",
    {
      title: "List DAG runs",
      description:
        "Read-only. Runs of a DAG, newest first. Filter with `state` (queued/running/success/failed). Deliberately has no start_date filter: queued runs have a null start date and would disappear.",
      inputSchema: {
        instance,
        dag_id: z.string().min(1),
        state: z.array(z.enum(RUN_STATES)).optional(),
        limit: z.number().int().min(1).max(200).default(25),
      },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, dag_id, state, limit }) => {
      const { client } = await rt.client(inst);
      const body = rec(
        await client.json({ path: `${API}/dags/${enc(dag_id)}/dagRuns`, query: { limit, order_by: "-run_after", state } }),
      );
      return ok({ total: body["total_entries"], dag_runs: arr(body["dag_runs"]).map(slimRun) });
    }),
  );

  server.registerTool(
    "list_task_instances",
    {
      title: "List task instances",
      description: "Read-only. Task instances of one DAG run with state and try number.",
      inputSchema: {
        instance,
        dag_id: z.string().min(1),
        dag_run_id: z.string().min(1),
        state: z.array(z.string()).optional(),
        limit: z.number().int().min(1).max(500).default(100),
      },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, dag_id, dag_run_id, state, limit }) => {
      const { client } = await rt.client(inst);
      const body = rec(
        await client.json({ path: `${API}/dags/${enc(dag_id)}/dagRuns/${enc(dag_run_id)}/taskInstances`, query: { limit, state } }),
      );
      return ok({ total: body["total_entries"], task_instances: arr(body["task_instances"]).map(slimTask) });
    }),
  );

  server.registerTool(
    "get_task_log",
    {
      title: "Get task log",
      description: "Read-only. Log of one task try; returns the last `tail_lines` lines and says if earlier lines were dropped.",
      inputSchema: {
        instance,
        dag_id: z.string().min(1),
        dag_run_id: z.string().min(1),
        task_id: z.string().min(1),
        try_number: z.number().int().min(1).default(1),
        tail_lines: z.number().int().min(1).max(5000).default(200),
      },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, dag_id, dag_run_id, task_id, try_number, tail_lines }) => {
      const { client } = await rt.client(inst);
      const path = `${API}/dags/${enc(dag_id)}/dagRuns/${enc(dag_run_id)}/taskInstances/${enc(task_id)}/logs/${String(try_number)}`;
      const text = await client.text({ path, accept: "application/json" });
      const lines = logLines(text);
      const dropped = Math.max(0, lines.length - tail_lines);
      return ok({ try_number, total_lines: lines.length, dropped_head_lines: dropped, log: lines.slice(dropped).join("\n") });
    }),
  );

  server.registerTool(
    "diagnose_stalled_dag",
    {
      title: "Diagnose stalled DAG",
      description:
        "Read-only. Explains why a DAG is not progressing. Checks is_paused FIRST and stops there if true; otherwise inspects queued/running runs and their unscheduled tasks.",
      inputSchema: { instance, dag_id: z.string().min(1) },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, dag_id }) => {
      const { client } = await rt.client(inst);
      const dag = rec(await client.json({ path: `${API}/dags/${enc(dag_id)}` }));
      if (dag["is_paused"] === true) {
        return ok({ dag_id, verdict: "paused", detail: "The DAG is paused. Unpause it before investigating anything else." });
      }
      const runs = rec(
        await client.json({ path: `${API}/dags/${enc(dag_id)}/dagRuns`, query: { limit: 10, order_by: "-run_after", state: ["queued", "running"] } }),
      );
      const active = arr(runs["dag_runs"]).map(slimRun);
      if (active.length === 0) {
        return ok({ dag_id, verdict: "no_active_runs", detail: "Not paused and no queued or running runs; check the schedule or trigger a run.", is_paused: false });
      }
      const report = [];
      for (const run of active) {
        const runId = String(run["dag_run_id"]);
        const tis = rec(await client.json({ path: `${API}/dags/${enc(dag_id)}/dagRuns/${enc(runId)}/taskInstances`, query: { limit: 200 } }));
        const counts: Record<string, number> = {};
        for (const t of arr(tis["task_instances"])) {
          const s = str(rec(t)["state"], "none");
          counts[s] = (counts[s] ?? 0) + 1;
        }
        report.push({ run, task_state_counts: counts });
      }
      const hasQueuedRunOnly = active.every((r) => r["state"] === "queued");
      return ok({
        dag_id,
        verdict: hasQueuedRunOnly ? "runs_queued_not_started" : "runs_active",
        is_paused: false,
        detail: hasQueuedRunOnly
          ? "Runs are queued but none started: check scheduler health, concurrency limits and pool slots."
          : "Runs are active; see task state counts for scheduled/queued/none tasks that are not advancing.",
        runs: report,
      });
    }),
  );

  server.registerTool(
    "wait_for_dag_run",
    {
      title: "Wait for DAG run",
      description: "Read-only. Poll a run until success/failed or timeout. Total wait is capped by config max_wait_s (< 30 min); no single sleep exceeds 25 min.",
      inputSchema: {
        instance,
        dag_id: z.string().min(1),
        dag_run_id: z.string().min(1),
        timeout_s: z.number().positive().default(300),
        poll_interval_s: z.number().positive().default(15),
      },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, dag_id, dag_run_id, timeout_s, poll_interval_s }) => {
      const { client } = await rt.client(inst);
      let latest: Record<string, unknown> = {};
      const result = await pollUntil(
        async () => {
          latest = slimRun(await client.json({ path: `${API}/dags/${enc(dag_id)}/dagRuns/${enc(dag_run_id)}` }));
          return TERMINAL.has(String(latest["state"])) ? latest : undefined;
        },
        { timeoutMs: Math.min(timeout_s, rt.config.max_wait_s) * 1000, intervalMs: poll_interval_s * 1000, sleep: rt.sleep, now: rt.now },
      );
      return ok({ timed_out: !result.done, run: latest });
    }),
  );

  server.registerTool(
    "list_variables",
    {
      title: "List variables",
      description:
        "Read-only. Airflow variable keys. Values are MASKED by default. `reveal: true` works only if the server config sets allow_secrets: true.",
      inputSchema: { instance, reveal: z.boolean().default(false), limit: z.number().int().min(1).max(500).default(100) },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, reveal, limit }) => {
      if (reveal && !rt.config.allow_secrets) {
        return fail("reveal=true refused: set allow_secrets: true in the server config to allow revealing variable values.");
      }
      const { client } = await rt.client(inst);
      const body = rec(await client.json({ path: `${API}/variables`, query: { limit } }));
      return ok({
        total: body["total_entries"],
        revealed: reveal,
        variables: arr(body["variables"]).map((v) => {
          const r = rec(v);
          return { key: r["key"], description: r["description"], value: reveal ? r["value"] : MASK };
        }),
      });
    }),
  );

  server.registerTool(
    "trigger_dag_run",
    {
      title: "Trigger DAG run",
      description: "WRITE. Create a DAG run. Refused unless allow_writes: true in the server config.",
      inputSchema: {
        instance,
        dag_id: z.string().min(1),
        conf: z.record(z.string(), z.unknown()).default({}),
        note: z.string().optional(),
      },
      annotations: WRITE,
    },
    safe(async ({ instance: inst, dag_id, conf, note }) => {
      if (!rt.config.allow_writes) return fail("trigger_dag_run refused: writes are disabled. Set allow_writes: true in the server config.");
      const { client } = await rt.client(inst);
      const run = await client.json({ method: "POST", path: `${API}/dags/${enc(dag_id)}/dagRuns`, body: { logical_date: null, conf, ...(note ? { note } : {}) } });
      return ok(slimRun(run));
    }),
  );
}

function slimRun(r: unknown): Record<string, unknown> {
  return pick(rec(r), ["dag_id", "dag_run_id", "state", "run_type", "logical_date", "run_after", "queued_at", "start_date", "end_date", "triggered_by"]);
}

function slimTask(t: unknown): Record<string, unknown> {
  return pick(rec(t), ["task_id", "state", "try_number", "start_date", "end_date", "duration", "operator", "pool"]);
}

/** Logs come back either as plain text or as JSON `{content: [...]}` with strings or `{event}` objects. */
export function logLines(text: string): string[] {
  const trimmed = text.trimStart();
  if (trimmed.startsWith("{")) {
    try {
      const content = rec(JSON.parse(text))["content"];
      if (Array.isArray(content)) {
        return (content as unknown[]).map((c) => (typeof c === "string" ? c : str(rec(c)["event"], JSON.stringify(c))));
      }
    } catch {
      /* fall through to plain text */
    }
  }
  return text.split("\n").filter((l, i, a) => !(i === a.length - 1 && l === ""));
}
