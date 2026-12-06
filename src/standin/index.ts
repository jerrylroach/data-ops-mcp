import http from "node:http";
import type { AddressInfo } from "node:net";
import type { SystemName } from "../config.js";

/** Token the stand-in accepts. Synthetic, never a real credential. */
export const STANDIN_TOKEN = "standin-token";

export interface Recorded {
  method: string;
  path: string;
  query: URLSearchParams;
  body: unknown;
  accept: string;
}
export interface Reply {
  status?: number;
  json?: unknown;
  text?: string;
}
export interface StandIn {
  url: string;
  requests: Recorded[];
  close(): Promise<void>;
}
type Handler = (r: Recorded) => Reply;

export async function startStandIn(system: SystemName, port = 0): Promise<StandIn> {
  const handler = HANDLERS[system];
  const requests: Recorded[] = [];
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      const url = new URL(req.url ?? "/", "http://standin.invalid");
      const raw = Buffer.concat(chunks).toString("utf8");
      const rec: Recorded = {
        method: req.method ?? "GET",
        path: url.pathname,
        query: url.searchParams,
        body: raw ? (JSON.parse(raw) as unknown) : undefined,
        accept: req.headers.accept ?? "",
      };
      requests.push(rec);
      let reply: Reply;
      if (req.headers.authorization !== `Bearer ${STANDIN_TOKEN}`) reply = { status: 401, json: { detail: "bad credential" } };
      else reply = handler(rec);
      res.statusCode = reply.status ?? 200;
      if (reply.text !== undefined) {
        res.setHeader("Content-Type", "text/plain");
        res.end(reply.text);
      } else {
        res.setHeader("Content-Type", "application/json");
        res.end(JSON.stringify(reply.json ?? {}));
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(port, "127.0.0.1", resolve));
  const addr = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${String(addr.port)}`,
    requests,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => {
          resolve();
        });
      }),
  };
}

const notFound = (r: Recorded): Reply => ({ status: 404, json: { detail: `no fixture for ${r.method} ${r.path}` } });

// ---------- Airflow (REST API v2) ----------
const dags = [
  { dag_id: "etl_daily", is_paused: false, timetable_summary: "0 2 * * *", tags: [{ name: "etl" }] },
  { dag_id: "report_weekly", is_paused: true, timetable_summary: "0 6 * * 1", tags: [] },
  { dag_id: "stuck_pipeline", is_paused: false, timetable_summary: "@hourly", tags: [] },
];
const runs: Record<string, Record<string, unknown>[]> = {
  etl_daily: [
    { dag_id: "etl_daily", dag_run_id: "run_ok", state: "success", run_after: "2026-01-10T02:00:00Z", start_date: "2026-01-10T02:00:05Z", end_date: "2026-01-10T02:20:00Z" },
    { dag_id: "etl_daily", dag_run_id: "run_live", state: "running", run_after: "2026-01-11T02:00:00Z", start_date: "2026-01-11T02:00:04Z", end_date: null },
    { dag_id: "etl_daily", dag_run_id: "run_waiting", state: "queued", run_after: "2026-01-12T02:00:00Z", start_date: null, end_date: null },
  ],
  stuck_pipeline: [
    { dag_id: "stuck_pipeline", dag_run_id: "run_stuck", state: "queued", run_after: "2026-01-12T05:00:00Z", start_date: null, end_date: null },
  ],
  report_weekly: [],
};
const taskInstances = [
  { task_id: "extract", state: "success", try_number: 1, operator: "PythonOperator" },
  { task_id: "load", state: "scheduled", try_number: 0, operator: "PythonOperator" },
  { task_id: "notify", state: null, try_number: 0, operator: "EmptyOperator" },
];
const variables = [
  { key: "warehouse_password", value: "synthetic-secret-1", description: "demo secret", is_encrypted: true },
  { key: "report_recipient", value: "ops@example.test", description: null, is_encrypted: true },
];
const airflowLog = Array.from({ length: 400 }, (_, i) => `[2026-01-11T02:00:${String(i % 60).padStart(2, "0")}Z] INFO line ${String(i + 1)}`);

const airflow: Handler = (r) => {
  const p = r.path.replace(/^\/api\/v2/, "");
  if (p === "/dags") return { json: { dags, total_entries: dags.length } };
  let m = /^\/dags\/([^/]+)$/.exec(p);
  if (m?.[1]) {
    const want = decodeURIComponent(m[1]);
    const d = dags.find((x) => x.dag_id === want);
    return d ? { json: d } : notFound(r);
  }
  m = /^\/dags\/([^/]+)\/dagRuns$/.exec(p);
  if (m?.[1]) {
    const id = decodeURIComponent(m[1]);
    if (r.method === "POST") {
      return { json: { dag_id: id, dag_run_id: "manual__synthetic", state: "queued", run_type: "manual", start_date: null } };
    }
    let list = runs[id] ?? [];
    const states = r.query.getAll("state");
    if (states.length) list = list.filter((x) => states.includes(String(x["state"])));
    // Real Airflow semantics: a start_date range excludes runs whose start_date is null.
    if (r.query.has("start_date_gte")) list = list.filter((x) => x["start_date"] !== null);
    return { json: { dag_runs: [...list].reverse(), total_entries: list.length } };
  }
  m = /^\/dags\/([^/]+)\/dagRuns\/([^/]+)$/.exec(p);
  if (m?.[1] && m[2]) {
    const runId = decodeURIComponent(m[2]);
    const run = (runs[decodeURIComponent(m[1])] ?? []).find((x) => x["dag_run_id"] === runId);
    return run ? { json: run } : notFound(r);
  }
  if (/^\/dags\/[^/]+\/dagRuns\/[^/]+\/taskInstances$/.test(p)) return { json: { task_instances: taskInstances, total_entries: taskInstances.length } };
  if (/\/taskInstances\/[^/]+\/logs\/\d+$/.test(p)) return { json: { content: airflowLog, continuation_token: null } };
  if (p === "/variables") return { json: { variables, total_entries: variables.length } };
  return notFound(r);
};

// ---------- Spark History Server (REST API v1) ----------
const sparkApps = [
  { id: "app-20260110-0001", name: "nightly-aggregate", attempts: [{ attemptId: "1", startTime: "2026-01-10T01:00:00.000GMT", endTime: "2026-01-10T01:30:00.000GMT", duration: 1800000, sparkUser: "svc", completed: true }] },
  { id: "app-20260111-0002", name: "Nightly-Backfill", attempts: [{ startTime: "2026-01-11T01:00:00.000GMT", endTime: "1969-12-31T23:59:59.999GMT", duration: 0, sparkUser: "svc", completed: false }] },
  { id: "app-20260111-0003", name: "adhoc-explore", attempts: [] },
];
const sparkStages = [
  { stageId: 0, attemptId: 0, name: "map at Job.scala:12", status: "COMPLETE", numTasks: 200, numCompleteTasks: 200, numFailedTasks: 0 },
  { stageId: 1, attemptId: 0, name: "reduce at Job.scala:30", status: "FAILED", numTasks: 50, numCompleteTasks: 40, numFailedTasks: 10, failureReason: "Job aborted due to stage failure (synthetic)" },
];

const spark: Handler = (r) => {
  const p = r.path.replace(/^\/api\/v1/, "");
  if (p === "/applications") return { json: sparkApps };
  let m = /^\/applications\/([^/]+)$/.exec(p);
  if (m?.[1]) {
    const want = m[1];
    const a = sparkApps.find((x) => x.id === want);
    return a ? { json: a } : notFound(r);
  }
  m = /^\/applications\/([^/]+)(?:\/[^/]+)?\/stages$/.exec(p);
  const want = m?.[1];
  if (want) return sparkApps.some((x) => x.id === want) ? { json: sparkStages } : notFound(r);
  return notFound(r);
};

// ---------- Argo CD (REST API v1) ----------
const argoApps = [
  {
    metadata: { name: "payments-api" },
    spec: { project: "default", source: { repoURL: "https://git.example.test/org/payments.git", path: "deploy", targetRevision: "main" }, destination: { server: "https://kubernetes.default.svc", namespace: "payments" } },
    status: {
      sync: { status: "Synced" },
      health: { status: "Healthy" },
      resources: [
        { kind: "Deployment", name: "payments-api", namespace: "payments", status: "Synced", health: { status: "Healthy" } },
        { kind: "Service", name: "payments-api", namespace: "payments", status: "OutOfSync" },
      ],
    },
  },
  {
    metadata: { name: "ledger-worker" },
    spec: { project: "finance", source: { repoURL: "https://git.example.test/org/ledger.git", path: "deploy", targetRevision: "v2" }, destination: { server: "https://kubernetes.default.svc", namespace: "ledger" } },
    status: { sync: { status: "OutOfSync" }, health: { status: "Degraded" }, resources: [] },
  },
];
const argoLog = Array.from({ length: 1000 }, (_, i) => `2026-01-11T03:00:00Z worker line ${String(i + 1)}`);

const argocd: Handler = (r) => {
  const p = r.path.replace(/^\/api\/v1/, "");
  if (p === "/applications") {
    const projects = r.query.getAll("projects");
    const items = projects.length ? argoApps.filter((a) => projects.includes(a.spec.project)) : argoApps;
    return { json: { items } };
  }
  let m = /^\/applications\/([^/]+)\/logs$/.exec(p);
  if (m?.[1]) {
    // Honour tailLines like the real server: the last N lines, as newline-delimited JSON.
    const n = Number(r.query.get("tailLines") ?? argoLog.length);
    const lines = argoLog.slice(-n);
    return { text: lines.map((content, i) => JSON.stringify({ result: { content, podName: "payments-api-0", last: i === lines.length - 1 } })).join("\n") + "\n" };
  }
  m = /^\/applications\/([^/]+)$/.exec(p);
  if (m?.[1]) {
    const want = decodeURIComponent(m[1]);
    const a = argoApps.find((x) => x.metadata.name === want);
    return a ? { json: a } : notFound(r);
  }
  return notFound(r);
};

const HANDLERS: Record<SystemName, Handler> = { airflow, spark_history: spark, argocd };
