import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";
import { arr, instancesSummary, ok, pick, READ_ONLY, rec, safe, type Runtime } from "../runtime.js";

const API = "/api/v1";
/** The History Server has no server-side name filter, so we scan this many apps and filter locally. */
export const SCAN_LIMIT = 1000;
const instance = z.string().optional().describe("Instance name from config; omit for the default");
const enc = encodeURIComponent;

export const SPARK_TOOLS = ["list_instances", "list_applications", "get_application", "list_stages"] as const;

export function registerSpark(server: McpServer, rt: Runtime): void {
  server.registerTool(
    "list_instances",
    { title: "List instances", description: "Configured Spark History instances (no credentials).", inputSchema: {}, annotations: READ_ONLY },
    safe(() => Promise.resolve(ok(instancesSummary(rt)))),
  );

  server.registerTool(
    "list_applications",
    {
      title: "List applications",
      description:
        "Read-only. Applications whose name or id contains `name` (case-insensitive). The name filter is REQUIRED: an unfiltered history listing is huge.",
      inputSchema: {
        instance,
        name: z.string().trim().min(1, "name filter is required").describe("Substring of application name or id"),
        status: z.enum(["completed", "running"]).optional(),
        limit: z.number().int().min(1).max(200).default(20),
      },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, name, status, limit }) => {
      const { client } = await rt.client(inst);
      const all = arr(await client.json({ path: `${API}/applications`, query: { status, limit: SCAN_LIMIT } }));
      const needle = name.toLowerCase();
      const matches = all.map(rec).filter((a) => `${String(a["name"])} ${String(a["id"])}`.toLowerCase().includes(needle));
      return ok({
        scanned: all.length,
        scan_may_be_incomplete: all.length >= SCAN_LIMIT,
        matched: matches.length,
        applications: matches.slice(0, limit).map(slimApp),
      });
    }),
  );

  server.registerTool(
    "get_application",
    {
      title: "Get application",
      description: "Read-only. One application with its attempts.",
      inputSchema: { instance, app_id: z.string().min(1) },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, app_id }) => {
      const { client } = await rt.client(inst);
      return ok(slimApp(await client.json({ path: `${API}/applications/${enc(app_id)}` })));
    }),
  );

  server.registerTool(
    "list_stages",
    {
      title: "List stages",
      description: "Read-only. Stages of an application with task counts and timings.",
      inputSchema: {
        instance,
        app_id: z.string().min(1),
        attempt_id: z.string().optional().describe("Attempt id for multi-attempt (cluster mode) applications"),
        status: z.enum(["active", "complete", "pending", "failed", "skipped"]).optional(),
        limit: z.number().int().min(1).max(500).default(100),
      },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, app_id, attempt_id, status, limit }) => {
      const { client } = await rt.client(inst);
      const base = attempt_id ? `${API}/applications/${enc(app_id)}/${enc(attempt_id)}` : `${API}/applications/${enc(app_id)}`;
      const stages = arr(await client.json({ path: `${base}/stages`, query: { status } })).map(rec);
      return ok({
        total: stages.length,
        stages: stages.slice(0, limit).map((s) =>
          pick(s, ["stageId", "attemptId", "name", "status", "numTasks", "numCompleteTasks", "numFailedTasks", "submissionTime", "completionTime", "failureReason"]),
        ),
      });
    }),
  );
}

function slimApp(a: unknown): Record<string, unknown> {
  const r = rec(a);
  return {
    ...pick(r, ["id", "name"]),
    attempts: arr(r["attempts"]).map((t) => pick(rec(t), ["attemptId", "startTime", "endTime", "duration", "sparkUser", "completed"])),
  };
}
