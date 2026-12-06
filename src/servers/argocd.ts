import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";
import { arr, instancesSummary, ok, READ_ONLY, rec, safe, type Runtime } from "../runtime.js";

const API = "/api/v1";
const instance = z.string().optional().describe("Instance name from config; omit for the default");
const enc = encodeURIComponent;

export const ARGOCD_TOOLS = ["list_instances", "list_applications", "get_application", "get_logs"] as const;

export function registerArgoCd(server: McpServer, rt: Runtime): void {
  server.registerTool(
    "list_instances",
    { title: "List instances", description: "Configured Argo CD instances (no credentials).", inputSchema: {}, annotations: READ_ONLY },
    safe(() => Promise.resolve(ok(instancesSummary(rt)))),
  );

  server.registerTool(
    "list_applications",
    {
      title: "List applications",
      description: "Read-only. Applications with sync and health status (slim rows).",
      inputSchema: {
        instance,
        project: z.string().optional(),
        selector: z.string().optional().describe("Label selector, e.g. team=data"),
        limit: z.number().int().min(1).max(500).default(100),
      },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, project, selector, limit }) => {
      const { client } = await rt.client(inst);
      const body = rec(await client.json({ path: `${API}/applications`, query: { projects: project, selector } }));
      const items = arr(body["items"]);
      return ok({ total: items.length, applications: items.slice(0, limit).map(slimApp) });
    }),
  );

  server.registerTool(
    "get_application",
    {
      title: "Get application",
      description: "Read-only. One application: status, source, destination, resource health summary.",
      inputSchema: { instance, name: z.string().min(1) },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, name }) => {
      const { client } = await rt.client(inst);
      const app = rec(await client.json({ path: `${API}/applications/${enc(name)}` }));
      const resources = arr(rec(app["status"])["resources"]).map(rec);
      return ok({
        ...slimApp(app),
        resources: resources.map((r) => ({
          kind: r["kind"],
          name: r["name"],
          namespace: r["namespace"],
          sync: r["status"],
          health: rec(r["health"])["status"],
        })),
      });
    }),
  );

  server.registerTool(
    "get_logs",
    {
      title: "Get pod logs",
      description:
        "Read-only. The TAIL (most recent `tail_lines` lines) of a pod's logs, never the head. Reports if older lines were dropped.",
      inputSchema: {
        instance,
        name: z.string().min(1).describe("Application name"),
        pod_name: z.string().optional(),
        container: z.string().optional(),
        namespace: z.string().optional(),
        tail_lines: z.number().int().min(1).max(5000).default(200),
      },
      annotations: READ_ONLY,
    },
    safe(async ({ instance: inst, name, pod_name, container, namespace, tail_lines }) => {
      const { client } = await rt.client(inst);
      const text = await client.text({
        path: `${API}/applications/${enc(name)}/logs`,
        query: { podName: pod_name, container, namespace, tailLines: tail_lines, follow: false },
        accept: "application/json",
      });
      const lines = parseLogStream(text);
      const dropped = Math.max(0, lines.length - tail_lines);
      return ok({ total_lines: lines.length, dropped_head_lines: dropped, log: lines.slice(dropped).join("\n") });
    }),
  );
}

/** Argo CD streams newline-delimited JSON: `{"result":{"content":"..."}}` per log line. */
export function parseLogStream(text: string): string[] {
  const out: string[] = [];
  for (const raw of text.split("\n")) {
    if (!raw.trim()) continue;
    try {
      const obj = rec(JSON.parse(raw));
      if ("error" in obj) throw new Error(`Argo CD log stream error: ${JSON.stringify(obj["error"]).slice(0, 200)}`);
      const content = rec(obj["result"])["content"];
      if (typeof content === "string") out.push(content);
    } catch (e) {
      if (e instanceof SyntaxError) out.push(raw);
      else throw e;
    }
  }
  return out;
}

function slimApp(a: unknown): Record<string, unknown> {
  const app = rec(a);
  const meta = rec(app["metadata"]);
  const spec = rec(app["spec"]);
  const status = rec(app["status"]);
  const source = rec(spec["source"]);
  const dest = rec(spec["destination"]);
  return {
    name: meta["name"],
    project: spec["project"],
    sync_status: rec(status["sync"])["status"],
    health_status: rec(status["health"])["status"],
    repo: source["repoURL"],
    path: source["path"],
    target_revision: source["targetRevision"],
    destination: { server: dest["server"], namespace: dest["namespace"] },
  };
}
