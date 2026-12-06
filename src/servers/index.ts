import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { SystemName } from "../config.js";
import type { Runtime } from "../runtime.js";
import { registerArgoCd } from "./argocd.js";
import { registerAirflow } from "./airflow.js";
import { registerSpark } from "./spark.js";

/** One process serves exactly one system; multiple instances come from the config map. */
export function createServer(rt: Runtime): McpServer {
  const server = new McpServer({ name: `data-ops-mcp-${rt.system.replace("_", "-")}`, version: "0.1.0" });
  const registrars: Record<SystemName, (s: McpServer, r: Runtime) => void> = {
    airflow: registerAirflow,
    spark_history: registerSpark,
    argocd: registerArgoCd,
  };
  registrars[rt.system](server, rt);
  return server;
}
