#!/usr/bin/env node
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { parseArgs } from "node:util";
import { defaultConfigPath, loadConfig, SYSTEMS, type Config, type SystemName } from "./config.js";
import { createRuntime } from "./runtime.js";
import { createServer } from "./servers/index.js";
import { startStandIn, STANDIN_TOKEN } from "./standin/index.js";

const USAGE = `Usage: data-ops-mcp [--server ${SYSTEMS.join("|")}] [--config PATH] [--standin]

  --server   which system this process serves (overrides 'server' in config)
  --config   config file (default: $DATA_OPS_MCP_CONFIG or ~/.config/data-ops-mcp/config.yaml)
  --standin  point every instance at an in-process synthetic stand-in server (no network, no credentials)
`;

function isSystem(s: string): s is SystemName {
  return (SYSTEMS as readonly string[]).includes(s);
}

async function main(): Promise<void> {
  const { values } = parseArgs({
    options: { server: { type: "string" }, config: { type: "string" }, standin: { type: "boolean", default: false }, help: { type: "boolean", default: false } },
    strict: true,
  });
  if (values.help) {
    process.stderr.write(USAGE);
    return;
  }
  let config: Config = loadConfig(values.config ?? defaultConfigPath());
  const chosen = values.server ?? config.server;
  if (chosen === undefined || !isSystem(chosen)) {
    throw new Error(`Choose a server with --server or 'server:' in config (one of ${SYSTEMS.join(", ")}). Got: ${String(chosen)}`);
  }
  const env = { ...process.env };
  if (values.standin) {
    const standin = await startStandIn(chosen);
    const section = config[chosen];
    if (!section) throw new Error(`Config has no '${chosen}' section`);
    const instances = Object.fromEntries(
      Object.entries(section.instances).map(([name, inst]) => [name, { ...inst, url: standin.url, auth_env: inst.auth_env ?? "DATA_OPS_STANDIN_TOKEN" }]),
    );
    config = { ...config, [chosen]: { instances } };
    for (const inst of Object.values(instances)) env[inst.auth_env] = STANDIN_TOKEN;
    console.error(`data-ops-mcp: stand-in ${chosen} server at ${standin.url}`);
  }
  const server = createServer(createRuntime(config, chosen, { env }));
  await server.connect(new StdioServerTransport());
  // stdout carries the protocol; log only to stderr.
  console.error(`data-ops-mcp ready (${chosen}, writes ${config.allow_writes ? "ENABLED" : "disabled"})`);
}

main().catch((e: unknown) => {
  console.error(e instanceof Error ? e.message : String(e));
  process.exit(1);
});
