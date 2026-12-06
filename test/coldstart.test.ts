import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { AIRFLOW_TOOLS } from "../src/servers/airflow.js";
import { ARGOCD_TOOLS } from "../src/servers/argocd.js";
import { SPARK_TOOLS } from "../src/servers/spark.js";

const root = join(import.meta.dirname, "..");
const expected = { airflow: AIRFLOW_TOOLS, spark_history: SPARK_TOOLS, argocd: ARGOCD_TOOLS } as const;

describe("cold start from config.example.yaml with the stand-in", () => {
  for (const [system, tools] of Object.entries(expected)) {
    it(`serves ${system} over stdio and answers tools/list`, async () => {
      // Run TypeScript source through tsx so this test does not depend on a prior build.
      const tsx = join(root, "node_modules", ".bin", "tsx");
      expect(existsSync(tsx)).toBe(true);
      const transport = new StdioClientTransport({
        command: tsx,
        args: [join(root, "src", "index.ts"), "--config", join(root, "config.example.yaml"), "--server", system, "--standin"],
        env: { PATH: process.env["PATH"] ?? "" },
        stderr: "pipe",
      });
      const client = new Client({ name: "cold", version: "0.0.0" });
      await client.connect(transport);
      const listed = await client.listTools();
      expect(listed.tools.map((t) => t.name).sort()).toEqual([...tools].sort());
      const res = await client.callTool({ name: "list_instances", arguments: {} });
      expect(res.isError).not.toBe(true);
      await client.close();
    }, 30_000);
  }
});
