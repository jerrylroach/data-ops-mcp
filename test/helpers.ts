import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { parseConfig, type SystemName } from "../src/config.js";
import { createRuntime, type RuntimeOptions } from "../src/runtime.js";
import { createServer } from "../src/servers/index.js";
import { startStandIn, STANDIN_TOKEN, type StandIn } from "../src/standin/index.js";

export interface Harness {
  client: Client;
  standin: StandIn;
  close(): Promise<void>;
}

export async function harness(
  system: SystemName,
  extraConfig: Record<string, unknown> = {},
  runtimeOpts: RuntimeOptions = {},
): Promise<Harness> {
  const standin = await startStandIn(system);
  const config = parseConfig(
    JSON.stringify({
      ...extraConfig,
      [system]: { instances: { main: { url: standin.url, auth_env: "TEST_TOKEN", default: true } } },
    }),
  );
  const rt = createRuntime(config, system, { env: { TEST_TOKEN: STANDIN_TOKEN }, ...runtimeOpts });
  const server = createServer(rt);
  const [a, b] = InMemoryTransport.createLinkedPair();
  const client = new Client({ name: "test", version: "0.0.0" });
  await Promise.all([server.connect(a), client.connect(b)]);
  return {
    client,
    standin,
    close: async () => {
      await client.close();
      await standin.close();
    },
  };
}

export async function call(client: Client, name: string, args: Record<string, unknown> = {}): Promise<{ isError: boolean; text: string; json: () => unknown }> {
  const res = await client.callTool({ name, arguments: args });
  const first = (res.content as { text: string }[])[0];
  const text = first?.text ?? "";
  return { isError: res.isError === true, text, json: () => JSON.parse(text) as unknown };
}
