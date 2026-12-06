import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { parse } from "yaml";
import { z } from "zod";

export const SYSTEMS = ["airflow", "spark_history", "argocd"] as const;
export type SystemName = (typeof SYSTEMS)[number];

/** Airflow/Spark/Argo waits are always bounded below 30 minutes. */
export const MAX_WAIT_CEILING_S = 29 * 60;

const envName = z.string().regex(/^[A-Za-z_][A-Za-z0-9_]*$/, "must be an environment variable NAME, not a secret value");

const instanceSchema = z
  .strictObject({
    url: z.url(),
    auth_env: envName.optional(),
    auth_keychain_service: z.string().min(1).optional(),
    default: z.boolean().default(false),
  })
  .refine((i) => i.auth_env !== undefined || i.auth_keychain_service !== undefined, {
    error: "set auth_env (environment variable name) or auth_keychain_service",
  });

const systemSchema = z
  .strictObject({ instances: z.record(z.string().min(1), instanceSchema) })
  .refine((s) => Object.keys(s.instances).length > 0, { error: "instances must not be empty" })
  .refine((s) => Object.values(s.instances).filter((i) => i.default).length <= 1, {
    error: "at most one instance may be default: true",
  });

export const configSchema = z.strictObject({
  server: z.enum(SYSTEMS).optional(),
  allow_writes: z.boolean().default(false),
  allow_secrets: z.boolean().default(false),
  request_timeout_s: z.number().positive().max(300).default(30),
  connect_timeout_s: z.number().positive().max(60).default(5),
  max_wait_s: z.number().positive().max(MAX_WAIT_CEILING_S).default(1500),
  airflow: systemSchema.optional(),
  spark_history: systemSchema.optional(),
  argocd: systemSchema.optional(),
});

export type Config = z.infer<typeof configSchema>;
export type InstanceConfig = z.infer<typeof instanceSchema>;

export function defaultConfigPath(env: NodeJS.ProcessEnv = process.env): string {
  return env["DATA_OPS_MCP_CONFIG"] ?? join(homedir(), ".config", "data-ops-mcp", "config.yaml");
}

export function parseConfig(yamlText: string): Config {
  const raw: unknown = parse(yamlText) ?? {};
  const result = configSchema.safeParse(raw);
  if (!result.success) {
    const issues = result.error.issues.map((i) => `  ${i.path.join(".") || "(root)"}: ${i.message}`).join("\n");
    throw new Error(`Invalid config:\n${issues}`);
  }
  return result.data;
}

export function loadConfig(path: string): Config {
  let text: string;
  try {
    text = readFileSync(path, "utf8");
  } catch (e) {
    throw new Error(`Cannot read config ${path}: ${e instanceof Error ? e.message : String(e)}`, { cause: e });
  }
  return parseConfig(text);
}

/** Pick one instance by name, or the default / only one. */
export function pickInstance(
  system: SystemName,
  config: Config,
  name?: string,
): { name: string; instance: InstanceConfig } {
  const instances = config[system]?.instances;
  if (!instances) throw new Error(`No '${system}' section in config`);
  const names = Object.keys(instances);
  if (name !== undefined) {
    const found = instances[name];
    if (!found) throw new Error(`Unknown instance '${name}'. Known: ${names.join(", ")}`);
    return { name, instance: found };
  }
  const def = names.find((n) => instances[n]?.default);
  const chosen = def ?? (names.length === 1 ? names[0] : undefined);
  const inst = chosen === undefined ? undefined : instances[chosen];
  if (chosen === undefined || !inst) {
    throw new Error(`Several instances configured and none is default; pass 'instance'. Known: ${names.join(", ")}`);
  }
  return { name: chosen, instance: inst };
}
