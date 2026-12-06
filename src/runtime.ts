import type { CallToolResult } from "@modelcontextprotocol/sdk/types.js";
import { pickInstance, type Config, type SystemName } from "./config.js";
import { resolveToken, type KeychainReader, osKeychain } from "./credentials.js";
import { HttpClient } from "./http.js";
import { realSleep, type Sleep } from "./wait.js";

/** Everything a server needs, with seams for tests. */
export interface Runtime {
  config: Config;
  system: SystemName;
  client(instance?: string): Promise<{ name: string; client: HttpClient }>;
  sleep: Sleep;
  now: () => number;
}

export interface RuntimeOptions {
  env?: NodeJS.ProcessEnv;
  keychain?: KeychainReader;
  sleep?: Sleep;
  now?: () => number;
}

export function createRuntime(config: Config, system: SystemName, opts: RuntimeOptions = {}): Runtime {
  const cache = new Map<string, HttpClient>();
  return {
    config,
    system,
    sleep: opts.sleep ?? realSleep,
    now: opts.now ?? Date.now,
    async client(instanceName) {
      const { name, instance } = pickInstance(system, config, instanceName);
      let c = cache.get(name);
      if (!c) {
        const token = await resolveToken(instance, opts.env ?? process.env, opts.keychain ?? osKeychain);
        c = new HttpClient({
          baseUrl: instance.url,
          token,
          requestTimeoutMs: config.request_timeout_s * 1000,
          connectTimeoutMs: config.connect_timeout_s * 1000,
        });
        cache.set(name, c);
      }
      return { name, client: c };
    },
  };
}

export const READ_ONLY = { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: true } as const;
export const WRITE = { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true } as const;

export function ok(data: unknown): CallToolResult {
  return { content: [{ type: "text", text: JSON.stringify(data, null, 2) }] };
}

export function fail(message: string): CallToolResult {
  return { isError: true, content: [{ type: "text", text: message }] };
}

/** Wrap a handler so thrown errors become MCP tool errors instead of protocol failures. */
export function safe<A>(fn: (args: A) => Promise<CallToolResult>): (args: A) => Promise<CallToolResult> {
  return async (args) => {
    try {
      return await fn(args);
    } catch (e) {
      return fail(e instanceof Error ? e.message : String(e));
    }
  };
}

export function instancesSummary(rt: Runtime): unknown {
  const section = rt.config[rt.system];
  return Object.entries(section?.instances ?? {}).map(([name, i]) => ({ name, url: i.url, default: i.default }));
}

export function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

/** Safe nested read: returns a record or an empty one. */
export function rec(v: unknown): Record<string, unknown> {
  return isRecord(v) ? v : {};
}

export function arr(v: unknown): unknown[] {
  return Array.isArray(v) ? (v as unknown[]) : [];
}

export function pick(o: Record<string, unknown>, keys: readonly string[]): Record<string, unknown> {
  return Object.fromEntries(keys.filter((k) => k in o).map((k) => [k, o[k]]));
}

/** Stringify a scalar-ish JSON value; null/undefined become the fallback. */
export function str(v: unknown, fallback = ""): string {
  if (v === null || v === undefined) return fallback;
  return typeof v === "string" ? v : JSON.stringify(v);
}
