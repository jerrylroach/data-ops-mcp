import { execFile } from "node:child_process";
import { promisify } from "node:util";
import type { InstanceConfig } from "./config.js";

const run = promisify(execFile);

export type KeychainReader = (service: string) => Promise<string | undefined>;

/** Reads a generic password by service name from the OS keychain (macOS `security`, Linux `secret-tool`). */
export const osKeychain: KeychainReader = async (service) => {
  try {
    if (process.platform === "darwin") {
      const { stdout } = await run("security", ["find-generic-password", "-s", service, "-w"]);
      return stdout.trim() || undefined;
    }
    const { stdout } = await run("secret-tool", ["lookup", "service", service]);
    return stdout.trim() || undefined;
  } catch {
    return undefined;
  }
};

/** Resolve a bearer token: environment variable first, then keychain. Never from the config file itself. */
export async function resolveToken(
  instance: InstanceConfig,
  env: NodeJS.ProcessEnv = process.env,
  keychain: KeychainReader = osKeychain,
): Promise<string> {
  if (instance.auth_env !== undefined) {
    const v = env[instance.auth_env];
    if (v) return v;
  }
  if (instance.auth_keychain_service !== undefined) {
    const v = await keychain(instance.auth_keychain_service);
    if (v) return v;
  }
  const tried = [
    instance.auth_env !== undefined ? `environment variable ${instance.auth_env}` : undefined,
    instance.auth_keychain_service !== undefined ? `keychain service '${instance.auth_keychain_service}'` : undefined,
  ].filter((x) => x !== undefined);
  throw new Error(`No credential found (tried ${tried.join(", ")})`);
}
