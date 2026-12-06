import http from "node:http";
import net from "node:net";
import { Duplex } from "node:stream";
import { describe, expect, it } from "vitest";
import { parseConfig, pickInstance } from "../src/config.js";
import { resolveToken } from "../src/credentials.js";
import { HttpClient, HttpError } from "../src/http.js";

const valid = `
server: airflow
airflow:
  instances:
    a: { url: "https://airflow.example.test", auth_env: A_TOKEN, default: true }
    b: { url: "https://airflow-b.example.test", auth_keychain_service: svc-b }
`;

describe("config", () => {
  it("parses a valid config with defaults", () => {
    const c = parseConfig(valid);
    expect(c.allow_writes).toBe(false);
    expect(c.allow_secrets).toBe(false);
    expect(pickInstance("airflow", c).name).toBe("a");
    expect(pickInstance("airflow", c, "b").name).toBe("b");
    expect(() => pickInstance("airflow", c, "zzz")).toThrow(/Known: a, b/);
  });

  it("rejects plaintext credential keys and secret-looking auth_env values", () => {
    expect(() => parseConfig(valid.replace("auth_env: A_TOKEN", "token: abc123"))).toThrow();
    expect(() => parseConfig(valid.replace("A_TOKEN", "ghp_abc123=="))).toThrow(/environment variable NAME/);
  });

  it("requires some credential source and at most one default", () => {
    expect(() => parseConfig('airflow:\n  instances:\n    a: { url: "https://x.example.test" }')).toThrow(/auth_env/);
    expect(() => parseConfig(valid.replace("svc-b", "svc-b, default: true"))).toThrow(/default/);
  });

  it("needs a default when several instances exist", () => {
    const c = parseConfig(valid.replace(", default: true", ""));
    expect(() => pickInstance("airflow", c)).toThrow(/none is default/);
  });
});

describe("credentials", () => {
  const inst = { url: "https://x.example.test", auth_env: "T", auth_keychain_service: "svc", default: false };
  it("prefers env, falls back to keychain, then errors without leaking", async () => {
    expect(await resolveToken(inst, { T: "from-env" }, () => Promise.resolve("from-kc"))).toBe("from-env");
    expect(await resolveToken(inst, {}, (s) => Promise.resolve(`kc:${s}`))).toBe("kc:svc");
    await expect(resolveToken(inst, {}, () => Promise.resolve(undefined))).rejects.toThrow(/environment variable T.*keychain service 'svc'/);
  });
});

describe("http client", () => {
  it("fails fast with a connect timeout on a host that never completes the connection", async () => {
    // An agent whose sockets never connect models a blackholed host without touching the network.
    const neverConnects = (): Duplex =>
      Object.assign(new Duplex({ read: () => undefined, write: () => undefined }), {
        pending: true,
        setTimeout: () => undefined,
        setNoDelay: () => undefined,
        setKeepAlive: () => undefined,
        ref: () => undefined,
        unref: () => undefined,
      });
    const agent = Object.assign(new http.Agent(), { createConnection: neverConnects });
    const c = new HttpClient({ baseUrl: "http://dead.example.test", token: "t", requestTimeoutMs: 10_000, connectTimeoutMs: 150, agent });
    const started = Date.now();
    const err = await c.json({ path: "/x" }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(HttpError);
    expect((err as HttpError).kind).toBe("connect_timeout");
    expect(Date.now() - started).toBeLessThan(2000);
  });

  it("applies the total request timeout to a server that accepts but never answers", async () => {
    const srv = http.createServer(() => undefined);
    await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
    const port = (srv.address() as net.AddressInfo).port;
    const c = new HttpClient({ baseUrl: `http://127.0.0.1:${String(port)}`, token: "t", requestTimeoutMs: 150, connectTimeoutMs: 1000 });
    const err = await c.json({ path: "/x" }).catch((e: unknown) => e);
    expect((err as HttpError).kind).toBe("request_timeout");
    srv.closeAllConnections();
    srv.close();
  });
});
