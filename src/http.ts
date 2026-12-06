import http from "node:http";
import https from "node:https";

export type HttpErrorKind = "http" | "connect_timeout" | "request_timeout" | "network" | "too_large";

export class HttpError extends Error {
  constructor(
    message: string,
    readonly kind: HttpErrorKind,
    readonly status?: number,
  ) {
    super(message);
    this.name = "HttpError";
  }
}

type QueryValue = string | number | boolean | undefined | readonly (string | number | boolean)[];
export type Query = Record<string, QueryValue>;

export interface HttpClientOptions {
  baseUrl: string;
  token: string;
  requestTimeoutMs: number;
  connectTimeoutMs: number;
  maxBytes?: number;
  /** Test seam: custom agent. */
  agent?: http.Agent;
}

export interface RequestSpec {
  method?: "GET" | "POST";
  path: string;
  query?: Query;
  body?: unknown;
  accept?: string;
}

export function buildUrl(baseUrl: string, path: string, query: Query = {}): URL {
  const url = new URL(baseUrl);
  url.pathname = `${url.pathname.replace(/\/+$/, "")}/${path.replace(/^\/+/, "")}`;
  for (const [k, v] of Object.entries(query)) {
    if (v === undefined) continue;
    for (const item of Array.isArray(v) ? (v as readonly (string | number | boolean)[]) : [v as string | number | boolean]) {
      url.searchParams.append(k, String(item));
    }
  }
  return url;
}

/** Minimal bearer-token JSON client with a separate connect timeout and a total request timeout. */
export class HttpClient {
  private readonly maxBytes: number;
  constructor(private readonly opts: HttpClientOptions) {
    this.maxBytes = opts.maxBytes ?? 8 * 1024 * 1024;
  }

  async text(spec: RequestSpec): Promise<string> {
    const url = buildUrl(this.opts.baseUrl, spec.path, spec.query);
    const payload = spec.body === undefined ? undefined : JSON.stringify(spec.body);
    const lib = url.protocol === "https:" ? https : http;
    return new Promise<string>((resolve, reject) => {
      const headers: Record<string, string> = {
        Authorization: `Bearer ${this.opts.token}`,
        Accept: spec.accept ?? "application/json",
      };
      if (payload !== undefined) {
        headers["Content-Type"] = "application/json";
        headers["Content-Length"] = String(Buffer.byteLength(payload));
      }
      const req = lib.request(url, { method: spec.method ?? "GET", headers, ...(this.opts.agent ? { agent: this.opts.agent } : {}) });
      const connectTimer = setTimeout(() => {
        req.destroy(new HttpError(`Connect timeout after ${this.opts.connectTimeoutMs} ms to ${url.host}`, "connect_timeout"));
      }, this.opts.connectTimeoutMs);
      const totalTimer = setTimeout(() => {
        req.destroy(new HttpError(`Request timeout after ${this.opts.requestTimeoutMs} ms to ${url.host}`, "request_timeout"));
      }, this.opts.requestTimeoutMs);
      const done = (): void => {
        clearTimeout(connectTimer);
        clearTimeout(totalTimer);
      };
      req.on("socket", (socket) => {
        if (!socket.pending) clearTimeout(connectTimer);
        else socket.once("connect", () => {
          clearTimeout(connectTimer);
        });
      });
      req.on("error", (e) => {
        done();
        reject(e instanceof HttpError ? e : new HttpError(`Network error talking to ${url.host}: ${e.message}`, "network"));
      });
      req.on("response", (res) => {
        const chunks: Buffer[] = [];
        let size = 0;
        res.on("data", (c: Buffer) => {
          size += c.length;
          if (size > this.maxBytes) {
            req.destroy(new HttpError(`Response exceeded ${this.maxBytes} bytes; narrow the query`, "too_large"));
            return;
          }
          chunks.push(c);
        });
        res.on("end", () => {
          done();
          const text = Buffer.concat(chunks).toString("utf8");
          const status = res.statusCode ?? 0;
          if (status >= 200 && status < 300) resolve(text);
          else reject(new HttpError(describeStatus(status, url, text), "http", status));
        });
        res.on("error", (e) => {
          done();
          reject(new HttpError(`Network error: ${e.message}`, "network"));
        });
      });
      req.end(payload);
    });
  }

  async json(spec: RequestSpec): Promise<unknown> {
    const text = await this.text(spec);
    try {
      return JSON.parse(text) as unknown;
    } catch {
      throw new HttpError(`Expected JSON from ${spec.path} but got: ${text.slice(0, 120)}`, "http");
    }
  }
}

function describeStatus(status: number, url: URL, body: string): string {
  const hint =
    status === 401 ? " (credential rejected or expired)" : status === 403 ? " (credential lacks permission)" : status === 404 ? " (not found)" : "";
  return `HTTP ${status}${hint} from ${url.host}${url.pathname}: ${body.slice(0, 200)}`;
}
