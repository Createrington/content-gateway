import type { Query, RequestOptions } from "./options.js";
import type { ApiError } from "./gateway.js";

const CACHE_STATUSES = ["hit", "miss", "stale"] as const;

/** How the gateway answered a passthrough call, from `X-Cache`. */
export type CacheStatus = (typeof CACHE_STATUSES)[number];

export function signalOf(
  options: RequestOptions | AbortSignal,
): AbortSignal | undefined {
  return "aborted" in options ? options : options.signal;
}

export function followSignal(signal: AbortSignal | undefined): {
  signal: AbortSignal | undefined;
  stop: () => void;
} {
  if (signal === undefined || signal instanceof AbortSignal) {
    return { signal, stop: () => {} };
  }
  const foreign: EventTarget & Pick<AbortSignal, "aborted" | "reason"> = signal;
  const controller = new AbortController();
  const abort = (): void => controller.abort(foreign.reason);
  if (foreign.aborted) abort();
  else foreign.addEventListener("abort", abort, { once: true });
  return {
    signal: controller.signal,
    stop: () => foreign.removeEventListener("abort", abort),
  };
}

export function fillPath(
  route: string,
  params: Record<string, string> | undefined,
): string {
  return route.replace(/\{(\w+)\}/g, (_, name: string) => {
    const value = params?.[name];
    if (value === undefined) {
      throw new TypeError(`no value for {${name}} in ${route}`);
    }
    return encodeURIComponent(value);
  });
}

export function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function isCacheStatus(value: string | null): value is CacheStatus {
  return (CACHE_STATUSES as readonly string[]).includes(value ?? "");
}

export function queryString(query: Query | undefined): string {
  if (query === undefined) return "";
  let parameters: URLSearchParams;
  if (query instanceof URLSearchParams) {
    parameters = query;
  } else {
    parameters = new URLSearchParams();
    for (const [name, value] of Object.entries(query)) {
      if (value !== undefined && value !== null) {
        parameters.set(name, String(value));
      }
    }
  }
  const encoded = parameters.toString();
  return encoded === "" ? "" : `?${encoded}`;
}

export function attemptSignal(
  timeoutMs: number,
  signal: AbortSignal | undefined,
): AbortSignal {
  const timeout = AbortSignal.timeout(timeoutMs);
  return signal === undefined ? timeout : AbortSignal.any([timeout, signal]);
}

export async function readBody(response: Response): Promise<unknown> {
  const text = await response.text();
  if (text === "") return null;
  const type = response.headers.get("content-type") ?? "";
  if (!/\bjson\b/i.test(type)) return text;
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return text;
  }
}

export function asApiError(body: unknown): ApiError | null {
  if (!isObject(body)) return null;
  const { code, message } = body;
  if (typeof code !== "string" || typeof message !== "string") return null;
  const error: ApiError = { code, message };
  if (typeof body.pool === "string") error.pool = body.pool;
  if (
    typeof body.retryAfterMs === "number" &&
    Number.isFinite(body.retryAfterMs)
  )
    error.retryAfterMs = Math.ceil(body.retryAfterMs);
  return error;
}

export function retryAfterMs(
  response: Response,
  error: ApiError | null,
): number | null {
  if (typeof error?.retryAfterMs === "number") return error.retryAfterMs;
  const header = response.headers.get("retry-after");
  if (header !== null && /^\d+$/.test(header.trim())) {
    return Number(header.trim()) * 1000;
  }
  return null;
}

export function sleep(
  ms: number,
  signal: AbortSignal | undefined,
): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}
