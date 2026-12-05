import type { ApiError, ErrorCode } from "./gateway.js";

/**
 * An answer that is not the one asked for: the gateway's own error, or, from the gateway's own routes, anything
 * but its JSON (an upstream's failure passed on by `resolve()`, a page from something else at the base URL).
 * `code` is `null` unless it was the gateway's JSON error.
 */
export class ContentGatewayError extends Error {
  readonly status: number;
  readonly code: ErrorCode | null;
  readonly pool: string | null;
  /** When the next call can go out, on a refused call: the body's `retryAfterMs`, else `Retry-After`. */
  readonly retryAfterMs: number | null;
  /** The answer's body parsed as JSON, the text when it is not JSON, or `null` when there was none. */
  readonly body: unknown;
  /** The answer's headers. */
  readonly headers: Headers;

  constructor(
    status: number,
    error: ApiError | null,
    fallback: string,
    retryAfterMs: number | null = null,
    body: unknown = null,
    headers: Headers = new Headers(),
  ) {
    super(error?.message ?? fallback);
    this.name = "ContentGatewayError";
    this.status = status;
    this.code = error?.code ?? null;
    this.pool = error?.pool ?? null;
    this.retryAfterMs = error?.retryAfterMs ?? retryAfterMs;
    this.body = body;
    this.headers = headers;
  }
}
