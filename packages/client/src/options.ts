/** Query parameters as an object; `null` and `undefined` values are left out. */
export type Query =
  | URLSearchParams
  | Record<string, string | number | boolean | null | undefined>;

/** What every call takes. */
export interface RequestOptions {
  /** Aborts the call, the wait for a refusal to end included. */
  signal?: AbortSignal;
}

/** What a call that draws from the budget takes. */
export interface BudgetedOptions extends RequestOptions {
  /** The pool this call draws from instead of the client's. */
  pool?: string;
  /** Ask the upstream again instead of answering from the cache (`Cache-Control: no-cache`). */
  fresh?: boolean;
  /** How long to wait out the gateway's refusals, in milliseconds, for background callers. */
  waitUpToMs?: number;
}
