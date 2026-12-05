import type { BudgetedOptions, Query } from "./options.js";
import type { paths } from "./gateway.js";

export type Method = "get" | "post";

export type Operation<P extends keyof paths, M extends Method> = Extract<
  paths[P][M],
  { responses: unknown }
>;

export type RouteMethod<P extends keyof paths> = {
  [M in Method]: [Operation<P, M>] extends [never] ? never : M;
}[Method];

export type RouteQuery<P extends keyof paths, M extends RouteMethod<P>> =
  Operation<P, M> extends { parameters: { query?: infer Q } }
    ? NonNullable<Q>
    : never;

export type RouteAnswer<O> = O extends {
  responses: { 200: { content: { "application/json": infer A } } };
}
  ? A
  : never;

export type RouteCall<O> = (O extends {
  parameters: { path: infer T extends Record<string, string> };
}
  ? { params: T }
  : { params?: never }) &
  (O extends { parameters: { query: infer Q extends Query } }
    ? { query: Q }
    : {
        query?: O extends { parameters: { query?: infer Q extends Query } }
          ? Q
          : never;
      }) &
  (O extends { requestBody: { content: { "application/json": infer B } } }
    ? { body: B }
    : { body?: never }) &
  BudgetedOptions & { timeoutMs?: number };

export interface Call extends BudgetedOptions {
  params?: Record<string, string>;
  query?: Query;
  body?: unknown;
  timeoutMs?: number;
}
