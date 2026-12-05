import { ContentGatewayError } from "./errors.js";
import type {
  BudgetSnapshot,
  Health,
  JavaRuntime,
  Loader,
  LoaderVersions,
  MinecraftVersionDetails,
  MinecraftVersions,
  ResolveRequest,
  Resolved,
  VersionFilesRequest,
  paths,
} from "./gateway.js";
import type {
  Call,
  Method,
  Operation,
  RouteCall,
  RouteAnswer,
  RouteMethod,
  RouteQuery,
} from "./routes.js";
import {
  CACHE_STATUSES,
  asApiError,
  attemptSignal,
  fillPath,
  followSignal,
  isCacheStatus,
  isObject,
  queryString,
  readBody,
  retryAfterMs,
  signalOf,
  sleep,
} from "./transport.js";

/** How long one request to the gateway may take, above the 12 s its version routes wait at most and the 10 s it gives an upstream. */
export const DEFAULT_TIMEOUT_MS = 15_000;

/** How long `resolve()` may take unless its options say otherwise, above the gateway's 40 s worst case. */
export const RESOLVE_TIMEOUT_MS = 60_000;

const CACHE_HEADER = "x-cache";
const POOL_HEADER = "x-budget-pool";
const UNAUTHENTICATED: keyof paths = "/v1/healthz";

export interface ContentGatewayOptions {
  /** Where the gateway listens, such as `http://127.0.0.1:5005`. */
  baseUrl: string;
  /** This consumer's bearer token. */
  token: string;
  /** The pool calls draw from, sent as `X-Budget-Pool`. Needed when the token has more than one pool. */
  pool?: string;
  /** How long one request may take, in milliseconds. `DEFAULT_TIMEOUT_MS` when unset. */
  timeoutMs?: number;
  /** The `fetch` to send with. Node's own by default, which keeps connections to the gateway open. */
  fetch?: typeof globalThis.fetch;
}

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

/** What a passthrough call takes besides its method and body. */
export interface PassthroughOptions extends BudgetedOptions {
  query?: Query;
}

/** A request's method and body: a `GET` carries none, a body other than `null` makes the request a `POST`. */
export type PassthroughMethod =
  { method?: "GET"; body?: null } | { method?: "POST"; body?: unknown };

/** What `curseforge()` and `modrinth()` take. */
export type PassthroughRequest = PassthroughMethod & PassthroughOptions;

export type CurseForgeMethod = PassthroughMethod;

export type CurseForgeRequest = PassthroughRequest;

/** A Modrinth call's options: the calls draw from the pool's Modrinth budget. */
export type ModrinthRequest = PassthroughRequest;

/** What `resolve()` asks for. */
export interface ResolveOptions
  extends BudgetedOptions, Pick<ResolveRequest, "cdn"> {
  /** How long the call may take, in milliseconds. `RESOLVE_TIMEOUT_MS` when unset, longer than the client's own timeout. */
  timeoutMs?: number;
}

/** What `minecraftVersions()` asks for. */
export type MinecraftVersionsOptions = RouteQuery<
  "/v1/minecraft/versions",
  "get"
> &
  RequestOptions;

/** What `loaderVersions()` asks for. */
export type LoaderVersionsOptions = RouteQuery<
  "/v1/minecraft/loaders/{loader}/versions",
  "get"
> &
  RequestOptions;

/** What `budget()` asks for. */
export type BudgetOptions = RouteQuery<"/v1/budget", "get"> & RequestOptions;

type JavaQuery = RouteQuery<"/v1/minecraft/java", "get">;

/** What `javaRuntime()` asks for: a Java major or a runtime component, not both. */
export type JavaRuntimeOptions = (
  | {
      /** The newest runtime Mojang ships of this Java major, such as 21. */
      major: NonNullable<JavaQuery["major"]>;
      component?: never;
    }
  | {
      /** The runtime of this name, such as `java-runtime-delta`, as `javaComponent` of `minecraftVersion()` names it. */
      component: NonNullable<JavaQuery["component"]>;
      major?: never;
    }
) &
  RequestOptions;

/** How the gateway answered a passthrough call, from `X-Cache`. */
export type CacheStatus = (typeof CACHE_STATUSES)[number];

/** What an upstream (CurseForge or Modrinth) answered through the gateway. */
export interface PassthroughAnswer {
  /** The upstream's status, as it came. */
  status: number;
  /** Whether `status` is 2xx. */
  ok: boolean;
  cache: CacheStatus;
  /** The body parsed as JSON, the text when it is not JSON, or `null` when there was none. */
  body: unknown;
  headers: Headers;
}

export type CurseForgeAnswer = PassthroughAnswer;

interface Sent {
  response: Response;
  body: unknown;
}

interface SendOptions extends Omit<Call, "params"> {
  method: "GET" | "POST";
  path: string;
  authenticated: boolean;
}

/** A consumer's connection to one gateway. */
export class ContentGateway {
  private readonly baseUrl: string;
  private readonly token: string;
  private readonly pool: string | undefined;
  private readonly timeoutMs: number;
  private readonly fetch: typeof globalThis.fetch;

  constructor(options: ContentGatewayOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.token = options.token;
    this.pool = options.pool;
    this.timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    const fetch = options.fetch ?? globalThis.fetch;
    this.fetch = (input, init) => fetch(input, init);
  }

  /** `GET /v1/healthz`, which needs no token. */
  async health(options?: RequestOptions): Promise<Health>;
  /** @deprecated Pass `{ signal }`. */
  async health(signal: AbortSignal): Promise<Health>;
  async health(options: RequestOptions | AbortSignal = {}): Promise<Health> {
    return this.call("get", "/v1/healthz", { signal: signalOf(options) });
  }

  /** `GET /v1/budget`: this minute's calls, the 429 hold and the daily counts of the last `days` UTC days. */
  async budget(options: BudgetOptions = {}): Promise<BudgetSnapshot> {
    const { signal, ...query } = options;
    return this.call("get", "/v1/budget", { query, signal });
  }

  /** Sends `api.curseforge.com/v1/<path>` (such as `mods/search`) through the gateway; CurseForge's answer comes back whatever its status, and only the gateway's own answers throw `ContentGatewayError`. */
  async curseforge(
    path: string,
    request: PassthroughRequest = {},
  ): Promise<PassthroughAnswer> {
    return this.passthrough("curseforge", path, request);
  }

  /** Sends `api.modrinth.com/v2/<path>` (such as `project/sodium`) through the gateway; Modrinth's answer comes back whatever its status, and only the gateway's own answers throw `ContentGatewayError`. */
  async modrinth(
    path: string,
    request: PassthroughRequest = {},
  ): Promise<PassthroughAnswer> {
    return this.passthrough("modrinth", path, request);
  }

  /** `GET /v1/modrinth/version_file/<sha1>`: the version Modrinth lists the file under, or a 404. */
  async modrinthVersionFile(
    sha1: string,
    options: BudgetedOptions = {},
  ): Promise<PassthroughAnswer> {
    return this.passthrough(
      "modrinth",
      `version_file/${encodeURIComponent(sha1)}`,
      { ...options, method: "GET" },
    );
  }

  /** `POST /v1/modrinth/version_files`: the versions Modrinth lists these SHA-1s under, keyed by lowercase hash. */
  async modrinthVersionFiles(
    hashes: readonly string[],
    options: BudgetedOptions = {},
  ): Promise<PassthroughAnswer> {
    const body: VersionFilesRequest = {
      hashes: [...hashes],
      algorithm: "sha1",
    };
    return this.passthrough("modrinth", "version_files", {
      ...options,
      method: "POST",
      body,
    });
  }

  /** `POST /v1/resolve`: a download address per CurseForge file id. CurseForge's own failure, which the gateway passes on, throws as a `ContentGatewayError` with its status. */
  async resolve(
    fileIds: readonly number[],
    options: ResolveOptions = {},
  ): Promise<Resolved> {
    const { cdn, timeoutMs, ...rest } = options;
    return this.call("post", "/v1/resolve", {
      ...rest,
      body: { fileIds: [...fileIds], cdn },
      timeoutMs: timeoutMs ?? RESOLVE_TIMEOUT_MS,
    });
  }

  /** `GET /v1/minecraft/versions`: the Minecraft versions Mojang lists, newest first. */
  async minecraftVersions(
    options: MinecraftVersionsOptions = {},
  ): Promise<MinecraftVersions> {
    const { signal, ...query } = options;
    return this.call("get", "/v1/minecraft/versions", { query, signal });
  }

  /** `GET /v1/minecraft/versions/<id>`: one version with the Java major it needs. Throws `UNKNOWN_VERSION` as a `ContentGatewayError`. */
  async minecraftVersion(
    id: string,
    options?: RequestOptions,
  ): Promise<MinecraftVersionDetails>;
  /** @deprecated Pass `{ signal }`. */
  async minecraftVersion(
    id: string,
    signal: AbortSignal,
  ): Promise<MinecraftVersionDetails>;
  async minecraftVersion(
    id: string,
    options: RequestOptions | AbortSignal = {},
  ): Promise<MinecraftVersionDetails> {
    return this.call("get", "/v1/minecraft/versions/{id}", {
      params: { id },
      signal: signalOf(options),
    });
  }

  /** `GET /v1/minecraft/loaders/<loader>/versions`: a loader's builds, newest first. */
  async loaderVersions(
    loader: Loader,
    options: LoaderVersionsOptions = {},
  ): Promise<LoaderVersions> {
    const { signal, ...query } = options;
    return this.call("get", "/v1/minecraft/loaders/{loader}/versions", {
      params: { loader },
      query,
      signal,
    });
  }

  /** `GET /v1/minecraft/java`: a Java runtime Mojang ships for `platform` (Mojang's name, such as `linux` or `windows-x64`), with the address of its manifest of files. Throws `UNKNOWN_RUNTIME` as a `ContentGatewayError`. */
  async javaRuntime(
    platform: string,
    options: JavaRuntimeOptions,
  ): Promise<JavaRuntime> {
    const { signal, ...runtime } = options;
    if ((runtime.major === undefined) === (runtime.component === undefined)) {
      throw new TypeError("pass either major or component");
    }
    return this.call("get", "/v1/minecraft/java", {
      query: { platform, ...runtime },
      signal,
    });
  }

  private async call<P extends keyof paths, M extends RouteMethod<P>>(
    method: M,
    path: P,
    request: RouteCall<Operation<P, M>>,
  ): Promise<RouteAnswer<Operation<P, M>>>;
  private async call(
    method: Method,
    route: keyof paths,
    request: Call,
  ): Promise<unknown> {
    const { params, ...rest } = request;
    const options: SendOptions = {
      ...rest,
      method: method === "get" ? "GET" : "POST",
      path: fillPath(route, params),
      authenticated: route !== UNAUTHENTICATED,
    };
    const { response, body } = await this.send(options);
    const cache = response.headers.get(CACHE_HEADER);
    if (response.ok && cache === null && isObject(body)) return body;
    const answered = `${response.status} answer to ${options.method} ${options.path}`;
    throw new ContentGatewayError(
      response.status,
      null,
      isCacheStatus(cache)
        ? `the ${answered} is an upstream's, passed on by the gateway (X-Cache: ${cache})`
        : `the ${answered} is not the gateway's JSON`,
      null,
      body,
      response.headers,
    );
  }

  private async passthrough(
    upstream: "curseforge" | "modrinth",
    path: string,
    request: PassthroughRequest,
  ): Promise<PassthroughAnswer> {
    const { method: asked, ...rest } = request;
    const hasBody = request.body !== undefined && request.body !== null;
    const method = asked ?? (hasBody ? "POST" : "GET");
    if (method === "GET" && hasBody) {
      throw new TypeError(
        `a GET to ${path} cannot carry a body; leave method unset or make it POST`,
      );
    }
    const options: SendOptions = {
      ...rest,
      method,
      path: `/v1/${upstream}/${path.replace(/^\/+/, "")}`,
      authenticated: true,
    };
    const { response, body } = await this.send(options);
    const cache = response.headers.get(CACHE_HEADER);
    if (!isCacheStatus(cache)) {
      throw new ContentGatewayError(
        response.status,
        null,
        `the answer to ${options.method} ${options.path} did not come through the gateway: ` +
          (cache === null
            ? "no X-Cache header"
            : `X-Cache ${JSON.stringify(cache)} is not one the gateway sends`),
        null,
        body,
        response.headers,
      );
    }
    return {
      status: response.status,
      ok: response.ok,
      cache,
      body,
      headers: response.headers,
    };
  }

  private async send(options: SendOptions): Promise<Sent> {
    const url = this.baseUrl + options.path + queryString(options.query);
    const headers = new Headers({ accept: "application/json" });
    if (options.authenticated) {
      headers.set("authorization", `Bearer ${this.token}`);
      const pool = options.pool ?? this.pool;
      if (pool !== undefined) headers.set(POOL_HEADER, pool);
    }
    if (options.fresh) headers.set("cache-control", "no-cache");
    let body: string | undefined;
    if (options.body !== undefined && options.body !== null) {
      headers.set("content-type", "application/json");
      body = JSON.stringify(options.body);
    }
    const deadline = performance.now() + (options.waitUpToMs ?? 0);
    const caller = followSignal(options.signal);

    try {
      for (;;) {
        const response = await this.fetch(url, {
          method: options.method,
          headers,
          body,
          signal: attemptSignal(
            options.timeoutMs ?? this.timeoutMs,
            caller.signal,
          ),
        });
        const answer = await readBody(response);
        if (response.headers.has(CACHE_HEADER) || response.ok) {
          return { response, body: answer };
        }

        const error = asApiError(answer);
        const wait = retryAfterMs(response, error);
        if (
          response.status === 503 &&
          wait !== null &&
          performance.now() + wait <= deadline
        ) {
          await sleep(wait, caller.signal);
          continue;
        }
        throw new ContentGatewayError(
          response.status,
          error,
          `the gateway answered ${response.status} to ${options.method} ${options.path}` +
            (typeof answer === "string" && answer !== "" ? `: ${answer}` : ""),
          wait,
          answer,
          response.headers,
        );
      }
    } finally {
      caller.stop();
    }
  }
}
