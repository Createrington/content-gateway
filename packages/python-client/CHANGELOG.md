# content-gateway-client

## 0.4.0

`budget()` gives each pool's `limitPerMinute`, its share of the minute, or `None` when the pool may spend all of it. A consumer that is not an owner gets only its own pools.

The timeout's documentation names the gateway's real limits: 12 s in all for its version routes, 10 s for CurseForge and Modrinth, 40 s for `resolve`.

The generated `TypedDict`s mark the keys the gateway always sends as required (`fileName: str | None` instead of `NotRequired[str | None]` on `ResolvedFile`, and the same on `Health`, `JavaRuntime`, `LoaderVersions`, `LoaderVersion`, `MinecraftVersionDetails`, `UpstreamBudget.heldUntil` and `PoolSnapshot.limitPerMinute`). `ApiError`'s `pool` and `retryAfterMs` are `NotRequired` and never `None`, as the gateway sends them.

`ContentGatewayError.code` is typed `ErrorCode`, now the known codes (`KnownErrorCode`, new export) or any other string, so code that compares it with a code a newer gateway added passes `mypy --strict`. `ApiError`, the JSON error the gateway answers, is typed with the same open `code`.

`ContentGatewayError` carries the answer's `body` and `headers`, such as CurseForge's failure that `resolve()` passes on. A `retryAfterMs` the client cannot read (not a number, or `true`) is ignored, a fractional one is rounded up, and a `pool` that is not a string is left out.

`query` also takes a sequence of `(name, value)` pairs, which may repeat a name (`QueryValue`, new export, is the type of a value). `loader_versions` encodes the loader in the path, as the other routes do. `__enter__` and `__aenter__` return `Self`.

When no `client` is passed, the `httpx` client `ContentGateway` and `AsyncContentGateway` make has `trust_env=False`: `HTTP_PROXY` and the other proxy variables no longer send the bearer token through a proxy. It also ignores `SSL_CERT_FILE`, `SSL_CERT_DIR` and `.netrc`, which httpx reads under the same switch. Pass your own `httpx.Client` to use a proxy or a CA of your own.

`java_runtime` raises `TypeError` instead of `ValueError` when given neither or both of `major` and `component`, as the TypeScript client and the GET-with-a-body check do.

The README gives `resolve`'s real `cdn=None` default, says that the client's `timeout` overrides that of a passed `httpx.Client`, and names the 1000-id caps and that `413 REQUEST_TOO_LARGE` and an upstream's `503` are never waited out.

## 0.3.0

`ContentGatewayError.retry_after` gives `retry_after_ms` in seconds, the unit of `timeout` and `wait_up_to`.

`java_runtime` has two overloads, so a type checker refuses a call with neither or both of `major` and `component`; the run-time check stays.

New exports: `ResolveRequest` and `VersionFilesRequest`, the bodies `resolve` and `modrinth_version_files` send, and `BudgetSource`, the TypeScript client's name for the budget's `Source`, which stays exported too.

The package ships its licence file, the README links the repository instead of a relative path that is dead on PyPI, and the classifiers name every supported Python minor, 3.11 to 3.14.

New error code `UNKNOWN_ROUTE`: the gateway now answers a path none of its routes serves with its JSON error, `404 UNKNOWN_ROUTE`, instead of an empty 404.

New error code `INTERNAL`: a request the gateway failed to finish, such as one whose load task died, answers `500 INTERNAL` instead of `502 UPSTREAM_UNREACHABLE`, which blamed the upstream.

## 0.2.1

The gateway's own routes (`health`, `budget`, `resolve` and the version lists) raise `ContentGatewayError` on any answer that is not the gateway's JSON object instead of returning it typed as their result: a page from something else at the base URL, an empty success, or CurseForge's own failure that `resolve` passes on with its status. A raised error's `retry_after_ms` falls back to `Retry-After` when the body carries none, and an `X-Cache` value the gateway does not send is named as such instead of reported as a missing header.

## 0.2.0

`java_runtime(platform, major=None, component=None)` reads `GET /v1/minecraft/java`: a Java runtime Mojang ships for a platform, with the address of its manifest of files. `minecraft_version(id)` answers `javaComponent`, the runtime the version runs on. New types `JavaRuntime` and `RuntimeManifest`, new error code `UNKNOWN_RUNTIME`.

## 0.1.0

First release: the gateway's routes typed from its OpenAPI document, a sync and an async client for the CurseForge and Modrinth passthroughs with the gateway's refusals handled, `resolve`, the Minecraft and loader version lists, and `modrinth_file_url`.
