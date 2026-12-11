# Changelog

## v0.1.10 (2026-12-11)

- [change] Publish the Docker image as `ghcr.io/createrington/content-gateway`. Action needed: switch a pulled or `compose.yaml` image to the new name to keep getting releases
- [security] Update serde_json to 1.0.157 for its `RawValue` validation advisory
- [chore] Ignore two advisories in the tooling's `tar` that only tar 8 fixes, so the pnpm audit passes again

## v0.1.9 (2026-12-05)

- [change] BREAKING: Show a consumer from `CONTENT_GATEWAY_CONSUMERS` only its own pools in `GET /v1/budget` unless it has `"owner": true`. Action needed: add `"owner": true` to every consumer that reads all pools' budgets
- [add] Allow a pool in `CONTENT_GATEWAY_CONSUMERS` to be written as `{ "name", "share" }` to cap it at that percent of each upstream's minute, shown as `limitPerMinute` in `GET /v1/budget`
- [fix] Fix daily counts in `GET /v1/budget` counted twice when a Redis write's answer was lost, and calls made while Redis was paused missing from the minute's counts
- [fix] Fix a request that waited on another request's batch being refused by that request's budget, or calling CurseForge again after the batch failed
- [fix] Fix CurseForge cache misses for a query percent-encoded another way and for a single file that `POST mods/files` already fetched
- [fix] Stop giving a cached 404 as a stale answer once it is no longer fresh
- [fix] Fix the answer cache growing past its memory limit, and an older entry read back from Redis replacing a newer one
- [fix] Fix `POST /v1/resolve` handing out empty CurseForge links and mishandling unreadable file rows, partial Modrinth failures and CDN answers without a size
- [fix] Check at most 8 CDN addresses at once across all `POST /v1/resolve` requests, instead of 8 per request
- [fix] Fix NeoForge builds listed out of order, with betas above their release and builds for snapshots under the wrong Minecraft version
- [fix] Answer a `HEAD` on `/v1/curseforge/*` and `/v1/modrinth/*` like a `GET`, from the cache
- [fix] Stop at startup on an empty `CONTENT_GATEWAY_CONSUMERS` list or a `CURSEFORGE_API_KEY` that is not printable ASCII, instead of failing every request
- [fix] Answer `GET /v1/budget` with a `days` too large to count with the days kept instead of `400 INVALID_DAYS`
- [change] Answer `413 REQUEST_TOO_LARGE` from `POST /v1/resolve` when its files need more Modrinth calls than a minute allows
- [change] Answer every `/v1/minecraft/*` route within 12 s, from an old copy or else with `504 UPSTREAM_TIMEOUT`, and fetch the lists it needs at once
- [change] Let open requests finish for up to 45 s at shutdown instead of 5 s. Action needed: give a runner other than the bundled `compose.yaml` a stop timeout above 45 s, such as `docker stop -t 60`
- [change] Run a build of the checkout with `compose.build.yaml` as `content-gateway:local`; `compose.yaml` alone no longer builds and always runs the release image
- [change] Mark the fields the gateway always sends as required in `openapi.json`
- [security] Pass an upstream's redirect back instead of following it, so the CurseForge key never goes to another host
- [refactor] Split the server's cache, loader, budget, passthrough and resolve into smaller modules
- [chore] Pin the Dockerfile's and compose's images by digest, run CI on pull requests only, and roll a deploy back when it is cancelled

## v0.1.8 (2026-11-16)

- [add] Answer a path none of the gateway's routes serves with the JSON error `404 UNKNOWN_ROUTE` instead of an empty 404
- [add] Log a 429 starting a hold, a budget spent for the minute, an answer over the size limit and a failed load as warn lines with their values as fields (`upstream`, `pool`, `wait_ms`, `limit`, `bytes`, `status`, `url`, `key`, `error`)
- [change] Write every existing log line in the same shape, with a pool as `consumer/pool`
- [fix] Answer `500 INTERNAL` instead of `502 UPSTREAM_UNREACHABLE`, which blamed the upstream, when a request's load task died
- [fix] Fix a Minecraft or loader version list that did not read being cached, answering `502` for its whole fresh time and then standing in as the stale copy
- [fix] Read the loader in `loader=` of `GET /v1/minecraft/versions` in any case, as in the path
- [fix] Answer `400 INVALID_QUERY` on `GET /v1/minecraft/loaders/{loader}/versions` for a query it cannot read (such as `minecraft` given twice) instead of ignoring it
- [fix] Fix a single CurseForge route counting a cache hit on top of its own failed call when it answered with a stale copy
- [fix] Fix a Redis outage inside a minute admitting up to twice the minute's ceiling
- [fix] Fix a count that arrives after its minute ended resetting the budget's current minute
- [fix] Tell the request that met a CurseForge 429 the same wait as the requests after it
- [fix] Report the budget's `source` as `unavailable` when either upstream's budget could not read Redis
- [fix] Name a non-ASCII `X-Budget-Pool` in the `UNKNOWN_POOL` refusal instead of an empty pool name
- [fix] Keep a CDN check of `POST /v1/resolve` running after its request stops waiting, so the verdict is kept for the next request, and share one HEAD between concurrent requests for the same file
- [fix] Trim surrounding whitespace from every environment variable, so a `CONTENT_GATEWAY_TOKEN` with whitespace no longer passes startup and then fails every request
- [fix] Start every configuration error with the variable it is about; a short `CONTENT_GATEWAY_TOKEN` gets its own error, and a `CONTENT_GATEWAY_CONSUMERS` token with surrounding whitespace stops the gateway at startup
- [security] Take at most 1000 different ids in the CurseForge batch routes (`POST mods`, `POST mods/files`, `POST fingerprints/432`, `POST fingerprints`), answering `400 INVALID_BODY` for more
- [refactor] Load single answers, batches, Modrinth hashes and version lists through one loader, and make every server module private so the compiler reports dead code
- [chore] Share one CI across Gitea and GitHub, run it on pushes to `dev` and `main` and weekly, build the Dockerfile in it, and pin every action by commit with Renovate moving the pins
- [chore] Run the Redis-backed tests as ignored without `CONTENT_GATEWAY_TEST_REDIS_URL` instead of letting them pass unrun

## v0.1.7 (2026-11-15)

- [add] Add `CONTENT_GATEWAY_USER_AGENT`, the one User-Agent the gateway sends to every host it calls; `MODRINTH_USER_AGENT` is still read when it is unset, and the default stays `content-gateway/<version>`
- [add] Add a `compose.yaml` that runs the release image next to a Redis of its own, published on `127.0.0.1:5005` only
- [fix] Name Modrinth instead of CurseForge in the gateway's refusals on Modrinth routes: a spent budget, a 429 hold and a request needing more calls than a minute allows
- [fix] Name Modrinth in `INVALID_PATH` on `/v1/modrinth/*` and list the slug characters (`.+!()~',@$`) its paths accept
- [fix] Correct the OpenAPI document for the Modrinth path parameters, `algorithm` on `POST /v1/modrinth/version_files`, what `POST /v1/resolve` answers when the file lookup fails, and the budget's daily counts
- [fix] Leave `CONTENT_GATEWAY_HOST` commented out in `.env.example`, so a container started from it keeps listening on `0.0.0.0` instead of on an unreachable `127.0.0.1`
- [fix] Make the example deploy workflow put the previous `.env` back when the gateway does not answer after a redeploy of the same commit, and report the last health probe's error when it gives up
- [chore] Install the Infisical CLI in the example deploy workflow from the version `pnpm-lock.yaml` pins, and write the new `.env` with owner-only permissions

## v0.1.6 (2026-11-06)

- [add] Add `GET /v1/minecraft/java?platform=<platform>&major=<n>` (or `&component=<name>`), serving the Java runtime Mojang ships for a platform: its `component`, `major`, `version` and the `url`, `sha1` and `size` of its file manifest
- [add] Pick the newest non-snapshot runtime of a Java major with `major`, or name one exactly with `component`; `404 UNKNOWN_RUNTIME` answers when Mojang ships no such runtime for the platform
- [add] Answer `javaComponent` from `GET /v1/minecraft/versions/{id}`, the name of Mojang's Java runtime the version runs on, which `GET /v1/minecraft/java` accepts as `component`

## v0.1.5 (2026-11-05)

- [fix] Make the GitHub release workflow build from the commit the tag push carries and point the GitHub release at that commit, and stop waiting for the new tag to show up in the remote's tags

## v0.1.4 (2026-11-05)

- [fix] Make the GitHub release workflow build a release tag only once: a tag that already has a GitHub release is skipped when the mirror pushes it again

## v0.1.3 (2026-11-05)

- [fix] Make the GitHub release workflow read the release tags from the remote instead of fetching them with the checkout, and ignore pre-release tags when deciding which release is the latest
- [chore] Move the CI, deploy and publish workflows and the shared composite actions to the Node 24 majors of their actions

## v0.1.2 (2026-11-05)

- [add] Publish every release on GitHub: the `vX.Y.Z` tag builds static amd64 and arm64 binaries, `openapi.json` and a `SHA256SUMS` for the GitHub release, with notes taken from this changelog
- [add] Publish a multi-arch image at `ghcr.io/matejhozlar/createrington-content-gateway:<version>` with every release
- [add] Add a Python client, `content-gateway-client` on PyPI (Python 3.11+, sync and async on httpx), covering the CurseForge and Modrinth passthroughs, `resolve`, the version lists, the budget and health
- [chore] Prepare the repository for its public mirror: document every variable in `.env.example`, describe running with `cargo run`, and present the Gitea deploy workflow as an example
- [chore] Run CI on GitHub pull requests as well as Gitea, and check the Python client in both

## v0.1.1 (2026-11-05)

- [change] BREAKING: Change the `GET /v1/budget` answer to hold one budget per upstream under `curseforge` and `modrinth`; readers of the previous flat shape must move to `curseforge`
- [add] Add the Modrinth passthrough at `/v1/modrinth/*`, mirroring `api.modrinth.com/v2/*` like the CurseForge one, with its own per-route cache table and stale answers when Modrinth fails
- [add] Add per-hash caching for `GET /version_file/{sha1}` and `POST /version_files` (up to 1000 SHA-1 hashes, `400 INVALID_HASH` for a malformed one)
- [add] Add a separate Modrinth budget per pool with its own ceiling (`CONTENT_GATEWAY_MODRINTH_PER_MINUTE`, default 300) and a shared hold after Modrinth answers 429
- [add] Add `MODRINTH_USER_AGENT` to set what the gateway calls itself to Modrinth (`content-gateway/<version>` when unset)
- [add] Add `POST /v1/resolve`, which answers a download address per CurseForge file id (up to 1000): CurseForge's own link, else Modrinth's copy matched by SHA-1, else the CurseForge CDN address when a HEAD confirms its size
- [add] Add `GET /v1/minecraft/versions`, `GET /v1/minecraft/versions/{id}` and `GET /v1/minecraft/loaders/{loader}/versions`, serving Mojang's Minecraft versions and NeoForge, Forge and Fabric builds, drawing on no budget
- [add] Add `CONTENT_GATEWAY_BUDGET_HISTORY_DAYS` (default 90) to choose how many UTC days of daily counts are kept, and a `days` query on `GET /v1/budget` (default 14) to choose how many are answered

## v0.1.0 (2026-11-04)

- [add] Add the content-gateway service: a loopback HTTP server that holds the CurseForge API key, configured from environment variables (`CURSEFORGE_API_KEY`, `CONTENT_GATEWAY_HOST`, `CONTENT_GATEWAY_PORT`, `CONTENT_GATEWAY_LOG`)
- [add] Add `GET /v1/healthz`, which reports the commit and build time stamped into the binary at build time (`CONTENT_GATEWAY_COMMIT`, `CONTENT_GATEWAY_BUILT_AT`)
- [add] Add consumer authentication by bearer token, either one `default` consumer from `CONTENT_GATEWAY_TOKEN` or several consumers with named pools from `CONTENT_GATEWAY_CONSUMERS`, selected per request with `X-Budget-Pool`
- [add] Add a call budget on the CurseForge key: one ceiling per minute over all pools (`CONTENT_GATEWAY_BUDGET_PER_MINUTE`), counts per pool and per day, and a shared hold after CurseForge answers 429
- [add] Refuse with `503 BUDGET_SPENT` or `UPSTREAM_HOLD` and a `Retry-After` while the budget is spent or held, and with `413 REQUEST_TOO_LARGE` for a request that needs more calls than a minute allows
- [add] Add `GET /v1/budget`, a readout of this minute's sent and withheld calls per pool, the 429 hold, and daily counts for the last 14 UTC days
- [add] Add the CurseForge passthrough at `/v1/curseforge/*`, mirroring `api.curseforge.com/v1/*` with CurseForge's status, content type and body as they came, and stale answers (`X-Cache: stale`) when CurseForge is held, failing or slow
- [add] Add per-id caching for `POST /mods` and `POST /mods/files`, shared with the single-item routes, so a batch only asks CurseForge for the ids not already kept
- [add] Add per-fingerprint caching for `POST /fingerprints` and `POST /fingerprints/432`, rebuilding CurseForge's answer shape from the kept matches
- [add] Add optional Redis (`REDIS_URL`) to keep the minute's count, the 429 hold, the daily counts and cached answers across restarts, falling back to memory while Redis cannot be reached
- [add] Add `GET /v1/openapi.json`, an OpenAPI document of the gateway's own routes generated from the server's types and checked in as `openapi.json`
- [chore] Add the Cargo and pnpm workspaces, CI, a distroless Docker image, and an example workflow that deploys the binary on a release merge and rolls back when it does not answer
