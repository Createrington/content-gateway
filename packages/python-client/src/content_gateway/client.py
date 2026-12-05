from __future__ import annotations

import asyncio
import time
from collections.abc import Sequence
from typing import Any, Self, cast, overload

import httpx

from ._gateway import _Gateway, _Request
from .generated import (
    BudgetSnapshot,
    Health,
    JavaRuntime,
    Loader,
    LoaderVersions,
    MinecraftVersionDetails,
    MinecraftVersions,
    Resolved,
    VersionFilter,
)
from .types import Method, PassthroughAnswer, Query

DEFAULT_TIMEOUT = 15.0
"""How long each phase of a request to the gateway may take (connecting, a read, a write), in seconds, above the 12 s its version routes wait at most and the 10 s it gives an upstream."""

RESOLVE_TIMEOUT = 60.0
"""The same for `resolve()` unless told otherwise, above the gateway's 40 s worst case."""


class ContentGateway(_Gateway):
    """A consumer's connection to one gateway."""

    def __init__(
        self,
        base_url: str,
        *,
        token: str,
        pool: str | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        client: httpx.Client | None = None,
    ) -> None:
        super().__init__(base_url, token, pool, timeout)
        self._client = client if client is not None else httpx.Client(trust_env=False)
        self._owns_client = client is None

    def close(self) -> None:
        """Closes the connections, unless the `httpx.Client` was passed in."""
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def health(self) -> Health:
        """`GET /v1/healthz`, which needs no token."""
        return cast(Health, self._own(self._health_request()))

    def budget(self, *, days: int | None = None) -> BudgetSnapshot:
        """`GET /v1/budget`: this minute's calls, the 429 hold and the daily counts of the last `days` UTC days."""
        return cast(BudgetSnapshot, self._own(self._budget_request(days)))

    def curseforge(
        self,
        path: str,
        *,
        query: Query | None = None,
        body: Any = None,
        method: Method | None = None,
        pool: str | None = None,
        fresh: bool = False,
        wait_up_to: float | None = None,
    ) -> PassthroughAnswer:
        """Sends `api.curseforge.com/v1/<path>` (such as `mods/search`) through the gateway; CurseForge's answer comes back whatever its status, and only the gateway's own answers raise `ContentGatewayError`."""
        return self._passthrough(
            self._passthrough_request(
                "curseforge",
                path,
                query=query,
                body=body,
                method=method,
                pool=pool,
                fresh=fresh,
                wait_up_to=wait_up_to,
            )
        )

    def modrinth(
        self,
        path: str,
        *,
        query: Query | None = None,
        body: Any = None,
        method: Method | None = None,
        pool: str | None = None,
        fresh: bool = False,
        wait_up_to: float | None = None,
    ) -> PassthroughAnswer:
        """Sends `api.modrinth.com/v2/<path>` (such as `project/sodium`) through the gateway; Modrinth's answer comes back whatever its status, and only the gateway's own answers raise `ContentGatewayError`."""
        return self._passthrough(
            self._passthrough_request(
                "modrinth",
                path,
                query=query,
                body=body,
                method=method,
                pool=pool,
                fresh=fresh,
                wait_up_to=wait_up_to,
            )
        )

    def modrinth_version_file(
        self,
        sha1: str,
        *,
        pool: str | None = None,
        fresh: bool = False,
        wait_up_to: float | None = None,
    ) -> PassthroughAnswer:
        """`GET /v1/modrinth/version_file/<sha1>`: the version Modrinth lists the file under, or a 404."""
        request = self._modrinth_version_file_request(
            sha1, pool=pool, fresh=fresh, wait_up_to=wait_up_to
        )
        return self._passthrough(request)

    def modrinth_version_files(
        self,
        hashes: Sequence[str],
        *,
        pool: str | None = None,
        fresh: bool = False,
        wait_up_to: float | None = None,
    ) -> PassthroughAnswer:
        """`POST /v1/modrinth/version_files`: the versions Modrinth lists these SHA-1s under, keyed by lowercase hash."""
        request = self._modrinth_version_files_request(
            hashes, pool=pool, fresh=fresh, wait_up_to=wait_up_to
        )
        return self._passthrough(request)

    def resolve(
        self,
        file_ids: Sequence[int],
        *,
        cdn: bool | None = None,
        pool: str | None = None,
        fresh: bool = False,
        wait_up_to: float | None = None,
        timeout: float = RESOLVE_TIMEOUT,
    ) -> Resolved:
        """`POST /v1/resolve`: a download address per CurseForge file id; CurseForge's own failure, which the gateway passes on, raises `ContentGatewayError` with its status."""
        request = self._resolve_request(
            file_ids, cdn=cdn, pool=pool, fresh=fresh, wait_up_to=wait_up_to, timeout=timeout
        )
        return cast(Resolved, self._own(request))

    def minecraft_versions(
        self, *, type: VersionFilter | None = None, loader: Loader | None = None
    ) -> MinecraftVersions:
        """`GET /v1/minecraft/versions`: the Minecraft versions Mojang lists, newest first."""
        return cast(MinecraftVersions, self._own(self._minecraft_versions_request(type, loader)))

    def minecraft_version(self, id: str) -> MinecraftVersionDetails:
        """`GET /v1/minecraft/versions/<id>`: one version with the Java major it needs; `UNKNOWN_VERSION` raises."""
        return cast(MinecraftVersionDetails, self._own(self._minecraft_version_request(id)))

    def loader_versions(self, loader: Loader, *, minecraft: str | None = None) -> LoaderVersions:
        """`GET /v1/minecraft/loaders/<loader>/versions`: a loader's builds, newest first."""
        return cast(LoaderVersions, self._own(self._loader_versions_request(loader, minecraft)))

    @overload
    def java_runtime(self, platform: str, *, major: int, component: None = None) -> JavaRuntime: ...

    @overload
    def java_runtime(self, platform: str, *, major: None = None, component: str) -> JavaRuntime: ...

    def java_runtime(
        self, platform: str, *, major: int | None = None, component: str | None = None
    ) -> JavaRuntime:
        """`GET /v1/minecraft/java`: a Java runtime Mojang ships for `platform`, by `major` or by `component`; `UNKNOWN_RUNTIME` raises."""
        request = self._java_runtime_request(platform, major, component)
        return cast(JavaRuntime, self._own(request))

    def _own(self, request: _Request) -> Any:
        response, body = self._send(request)
        return self._own_answer(request, response, body)

    def _passthrough(self, request: _Request) -> PassthroughAnswer:
        response, body = self._send(request)
        return self._passthrough_answer(request, response, body)

    def _send(self, request: _Request) -> tuple[httpx.Response, Any]:
        url, headers, content = self._build(request)
        deadline = time.monotonic() + (request.wait_up_to or 0)
        timeout = request.timeout if request.timeout is not None else self._timeout
        while True:
            response = self._client.request(
                request.method, url, headers=headers, content=content, timeout=timeout
            )
            outcome = self._settle(request, response, deadline)
            if outcome[0] == "done":
                return response, outcome[1]
            time.sleep(outcome[1])


class AsyncContentGateway(_Gateway):
    """A consumer's connection to one gateway, for asyncio."""

    def __init__(
        self,
        base_url: str,
        *,
        token: str,
        pool: str | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__(base_url, token, pool, timeout)
        self._client = client if client is not None else httpx.AsyncClient(trust_env=False)
        self._owns_client = client is None

    async def aclose(self) -> None:
        """Closes the connections, unless the `httpx.AsyncClient` was passed in."""
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    async def health(self) -> Health:
        """`GET /v1/healthz`, which needs no token."""
        return cast(Health, await self._own(self._health_request()))

    async def budget(self, *, days: int | None = None) -> BudgetSnapshot:
        """`GET /v1/budget`: this minute's calls, the 429 hold and the daily counts of the last `days` UTC days."""
        return cast(BudgetSnapshot, await self._own(self._budget_request(days)))

    async def curseforge(
        self,
        path: str,
        *,
        query: Query | None = None,
        body: Any = None,
        method: Method | None = None,
        pool: str | None = None,
        fresh: bool = False,
        wait_up_to: float | None = None,
    ) -> PassthroughAnswer:
        """Sends `api.curseforge.com/v1/<path>` (such as `mods/search`) through the gateway; CurseForge's answer comes back whatever its status, and only the gateway's own answers raise `ContentGatewayError`."""
        return await self._passthrough(
            self._passthrough_request(
                "curseforge",
                path,
                query=query,
                body=body,
                method=method,
                pool=pool,
                fresh=fresh,
                wait_up_to=wait_up_to,
            )
        )

    async def modrinth(
        self,
        path: str,
        *,
        query: Query | None = None,
        body: Any = None,
        method: Method | None = None,
        pool: str | None = None,
        fresh: bool = False,
        wait_up_to: float | None = None,
    ) -> PassthroughAnswer:
        """Sends `api.modrinth.com/v2/<path>` (such as `project/sodium`) through the gateway; Modrinth's answer comes back whatever its status, and only the gateway's own answers raise `ContentGatewayError`."""
        return await self._passthrough(
            self._passthrough_request(
                "modrinth",
                path,
                query=query,
                body=body,
                method=method,
                pool=pool,
                fresh=fresh,
                wait_up_to=wait_up_to,
            )
        )

    async def modrinth_version_file(
        self,
        sha1: str,
        *,
        pool: str | None = None,
        fresh: bool = False,
        wait_up_to: float | None = None,
    ) -> PassthroughAnswer:
        """`GET /v1/modrinth/version_file/<sha1>`: the version Modrinth lists the file under, or a 404."""
        request = self._modrinth_version_file_request(
            sha1, pool=pool, fresh=fresh, wait_up_to=wait_up_to
        )
        return await self._passthrough(request)

    async def modrinth_version_files(
        self,
        hashes: Sequence[str],
        *,
        pool: str | None = None,
        fresh: bool = False,
        wait_up_to: float | None = None,
    ) -> PassthroughAnswer:
        """`POST /v1/modrinth/version_files`: the versions Modrinth lists these SHA-1s under, keyed by lowercase hash."""
        request = self._modrinth_version_files_request(
            hashes, pool=pool, fresh=fresh, wait_up_to=wait_up_to
        )
        return await self._passthrough(request)

    async def resolve(
        self,
        file_ids: Sequence[int],
        *,
        cdn: bool | None = None,
        pool: str | None = None,
        fresh: bool = False,
        wait_up_to: float | None = None,
        timeout: float = RESOLVE_TIMEOUT,
    ) -> Resolved:
        """`POST /v1/resolve`: a download address per CurseForge file id; CurseForge's own failure, which the gateway passes on, raises `ContentGatewayError` with its status."""
        request = self._resolve_request(
            file_ids, cdn=cdn, pool=pool, fresh=fresh, wait_up_to=wait_up_to, timeout=timeout
        )
        return cast(Resolved, await self._own(request))

    async def minecraft_versions(
        self, *, type: VersionFilter | None = None, loader: Loader | None = None
    ) -> MinecraftVersions:
        """`GET /v1/minecraft/versions`: the Minecraft versions Mojang lists, newest first."""
        request = self._minecraft_versions_request(type, loader)
        return cast(MinecraftVersions, await self._own(request))

    async def minecraft_version(self, id: str) -> MinecraftVersionDetails:
        """`GET /v1/minecraft/versions/<id>`: one version with the Java major it needs; `UNKNOWN_VERSION` raises."""
        request = self._minecraft_version_request(id)
        return cast(MinecraftVersionDetails, await self._own(request))

    async def loader_versions(
        self, loader: Loader, *, minecraft: str | None = None
    ) -> LoaderVersions:
        """`GET /v1/minecraft/loaders/<loader>/versions`: a loader's builds, newest first."""
        request = self._loader_versions_request(loader, minecraft)
        return cast(LoaderVersions, await self._own(request))

    @overload
    async def java_runtime(
        self, platform: str, *, major: int, component: None = None
    ) -> JavaRuntime: ...

    @overload
    async def java_runtime(
        self, platform: str, *, major: None = None, component: str
    ) -> JavaRuntime: ...

    async def java_runtime(
        self, platform: str, *, major: int | None = None, component: str | None = None
    ) -> JavaRuntime:
        """`GET /v1/minecraft/java`: a Java runtime Mojang ships for `platform`, by `major` or by `component`; `UNKNOWN_RUNTIME` raises."""
        request = self._java_runtime_request(platform, major, component)
        return cast(JavaRuntime, await self._own(request))

    async def _own(self, request: _Request) -> Any:
        response, body = await self._send(request)
        return self._own_answer(request, response, body)

    async def _passthrough(self, request: _Request) -> PassthroughAnswer:
        response, body = await self._send(request)
        return self._passthrough_answer(request, response, body)

    async def _send(self, request: _Request) -> tuple[httpx.Response, Any]:
        url, headers, content = self._build(request)
        deadline = time.monotonic() + (request.wait_up_to or 0)
        timeout = request.timeout if request.timeout is not None else self._timeout
        while True:
            response = await self._client.request(
                request.method, url, headers=headers, content=content, timeout=timeout
            )
            outcome = self._settle(request, response, deadline)
            if outcome[0] == "done":
                return response, outcome[1]
            await asyncio.sleep(outcome[1])
