from __future__ import annotations

import json
import math
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, cast
from urllib.parse import quote, urlencode

import httpx

from .errors import ApiError, ContentGatewayError
from .generated import Loader, ResolveRequest, VersionFilesRequest, VersionFilter

CacheStatus = Literal["hit", "miss", "stale"]
"""How the gateway answered a passthrough call, from `X-Cache`."""

QueryValue = str | int | float | bool | None

Query = Mapping[str, QueryValue] | Sequence[tuple[str, QueryValue]]
"""Query parameters, as a mapping or as pairs, which may repeat a name; `None` values are left out and booleans become `true` or `false`."""

Method = Literal["GET", "POST"]

_CACHE_HEADER = "x-cache"
_POOL_HEADER = "x-budget-pool"
_CACHE_STATUSES: tuple[CacheStatus, ...] = ("hit", "miss", "stale")
_JSON_TYPE = re.compile(r"\bjson\b", re.IGNORECASE)
_SECONDS = re.compile(r"^\d+$")


@dataclass(frozen=True, slots=True)
class PassthroughAnswer:
    """What an upstream (CurseForge or Modrinth) answered through the gateway."""

    status: int
    ok: bool
    cache: CacheStatus
    body: Any
    headers: httpx.Headers


@dataclass(frozen=True, slots=True)
class _Request:
    method: Method
    path: str
    query: Query | None = None
    body: Any = None
    authenticated: bool = True
    pool: str | None = None
    fresh: bool = False
    wait_up_to: float | None = None
    timeout: float | None = None


_Outcome = tuple[Literal["done"], Any] | tuple[Literal["wait"], float]


class _Gateway:
    def __init__(self, base_url: str, token: str, pool: str | None, timeout: float) -> None:
        self._base_url = base_url.rstrip("/")
        self._token = token
        self._pool = pool
        self._timeout = timeout

    def _build(self, request: _Request) -> tuple[str, dict[str, str], bytes | None]:
        url = self._base_url + request.path + _query_string(request.query)
        headers = {"accept": "application/json"}
        if request.authenticated:
            headers["authorization"] = f"Bearer {self._token}"
            pool = request.pool if request.pool is not None else self._pool
            if pool is not None:
                headers[_POOL_HEADER] = pool
        if request.fresh:
            headers["cache-control"] = "no-cache"
        content: bytes | None = None
        if request.body is not None:
            headers["content-type"] = "application/json"
            content = json.dumps(request.body).encode()
        return url, headers, content

    def _settle(self, request: _Request, response: httpx.Response, deadline: float) -> _Outcome:
        body = _read_body(response)
        if _CACHE_HEADER in response.headers or response.is_success:
            return ("done", body)
        error = _as_api_error(body)
        wait = _retry_after(response, error)
        if response.status_code == 503 and wait is not None and time.monotonic() + wait <= deadline:
            return ("wait", wait)
        fallback = f"the gateway answered {response.status_code} to {request.method} {request.path}"
        if isinstance(body, str) and body != "":
            fallback += f": {body}"
        raise ContentGatewayError(
            response.status_code,
            error,
            fallback,
            None if wait is None else round(wait * 1000),
            body,
            response.headers,
        )

    @staticmethod
    def _own_answer(request: _Request, response: httpx.Response, body: Any) -> Any:
        cache = response.headers.get(_CACHE_HEADER)
        if response.is_success and cache is None and isinstance(body, dict):
            return body
        answered = f"{response.status_code} answer to {request.method} {request.path}"
        raise ContentGatewayError(
            response.status_code,
            None,
            f"the {answered} is an upstream's, passed on by the gateway (X-Cache: {cache})"
            if cache in _CACHE_STATUSES
            else f"the {answered} is not the gateway's JSON",
            None,
            body,
            response.headers,
        )

    @staticmethod
    def _passthrough_answer(
        request: _Request, response: httpx.Response, body: Any
    ) -> PassthroughAnswer:
        cache = response.headers.get(_CACHE_HEADER)
        if cache not in _CACHE_STATUSES:
            raise ContentGatewayError(
                response.status_code,
                None,
                f"the answer to {request.method} {request.path} did not come through the gateway: "
                + (
                    "no X-Cache header"
                    if cache is None
                    else f"X-Cache {json.dumps(cache)} is not one the gateway sends"
                ),
                None,
                body,
                response.headers,
            )
        return PassthroughAnswer(
            status=response.status_code,
            ok=response.is_success,
            cache=cast(CacheStatus, cache),
            body=body,
            headers=response.headers,
        )

    @staticmethod
    def _passthrough_request(
        upstream: str,
        path: str,
        *,
        query: Query | None,
        body: Any,
        method: Method | None,
        pool: str | None,
        fresh: bool,
        wait_up_to: float | None,
    ) -> _Request:
        chosen: Method = method if method is not None else ("GET" if body is None else "POST")
        if chosen == "GET" and body is not None:
            raise TypeError(
                f"a GET to {path} cannot carry a body; leave method unset or make it POST"
            )
        return _Request(
            method=chosen,
            path=f"/v1/{upstream}/{path.lstrip('/')}",
            query=query,
            body=body,
            pool=pool,
            fresh=fresh,
            wait_up_to=wait_up_to,
        )

    @staticmethod
    def _health_request() -> _Request:
        return _Request("GET", "/v1/healthz", authenticated=False)

    @classmethod
    def _modrinth_version_file_request(
        cls, sha1: str, *, pool: str | None, fresh: bool, wait_up_to: float | None
    ) -> _Request:
        return cls._passthrough_request(
            "modrinth",
            f"version_file/{quote(sha1, safe='')}",
            query=None,
            body=None,
            method=None,
            pool=pool,
            fresh=fresh,
            wait_up_to=wait_up_to,
        )

    @classmethod
    def _modrinth_version_files_request(
        cls, hashes: Sequence[str], *, pool: str | None, fresh: bool, wait_up_to: float | None
    ) -> _Request:
        body: VersionFilesRequest = {"hashes": list(hashes), "algorithm": "sha1"}
        return cls._passthrough_request(
            "modrinth",
            "version_files",
            query=None,
            body=body,
            method=None,
            pool=pool,
            fresh=fresh,
            wait_up_to=wait_up_to,
        )

    @staticmethod
    def _budget_request(days: int | None) -> _Request:
        return _Request("GET", "/v1/budget", query=None if days is None else {"days": days})

    @staticmethod
    def _resolve_request(
        file_ids: Sequence[int],
        *,
        cdn: bool | None,
        pool: str | None,
        fresh: bool,
        wait_up_to: float | None,
        timeout: float,
    ) -> _Request:
        body: ResolveRequest = {"fileIds": list(file_ids)}
        if cdn is not None:
            body["cdn"] = cdn
        return _Request(
            "POST",
            "/v1/resolve",
            body=body,
            pool=pool,
            fresh=fresh,
            wait_up_to=wait_up_to,
            timeout=timeout,
        )

    @staticmethod
    def _minecraft_versions_request(type: VersionFilter | None, loader: Loader | None) -> _Request:
        return _Request("GET", "/v1/minecraft/versions", query={"type": type, "loader": loader})

    @staticmethod
    def _minecraft_version_request(id: str) -> _Request:
        return _Request("GET", f"/v1/minecraft/versions/{quote(id, safe='')}")

    @staticmethod
    def _loader_versions_request(loader: Loader, minecraft: str | None) -> _Request:
        return _Request(
            "GET",
            f"/v1/minecraft/loaders/{quote(loader, safe='')}/versions",
            query={"minecraft": minecraft},
        )

    @staticmethod
    def _java_runtime_request(platform: str, major: int | None, component: str | None) -> _Request:
        if (major is None) == (component is None):
            raise ValueError("pass either major or component")
        return _Request(
            "GET",
            "/v1/minecraft/java",
            query={"platform": platform, "major": major, "component": component},
        )


def _query_string(query: Query | None) -> str:
    if query is None:
        return ""
    items = query.items() if isinstance(query, Mapping) else query
    pairs = [(name, _query_value(value)) for name, value in items if value is not None]
    return f"?{urlencode(pairs)}" if pairs else ""


def _query_value(value: str | int | float | bool) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _read_body(response: httpx.Response) -> Any:
    text = response.text
    if text == "":
        return None
    if not _JSON_TYPE.search(response.headers.get("content-type", "")):
        return text
    try:
        return json.loads(text)
    except ValueError:
        return text


def _as_api_error(body: Any) -> ApiError | None:
    if not isinstance(body, dict):
        return None
    code, message = body.get("code"), body.get("message")
    if not isinstance(code, str) or not isinstance(message, str):
        return None
    error: ApiError = {"code": code, "message": message}
    pool = body.get("pool")
    if isinstance(pool, str):
        error["pool"] = pool
    ms = body.get("retryAfterMs")
    if isinstance(ms, int | float) and not isinstance(ms, bool) and math.isfinite(ms):
        error["retryAfterMs"] = math.ceil(ms)
    return error


def _retry_after(response: httpx.Response, error: ApiError | None) -> float | None:
    if error is not None and "retryAfterMs" in error:
        return error["retryAfterMs"] / 1000
    header = response.headers.get("retry-after", "").strip()
    if _SECONDS.match(header):
        return float(header)
    return None
