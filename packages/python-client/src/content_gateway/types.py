from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

import httpx

CacheStatus = Literal["hit", "miss", "stale"]
"""How the gateway answered a passthrough call, from `X-Cache`."""

QueryValue = str | int | float | bool | None

Query = Mapping[str, QueryValue] | Sequence[tuple[str, QueryValue]]
"""Query parameters, as a mapping or as pairs, which may repeat a name; `None` values are left out and booleans become `true` or `false`."""

Method = Literal["GET", "POST"]


@dataclass(frozen=True, slots=True)
class PassthroughAnswer:
    """What an upstream (CurseForge or Modrinth) answered through the gateway."""

    status: int
    ok: bool
    cache: CacheStatus
    body: Any
    headers: httpx.Headers
