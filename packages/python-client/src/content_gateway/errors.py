from __future__ import annotations

from typing import Any, NotRequired, TypeAlias, TypedDict

import httpx

from .generated import ErrorCode as _GeneratedErrorCode

KnownErrorCode: TypeAlias = _GeneratedErrorCode
"""The error codes this version of the client knows."""

ErrorCode: TypeAlias = KnownErrorCode | str
"""What went wrong: one of the codes this version of the client knows (`KnownErrorCode`), or a code a newer gateway added inside `/v1`."""


class ApiError(TypedDict):
    """The JSON body of every error the gateway answers itself."""

    code: ErrorCode
    message: str
    pool: NotRequired[str]
    retryAfterMs: NotRequired[int]


class ContentGatewayError(Exception):
    """An answer that is not the one asked for: the gateway's own error, or, from the gateway's own routes, anything but its JSON (an upstream's failure passed on by `resolve()`, a page from something else at the base URL); `code` is `None` unless it was the gateway's JSON error, and `retry_after_ms` is the body's `retryAfterMs`, else `Retry-After`."""

    status: int
    code: ErrorCode | None
    pool: str | None
    retry_after_ms: int | None
    message: str
    body: Any
    """The answer's body parsed as JSON, the text when it is not JSON, or `None` when there was none."""
    headers: httpx.Headers
    """The answer's headers."""

    def __init__(
        self,
        status: int,
        error: ApiError | None,
        fallback: str,
        retry_after_ms: int | None = None,
        body: Any = None,
        headers: httpx.Headers | None = None,
    ) -> None:
        super().__init__(status, error, fallback, retry_after_ms, body, headers)
        self.message = error["message"] if error is not None else fallback
        self.status = status
        self.code = error["code"] if error is not None else None
        self.pool = error.get("pool") if error is not None else None
        from_body = error.get("retryAfterMs") if error is not None else None
        self.retry_after_ms = from_body if from_body is not None else retry_after_ms
        self.body = body
        self.headers = headers if headers is not None else httpx.Headers()

    @property
    def retry_after(self) -> float | None:
        """`retry_after_ms` in seconds, the unit of `timeout` and `wait_up_to`."""
        return None if self.retry_after_ms is None else self.retry_after_ms / 1000

    def __str__(self) -> str:
        return self.message
