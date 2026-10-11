"""Shared asynchronous HTTP client for New API."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass(frozen=True, slots=True)
class NewApiError(Exception):
    """A sanitized New API transport or HTTP failure."""

    status_code: int
    retryable: bool
    message: str = ""

    def __str__(self) -> str:
        if self.status_code:
            return f"New API request failed with HTTP {self.status_code}"
        return "New API request failed"


class NewApiClient:
    """Owns New API authentication and HTTP protocol details."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        http_client: httpx.AsyncClient,
        timeout_seconds: float = 120.0,
    ) -> None:
        normalized_url = base_url.rstrip("/")
        if not normalized_url:
            raise ValueError("New API base URL must not be empty")
        if not api_key.strip():
            raise ValueError("New API API key must not be empty")
        self._base_url = normalized_url
        self._api_key = api_key
        self._http_client = http_client
        self._timeout_seconds = timeout_seconds

    async def post_json(
        self,
        path: str,
        payload: dict[str, Any],
        *,
        operation_id: str,
    ) -> dict[str, Any]:
        try:
            response = await self._http_client.post(
                self._url(path),
                json=payload,
                headers=self._headers(),
                timeout=self._timeout_seconds,
            )
        except httpx.TimeoutException as exc:
            raise NewApiError(0, True) from exc
        except httpx.RequestError as exc:
            raise NewApiError(0, True) from exc

        if response.is_error:
            raise self._response_error(response)

        try:
            body = response.json()
        except ValueError as exc:
            raise NewApiError(response.status_code, False) from exc
        if not isinstance(body, dict):
            raise NewApiError(response.status_code, False)
        return body

    async def stream_sse(
        self,
        path: str,
        payload: dict[str, Any],
        *,
        operation_id: str,
    ) -> AsyncIterator[dict[str, Any]]:
        del operation_id
        try:
            async with self._http_client.stream(
                "POST",
                self._url(path),
                json=payload,
                headers=self._headers(),
                timeout=self._timeout_seconds,
            ) as response:
                if response.is_error:
                    await response.aread()
                    raise self._response_error(response)
                async for line in response.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if not data:
                        continue
                    if data == "[DONE]":
                        return
                    try:
                        chunk = json.loads(data)
                    except json.JSONDecodeError:
                        continue
                    if isinstance(chunk, dict):
                        yield chunk
        except NewApiError:
            raise
        except httpx.TimeoutException as exc:
            raise NewApiError(0, True) from exc
        except httpx.RequestError as exc:
            raise NewApiError(0, True) from exc

    def _url(self, path: str) -> str:
        return f"{self._base_url}/{path.lstrip('/')}"

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    @staticmethod
    def _response_error(response: httpx.Response) -> NewApiError:
        message = ""
        try:
            body = response.json()
        except ValueError:
            body = None
        if isinstance(body, dict):
            error = body.get("error")
            if isinstance(error, dict):
                raw_message = error.get("message")
                if isinstance(raw_message, str):
                    message = raw_message
        status = response.status_code
        return NewApiError(
            status,
            status in {408, 409, 425, 429} or status >= 500,
            message,
        )
