"""chat-auth 授权快照同步 HTTP 客户端。"""

from __future__ import annotations

import base64
from typing import Any

import httpx


class ChatAuthAuthorizationClient:
    def __init__(
        self,
        *,
        base_url: str,
        client_id: str,
        client_secret: str,
        timeout_seconds: float = 3.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._client_id = client_id
        self._client_secret = client_secret
        self._timeout = timeout_seconds

    async def register_permissions(self, permissions: list[dict[str, str]]) -> int:
        """向 chat-auth 幂等注册 AgentOS 权限定义。"""
        if not permissions:
            return 0
        async with httpx.AsyncClient(timeout=self._timeout) as client:
            token_response = await client.post(
                f"{self._base_url}/oauth2/token",
                data={
                    "grant_type": "client_credentials",
                    "scope": "auth.permission.register",
                },
                headers={"Authorization": self._basic_auth()},
            )
            token_response.raise_for_status()
            token = token_response.json().get("access_token")
            if not isinstance(token, str) or not token:
                raise RuntimeError("chat-auth 未返回权限注册机器令牌")
            registered = 0
            for start in range(0, len(permissions), 200):
                batch = permissions[start : start + 200]
                response = await client.post(
                    f"{self._base_url}/api/v1/platform/permissions",
                    json={"permissions": batch},
                    headers={"Authorization": f"Bearer {token}"},
                )
                response.raise_for_status()
                registered += len(batch)
            return registered

    async def fetch_snapshot(self, system_code: str, tenant_id: str) -> dict[str, Any]:
        """通过 client_credentials 拉取授权展开快照。"""
        async with httpx.AsyncClient(timeout=self._timeout) as client:
            token_response = await client.post(
                f"{self._base_url}/oauth2/token",
                data={
                    "grant_type": "client_credentials",
                    "scope": "agentos.authorization.snapshot",
                },
                headers={"Authorization": self._basic_auth()},
            )
            token_response.raise_for_status()
            token_body = token_response.json()
            token = token_body.get("access_token")
            if not isinstance(token, str) or not token:
                raise RuntimeError("chat-auth 未返回授权快照机器令牌")
            response = await client.get(
                f"{self._base_url}/api/v1/internal/authorization/snapshot",
                # chat-auth Controller 的 @RequestParam 是 camelCase
                params={"systemCode": system_code, "tenantId": tenant_id},
                headers={"Authorization": f"Bearer {token}"},
            )
            response.raise_for_status()
            body = response.json()
            if not isinstance(body, dict):
                raise RuntimeError("chat-auth 授权快照响应格式无效")
            data = body.get("data", body)
            if not isinstance(data, dict):
                raise RuntimeError("chat-auth 授权快照数据格式无效")
            return data

    def _basic_auth(self) -> str:
        encoded = base64.b64encode(f"{self._client_id}:{self._client_secret}".encode()).decode(
            "ascii"
        )
        return f"Basic {encoded}"
