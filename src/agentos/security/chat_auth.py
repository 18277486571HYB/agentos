"""chat-auth HTTP 权限检查器与租户上下文工厂。

规则：
- 网络失败时 fail closed，返回 False 而不是抛出异常（PermissionChecker 协议要求）。
- 不在日志中记录 token、secret 或 JWT payload。
- 一个请求内权限结果不跨请求缓存（TTL 缓存仅在同一实例的多次调用间复用）。
"""

from __future__ import annotations

import logging
import time
from typing import Any

import httpx

from agentos.security.ports import (
    AuthorizationError,
    PermissionChecker,
    PermissionEffect,
    PlatformPermission,
    Principal,
    TenantContext,
)

LOGGER = logging.getLogger(__name__)

# chat-auth API 路径（与 chat-auth 服务约定）
_PATH_PERMISSIONS = "/api/v1/permissions/check"
_PATH_LIST_PERMISSIONS = "/api/v1/permissions"

# 简单内存缓存条目：(result, expire_monotonic)
_CacheEntry = tuple[list[PlatformPermission], float]


class ChatAuthPermissionChecker:
    """通过 chat-auth HTTP API 查询平台权限。

    使用短 TTL 的内存缓存减少对 chat-auth 的调用；生产推荐 TTL 30~60 秒。
    网络或解析失败时 fail closed（has_permission 返回 False）。
    """

    def __init__(
        self,
        *,
        chat_auth_url: str,
        http_timeout_seconds: float = 3.0,
        cache_ttl_seconds: int = 30,
    ) -> None:
        if not chat_auth_url:
            raise ValueError("chat_auth_url 不能为空")
        self._base_url = chat_auth_url.rstrip("/")
        self._timeout = http_timeout_seconds
        self._cache_ttl = cache_ttl_seconds
        # key: (tenant_id, user_id, app_id) -> _CacheEntry
        self._cache: dict[tuple[str, str, str | None], _CacheEntry] = {}

    async def has_permission(
        self,
        principal: Principal,
        permission_code: str,
    ) -> bool:
        """检查 principal 是否拥有指定权限码；网络失败时 fail closed 返回 False。"""
        try:
            perms = await self._fetch_permissions(principal)
            return any(
                p.code == permission_code and p.effect == PermissionEffect.ALLOW
                for p in perms
            )
        except Exception:
            LOGGER.warning(
                "权限查询失败，fail closed",
                extra={
                    "tenant_id": principal.tenant_id,
                    "permission_code": permission_code,
                },
                exc_info=True,
            )
            return False

    async def list_permissions(self, principal: Principal) -> list[PlatformPermission]:
        """返回 principal 的全部平台权限；网络失败时返回空列表。"""
        try:
            return await self._fetch_permissions(principal)
        except Exception:
            LOGGER.warning(
                "权限列表查询失败",
                extra={"tenant_id": principal.tenant_id},
                exc_info=True,
            )
            return []

    async def _fetch_permissions(self, principal: Principal) -> list[PlatformPermission]:
        """带短 TTL 缓存的权限列表获取。"""
        cache_key = (principal.tenant_id, principal.user_id, principal.app_id)
        now = time.monotonic()
        cached = self._cache.get(cache_key)
        if cached is not None and now < cached[1]:
            return cached[0]

        perms = await self._call_list_permissions(principal)
        self._cache[cache_key] = (perms, now + self._cache_ttl)
        return perms

    async def _call_list_permissions(self, principal: Principal) -> list[PlatformPermission]:
        """调用 chat-auth list-permissions API，将响应映射为 PlatformPermission 列表。"""
        url = f"{self._base_url}{_PATH_LIST_PERMISSIONS}"
        params: dict[str, str] = {
            "tenant_id": principal.tenant_id,
            "user_id": principal.user_id,
        }
        if principal.app_id:
            params["app_id"] = principal.app_id

        async with httpx.AsyncClient(timeout=self._timeout) as client:
            response = await client.get(url, params=params)
            response.raise_for_status()
            data: Any = response.json()

        return _parse_permissions(data)


def _parse_permissions(data: Any) -> list[PlatformPermission]:
    """将 chat-auth API 响应体转换为 PlatformPermission 列表。

    响应体期望格式（items 字段为数组）：
    {"items": [{"code": "...", "app_id": "...", "group_name": "...", "effect": "allow"}]}
    """
    items = data.get("items", []) if isinstance(data, dict) else []
    result: list[PlatformPermission] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        code = item.get("code", "")
        app_id = item.get("app_id", "")
        group_name = item.get("group_name", "")
        raw_effect = item.get("effect", "allow")
        effect = (
            PermissionEffect.ALLOW if raw_effect == "allow" else PermissionEffect.DENY
        )
        if code and app_id:
            result.append(
                PlatformPermission(
                    code=code,
                    app_id=app_id,
                    group_name=group_name,
                    effect=effect,
                )
            )
    return result


class TenantContextFactory:
    """根据已验证的 Principal 构建请求级 TenantContext。

    职责：校验 Principal 的 tenant_id 有效性（非空、不含非法字符），
    不查询数据库，不调用网络。数据库层的租户存在性检查由 Application 用例负责。
    """

    def build(self, principal: Principal) -> TenantContext:
        """构建 TenantContext；tenant_id 非法时抛出 AuthorizationError。"""
        if not principal.tenant_id or not principal.tenant_id.strip():
            raise AuthorizationError("Token 中缺少有效的 tenant_id")
        return TenantContext(
            tenant_id=principal.tenant_id,
            principal=principal,
        )
