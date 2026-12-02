"""生产级 JWT 验证器：从 JWKS 端点获取公钥并验证 RS256/ES256 令牌。

规则：
- 不缓存或记录原始 Token、私钥、或 JWT payload 的敏感字段。
- JWKS 刷新失败时 fail closed（拒绝请求）。
- 验证失败一律抛出 AuthenticationError，不暴露具体原因给调用方。
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

import jwt
from jwt import PyJWKClient, PyJWKClientConnectionError, PyJWKClientError

from agentos.security.ports import AuthenticationError, Principal

LOGGER = logging.getLogger(__name__)

# 机器令牌声明中的 app_id 字段名（与 chat-auth 约定一致）
_CLAIM_APP_ID = "app_id"
_CLAIM_IS_MACHINE = "is_machine"
# 用户令牌的用户标识声明；机器令牌（client_credentials）没有该字段。
_CLAIM_PRINCIPAL_ID = "principal_id"
_CLAIM_SCOPES = "scopes"
# chat-auth 机器令牌（client_credentials）把授权 scope 写在 authorities 列表
# （见 chat-auth AuthorizationDataConfig.machineTokenCustomizer）；用户令牌用
# scopes。两种 claim 都读取并取并集，机器与用户令牌的行为保持一致。
_CLAIM_AUTHORITIES = "authorities"


def _extract_scopes(payload: dict[str, Any]) -> frozenset[str]:
    """从 JWT payload 提取授权 scope：scopes 与 authorities 并集。"""
    merged: set[str] = set()
    for claim in (_CLAIM_SCOPES, _CLAIM_AUTHORITIES):
        raw = payload.get(claim)
        if isinstance(raw, list):
            merged.update(str(item) for item in raw)
    return frozenset(merged)


class JwtVerifier:
    """生产级 JWT 验证器，支持 JWKS 公钥缓存与定时刷新。

    实例应在进程启动时创建并复用（单例），不要每次请求都构造新实例。
    线程/协程安全：内部锁保护 JWKS 刷新，防止并发 thundering herd。
    """

    def __init__(
        self,
        *,
        jwks_url: str,
        issuer: str,
        audience: str,
        cache_ttl_seconds: int = 300,
        http_timeout_seconds: float = 3.0,
    ) -> None:
        if not jwks_url:
            raise ValueError("jwks_url 不能为空")
        if not issuer:
            raise ValueError("issuer 不能为空")
        self._issuer = issuer
        self._audience = audience
        self._cache_ttl = cache_ttl_seconds
        self._http_timeout = http_timeout_seconds
        self._jwks_client = PyJWKClient(jwks_url, cache_keys=True)
        self._last_refresh: float = 0.0
        self._refresh_lock = asyncio.Lock()

    async def verify(self, token: str) -> Principal:
        """验证 Bearer Token 并返回 Principal；任何失败都抛出 AuthenticationError。

        严禁将 token 内容、解码结果或 jwk 信息写入日志。
        """
        await self._maybe_refresh_jwks()
        try:
            signing_key = self._jwks_client.get_signing_key_from_jwt(token)
            payload: dict[str, Any] = jwt.decode(
                token,
                signing_key.key,
                algorithms=["RS256", "ES256"],
                issuer=self._issuer,
                audience=self._audience,
                options={"require": ["exp", "iat", "sub", "iss", "aud"]},
            )
        except PyJWKClientConnectionError as exc:
            LOGGER.warning("JWKS 端点不可达，认证拒绝", extra={"reason": "jwks_unavailable"})
            raise AuthenticationError("认证服务暂时不可用，请稍后重试") from exc
        except jwt.ExpiredSignatureError as exc:
            raise AuthenticationError("Token 已过期") from exc
        except jwt.InvalidAudienceError as exc:
            raise AuthenticationError("Token audience 不匹配") from exc
        except jwt.InvalidIssuerError as exc:
            raise AuthenticationError("Token issuer 不匹配") from exc
        except jwt.DecodeError as exc:
            raise AuthenticationError("Token 格式无效") from exc
        except PyJWKClientError:
            # 本地缓存的 JWKS 里没有令牌的 kid：签发方可能刚轮换密钥。强制重取
            # 一次再验，避免轮换窗口内（缓存 TTL 内）拒绝全部合法请求。
            # 必须排在 jwt.PyJWTError 之前——PyJWKClientError 是它的子类。
            payload = await self._retry_after_force_refresh(token)
        except jwt.PyJWTError as exc:
            raise AuthenticationError("Token 验证失败") from exc

        try:
            return _extract_principal(payload)
        except (KeyError, ValueError) as exc:
            raise AuthenticationError("Token 载荷结构不符合要求") from exc

    async def _maybe_refresh_jwks(self) -> None:
        """若缓存过期则异步刷新 JWKS；持锁防止并发重复刷新。"""
        now = time.monotonic()
        if now - self._last_refresh < self._cache_ttl:
            return
        async with self._refresh_lock:
            # double-check
            if time.monotonic() - self._last_refresh < self._cache_ttl:
                return
            await self._refresh_locked()

    async def _retry_after_force_refresh(self, token: str) -> dict[str, Any]:
        """遇到未知 kid 时强制重取 JWKS 再验一次，拿到解码后的 payload。"""
        async with self._refresh_lock:
            await self._refresh_locked()
        try:
            signing_key = self._jwks_client.get_signing_key_from_jwt(token)
            return jwt.decode(
                token,
                signing_key.key,
                algorithms=["RS256", "ES256"],
                issuer=self._issuer,
                audience=self._audience,
                options={"require": ["exp", "iat", "sub", "iss", "aud"]},
            )
        except (jwt.PyJWTError, PyJWKClientError) as exc:
            raise AuthenticationError("Token 验证失败") from exc

    async def _refresh_locked(self) -> None:
        """调用方须已持有刷新锁；失败时按「从未成功过则 fail closed」处理。"""
        try:
            # PyJWKClient.fetch_data 是同步调用，在线程池中执行
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, self._jwks_client.fetch_data)
            self._last_refresh = time.monotonic()
        except Exception:
            LOGGER.warning("JWKS 刷新失败", exc_info=True)
            # 若从未成功刷新则 fail closed（last_refresh 仍为 0）
            if self._last_refresh == 0.0:
                raise


def _extract_principal(payload: dict[str, Any]) -> Principal:
    """从已验证的 JWT payload 中提取 Principal。

    sub 字段格式：{tenant_id}:{user_id}（用户令牌）或仅含 app_id（机器令牌）。
    """
    sub: str = payload["sub"]
    app_id: str | None = payload.get(_CLAIM_APP_ID)
    # 用户令牌同时带 app_id（签发应用）和 principal_id（用户身份）；机器令牌只有
    # app_id。不能用「app_id 存在」判定机器令牌——否则任何指定了登录应用的
    # 用户令牌都会被误判成机器身份，应用隔离与按用户授权都会失效。
    has_user_identity = bool(payload.get(_CLAIM_PRINCIPAL_ID))
    is_machine: bool = bool(payload.get(_CLAIM_IS_MACHINE, False)) or (
        bool(app_id) and not has_user_identity
    )
    scopes = _extract_scopes(payload)

    # tenant_id 可从独立 claim 或 sub 前缀获取
    tenant_id: str = payload.get("tenant_id", "")
    if not tenant_id:
        # 兜底：尝试从 sub 解析 "tenant_id:user_id"
        parts = sub.split(":", 1)
        if len(parts) == 2:
            tenant_id, user_id = parts[0], parts[1]
        else:
            tenant_id = sub
            user_id = sub
    else:
        user_id = payload.get("user_id", sub)

    if not tenant_id:
        raise ValueError("无法从 Token 提取 tenant_id")

    return Principal(
        tenant_id=tenant_id,
        user_id=user_id,
        scopes=scopes,
        app_id=app_id,
        is_machine=is_machine,
    )
