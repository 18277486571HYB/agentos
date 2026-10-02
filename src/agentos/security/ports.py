"""认证与授权端口：定义 Principal、AuthContext 及 TokenVerifier 接口。

规则：此文件只依赖 stdlib，禁止引入任何框架或基础设施实现。
所有拒绝决策必须 fail closed：宁可拒绝有效请求，也不放行无效请求。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Protocol, runtime_checkable


# ──────────────────────────────────────────────
# 身份模型
# ──────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class Principal:
    """已通过认证的调用方身份（人类用户或机器应用）。

    tenant_id 是所有资源隔离的核心键，在整个请求生命周期内不变。
    scopes 用于粗粒度能力检查，细粒度策略由 Application 层的 PolicyEngine 负责。
    """

    tenant_id: str
    user_id: str
    scopes: frozenset[str] = field(default_factory=frozenset)
    app_id: str | None = None
    """签发令牌的应用标识；机器凭证令牌必填，用户令牌可为 None。"""
    is_machine: bool = False
    """True 表示调用方是通过 client_credentials 认证的机器应用。"""


@dataclass(frozen=True, slots=True)
class TenantContext:
    """请求级租户上下文，绑定到当前 Principal。

    一旦建立后在整个请求链路中不可变。
    """

    tenant_id: str
    principal: Principal

    def assert_same_tenant(self, other_tenant_id: str) -> None:
        """断言目标资源属于当前租户；失败时抛出 AuthorizationError。"""
        if self.tenant_id != other_tenant_id:
            raise AuthorizationError(
                f"跨租户访问被拒绝：当前租户 {self.tenant_id!r}，"
                f"目标租户 {other_tenant_id!r}"
            )


@dataclass(frozen=True, slots=True)
class AppIdentity:
    """已注册的机器应用身份，对应 chat-auth 中的 RegisteredApp。"""

    app_id: str
    tenant_id: str
    display_name: str
    is_active: bool


class PermissionEffect(Enum):
    """权限决策结果。"""

    ALLOW = "allow"
    DENY = "deny"


@dataclass(frozen=True, slots=True)
class PlatformPermission:
    """平台层权限声明（来自 chat-auth 权限注册）。"""

    code: str
    """权限码，格式：{app_id}.{group}.{action}，例如 agentos.run.create"""
    app_id: str
    group_name: str
    effect: PermissionEffect = PermissionEffect.ALLOW


@dataclass(frozen=True, slots=True)
class ResourceAuthorization:
    """资源级授权决策结果，用于审计和策略记录。"""

    principal: Principal
    resource_type: str
    resource_id: str
    action: str
    effect: PermissionEffect
    reason: str


# ──────────────────────────────────────────────
# 错误类型
# ──────────────────────────────────────────────


class AuthenticationError(Exception):
    """Token 无效、过期或格式错误时抛出。不包含原始 Token 或密钥信息。"""


class AuthorizationError(Exception):
    """调用方身份有效但权限不足时抛出。

    错误信息不得泄露资源存在与否，统一返回「无权访问」。
    """


# ──────────────────────────────────────────────
# Port 接口
# ──────────────────────────────────────────────


@runtime_checkable
class TokenVerifier(Protocol):
    """从原始 Bearer Token 解析并验证 Principal 的端口接口。

    实现者：
    - 生产环境由 ChatAuthTokenVerifier 实现（JWKS 验证 + chat-auth HTTP 权限查询）。
    - 本地开发使用 LocalDevTokenVerifier stub（见 security/stub.py）。
    """

    async def verify(self, token: str) -> Principal:
        """验证 token 并返回 Principal；失败时抛出 AuthenticationError。

        严禁将原始 token、JWT payload 或任何密钥信息写入日志。
        """
        ...


@runtime_checkable
class PermissionChecker(Protocol):
    """查询调用方是否持有指定平台权限的端口接口。"""

    async def has_permission(
        self,
        principal: Principal,
        permission_code: str,
    ) -> bool:
        """返回 True 表示有权，False 表示无权。网络失败时 fail closed 返回 False。"""
        ...

    async def list_permissions(self, principal: Principal) -> list[PlatformPermission]:
        """返回 principal 在当前租户下的全部平台权限列表。"""
        ...
