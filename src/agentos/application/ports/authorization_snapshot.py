"""AgentOS 本地授权快照同步端口。"""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class AuthorizationSnapshotLoader(Protocol):
    async def sync_tenant(self, tenant_id: str) -> int:
        """拉取指定租户最新快照并原子写入本地。"""
        ...


@runtime_checkable
class PermissionCatalogRegistrar(Protocol):
    """把权限目录提交给 chat-auth 的端口。

    实现在基础设施层（HTTP 客户端），应用层只依赖这个协议，
    避免权限注册逻辑反向依赖具体传输方式。
    """

    async def register_permissions(self, permissions: list[dict[str, str]]) -> int:
        """幂等注册权限定义，返回提交条数。"""
        ...
