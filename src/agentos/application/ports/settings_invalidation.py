"""设置缓存失效的广播端口。

规则：只依赖 stdlib 与领域类型；不得引入 Redis 或任何客户端库。
写入设置后由 API 进程 publish，其他进程/副本订阅后 invalidate 本地缓存。
Redis 不可用时不阻断写入：缓存另有 TTL 兜底，最终一致由 TTL 收敛。
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class SettingsInvalidationBus(Protocol):
    """设置变更广播端口。"""

    async def publish(self, *, tenant_id: str | None) -> None:
        """广播某租户（None 表示全部租户）的设置缓存失效。失败必须静默降级。"""
        ...

    async def listen(self) -> None:
        """持续订阅失效事件并调用本地 resolver.invalidate，直到被取消。"""
        ...
