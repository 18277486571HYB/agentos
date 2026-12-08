"""设置读写的领域端口：SettingsRepository 与 SettingsResolver。

规则：
- 只依赖 stdlib、领域类型与设置注册表；不得引入 asyncpg、Redis 或框架。
- SettingsResolver 是业务读取入口：业务代码只依赖它，不直接碰 Repository。
- 解析顺序为「租户覆盖 → 全局默认（tenant_id='*'）→ Catalog 默认」。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from agentos.domain.setting import SettingRecord


@dataclass(frozen=True, slots=True)
class SettingsSnapshot:
    """某租户在当前时刻解析后的全部设置；创建后不可变。

    配额三项（每小时 token / 工具调用、在途任务上限）为 0 表示不限制；
    它们由租户级设置覆盖，用于套餐能力的可运营闭环。
    """

    max_bytes: int
    allowed_extensions: frozenset[str]
    native_images_enabled: bool
    quota_token_limit_per_hour: int = 0
    quota_tool_calls_limit_per_hour: int = 0
    quota_max_inflight_tasks: int = 0
    # 工具执行审批：none=关闭；high_only/medium_up 按风险阈值拦截。
    approval_policy: str = "none"
    approval_timeout_seconds: int = 900
    # 默认运行策略（LoopConfig 字段覆盖）：会话未显式指定的参数自动继承此处。
    runtime_default_policy: dict[str, Any] = field(default_factory=dict)


@runtime_checkable
class SettingsRepository(Protocol):
    """设置读写端口；由 UnitOfWork 提供事务内实现。"""

    async def get(self, tenant_id: str, key: str) -> SettingRecord | None:
        """读取单个设置；不存在时返回 None。"""
        ...

    async def list_by_tenant(self, tenant_id: str) -> list[SettingRecord]:
        """列出某租户显式配置的设置（不含全局默认）。"""
        ...

    async def upsert(
        self,
        *,
        tenant_id: str,
        key: str,
        value: Any,
        actor: str,
        expected_version: int | None,
    ) -> SettingRecord:
        """新增或更新设置；expected_version 非 None 时做乐观并发校验，冲突抛错。"""
        ...


@runtime_checkable
class SettingsResolver(Protocol):
    """设置解析入口：把 tenant_id 解析为强类型设置，带缓存与失效。"""

    async def resolve(self, tenant_id: str) -> SettingsSnapshot:
        """解析租户的附件设置；命中进程内缓存时零额外查询。"""
        ...

    def invalidate(self, tenant_id: str | None = None) -> None:
        """使某租户（None 表示全部）的缓存失效，供配置变更广播后调用。"""
        ...
