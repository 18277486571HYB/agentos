"""UsageQueryService：向业务侧提供用量计量查询（不负责定价、余额或结算）。

职责边界（刻意做小）：

- **模型**：透传 New API 结算出的权威费用与 token 数；AgentOS 不按模型名
  自行推算价格，避免与 New API 的渠道折扣、价格版本不一致。
- **工具**：只返回调用次数事实（尝试次数、去重后的逻辑调用数、成功/失败/未知），
  不返回任何金额。业务侧用这些次数自行决定怎么计费。

因此这里没有 reserve/commit、余额扣减或账单生成——那些属于业务侧计费系统。
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from agentos.domain.usage import UsageCategory, UsageRecordPage, UsageSummary

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]

# 未指定 since 时的默认窗口：最近 24 小时。
_DEFAULT_WINDOW = timedelta(hours=24)


class UsageQueryService:
    """按租户查询用量总账与明细。"""

    def __init__(self, *, uow_factory: UowFactory) -> None:
        self._uow_factory = uow_factory

    async def summarize(
        self,
        *,
        tenant_id: str,
        since: datetime | None = None,
        until: datetime | None = None,
        session_id: uuid.UUID | None = None,
        model_limit: int = 10,
    ) -> UsageSummary:
        """返回窗口内的 token/费用总账、按模型明细与按工具次数。

        ``session_id`` 非空时只统计该会话（日志监控按会话查看用量时使用）。
        """
        window_start = since or datetime.now(UTC) - _DEFAULT_WINDOW
        uow = self._uow_factory()
        async with uow as active:
            summary = await active.usage.summarize_usage(
                tenant_id,
                since=window_start,
                until=until,
                session_id=session_id,
                model_limit=model_limit,
            )
            tools = await active.usage.summarize_tools(
                tenant_id,
                since=window_start,
                until=until,
                session_id=session_id,
            )
        return replace(summary, until=until, tools=tuple(tools))

    async def list_records(
        self,
        *,
        tenant_id: str,
        since: datetime | None = None,
        until: datetime | None = None,
        category: UsageCategory | None = None,
        tool_name: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> UsageRecordPage:
        """返回窗口内的用量明细分页（时间倒序）。"""
        window_start = since or datetime.now(UTC) - _DEFAULT_WINDOW
        uow = self._uow_factory()
        async with uow as active:
            return await active.usage.list_records(
                tenant_id,
                since=window_start,
                until=until,
                category=category,
                tool_name=tool_name,
                limit=limit,
                offset=offset,
            )
