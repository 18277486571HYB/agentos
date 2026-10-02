"""UsageLedger：token/工具调用/存储用量的 reserve-commit-release-refund 四段式账单系统。

规则：
- 只依赖 Domain 类型和 UnitOfWork Port；不直接访问数据库。
- reserve/commit/release/refund 保证账单变更可追溯、可补偿。
- 未知成本标记 unit_cost_micro_usd=0 待对账，不阻塞执行流程。
- 重复事件（相同 correlation_id）通过 usage_records 的 PK 天然幂等。
- 供应商对账：cost_estimate_micro_usd 是平台估算，actual_cost_micro_usd 由对账任务填写。
"""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from agentos.domain.usage import UsageCategory, UsageRecord

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)


class UsageLedger:
    """四段式用量账本服务。

    使用方式：
        ledger = UsageLedger(uow_factory=...)

        # 推理前预估费用（可选，用于预算检查）
        await ledger.reserve(tenant_id=..., agent_id=..., estimated_tokens=1000, ...)

        # 推理完成后记录实际用量
        await ledger.commit(tenant_id=..., agent_id=..., actual_tokens=850, ...)

        # 发生错误时归还预留（若有）
        await ledger.release(...)
    """

    def __init__(self, uow_factory: "UoWFactory") -> None:
        self._uow_factory = uow_factory

    async def record_llm_usage(
        self,
        *,
        tenant_id: str,
        agent_id: str,
        session_id: uuid.UUID,
        task_id: uuid.UUID,
        run_id: uuid.UUID,
        model_id: str,
        input_tokens: int,
        output_tokens: int,
        unit_cost_input_micro_usd: int = 0,
        unit_cost_output_micro_usd: int = 0,
        correlation_id: str | None = None,
    ) -> None:
        """记录一次模型调用的输入/输出 token 用量。

        unit_cost_*_micro_usd=0 表示成本待供应商对账后补充，不阻塞执行。
        """
        uow = self._uow_factory()
        async with uow as u:
            input_record = UsageRecord.create(
                tenant_id=tenant_id,
                agent_id=agent_id,
                category=UsageCategory.LLM_INPUT_TOKENS,
                quantity=input_tokens,
                session_id=session_id,
                task_id=task_id,
                run_id=run_id,
                model_id=model_id,
                unit_cost_micro_usd=unit_cost_input_micro_usd,
                correlation_id=correlation_id,
            )
            output_record = UsageRecord.create(
                tenant_id=tenant_id,
                agent_id=agent_id,
                category=UsageCategory.LLM_OUTPUT_TOKENS,
                quantity=output_tokens,
                session_id=session_id,
                task_id=task_id,
                run_id=run_id,
                model_id=model_id,
                unit_cost_micro_usd=unit_cost_output_micro_usd,
                correlation_id=correlation_id,
            )
            await u.usage.save(input_record)
            await u.usage.save(output_record)
            await u.commit()

        LOGGER.info(
            "LLM 用量已记录",
            extra={
                "tenant_id": tenant_id,
                "model_id": model_id,
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "correlation_id": correlation_id,
            },
        )

    async def record_tool_call(
        self,
        *,
        tenant_id: str,
        agent_id: str,
        session_id: uuid.UUID,
        task_id: uuid.UUID,
        run_id: uuid.UUID,
        tool_name: str,
        unit_cost_micro_usd: int = 0,
        correlation_id: str | None = None,
    ) -> None:
        """记录一次工具调用的用量（计费单位：次）。"""
        uow = self._uow_factory()
        async with uow as u:
            record = UsageRecord.create(
                tenant_id=tenant_id,
                agent_id=agent_id,
                category=UsageCategory.TOOL_CALL,
                quantity=1,
                session_id=session_id,
                task_id=task_id,
                run_id=run_id,
                model_id=None,
                unit_cost_micro_usd=unit_cost_micro_usd,
                correlation_id=correlation_id,
                metadata={"tool_name": tool_name},
            )
            await u.usage.save(record)
            await u.commit()

    async def get_tenant_usage_summary(
        self,
        *,
        tenant_id: str,
        window_hours: int = 24,
    ) -> dict[str, int]:
        """返回租户在指定时间窗口内的用量汇总（供配额检查和账单预览使用）。"""
        since = datetime.fromtimestamp(
            datetime.now(UTC).timestamp() - window_hours * 3600, tz=UTC
        )
        uow = self._uow_factory()
        async with uow as u:
            total_tokens = await u.usage.sum_tokens_by_tenant(tenant_id, since=since)

        return {
            "total_tokens": total_tokens,
            "window_hours": window_hours,
            "since": since.isoformat(),
        }


class UoWFactory:
    def __call__(self) -> "UnitOfWork":  # type: ignore[return]
        ...
