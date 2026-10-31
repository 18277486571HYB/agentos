"""UsageRecord 领域实体：Token 用量与计费事实记录。

规则：只依赖 stdlib 和纯类型，禁止引入任何框架或基础设施依赖。
不变量：
  - UsageRecord 是 append-only 事实，一旦写入不可修改或删除。
  - 用量聚合（按租户/按 Agent/按时间窗口）由 Repository 查询层负责，不在领域实体中计算。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class UsageCategory(StrEnum):
    """用量类别，决定计费规则和配额检查维度。"""

    LLM_INPUT_TOKENS = "llm_input_tokens"  # 模型输入 token
    LLM_OUTPUT_TOKENS = "llm_output_tokens"  # 模型输出 token
    LLM_COST = "llm_cost"  # 一次模型调用的权威费用（微美元），quantity=1
    LLM_COST_UNRESOLVED = "llm_cost_unresolved"  # 对账窗口内未能取到权威费用：费用未知（终态）
    TOOL_CALL = "tool_call"  # 工具调用次数
    CAPABILITY_UNIT = "capability_unit"  # 能力单元（如图片生成张数）
    STORAGE_BYTES = "storage_bytes"  # 存储用量（字节）


@dataclass(frozen=True, slots=True)
class UsageRecord:
    """一条不可变的用量事实记录。

    每次模型调用、工具调用或存储写入后由业务层追加；
    不可在事后修改，合计通过聚合查询计算。

    correlation_id 用于关联同一次 ToolCall / ModelResponse 产生的多条记录。
    """

    id: uuid.UUID
    tenant_id: str
    agent_id: str  # 产生用量的 Agent slug 或 ID
    session_id: uuid.UUID | None
    task_id: uuid.UUID | None
    run_id: uuid.UUID | None
    category: UsageCategory
    quantity: int  # 用量数值（token 数、调用次数、字节数等），必须 >= 0
    model_id: str | None  # 产生用量的模型 ID；非模型用量时为 None
    unit_cost_micro_usd: int  # 单位成本（微美元），0 表示未计费；不含外部 API 密钥信息
    correlation_id: str | None
    metadata: dict[str, Any]
    occurred_at: datetime

    def __post_init__(self) -> None:
        if self.quantity < 0:
            raise ValueError(f"UsageRecord.quantity 不能为负数：{self.quantity}")
        if self.unit_cost_micro_usd < 0:
            raise ValueError(
                f"UsageRecord.unit_cost_micro_usd 不能为负数：{self.unit_cost_micro_usd}"
            )

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        agent_id: str,
        category: UsageCategory,
        quantity: int,
        session_id: uuid.UUID | None = None,
        task_id: uuid.UUID | None = None,
        run_id: uuid.UUID | None = None,
        model_id: str | None = None,
        unit_cost_micro_usd: int = 0,
        correlation_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> UsageRecord:
        """工厂方法：创建一条用量记录，occurred_at 由平台时钟设置。"""
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            agent_id=agent_id,
            session_id=session_id,
            task_id=task_id,
            run_id=run_id,
            category=category,
            quantity=quantity,
            model_id=model_id,
            unit_cost_micro_usd=unit_cost_micro_usd,
            correlation_id=correlation_id,
            metadata=metadata or {},
            occurred_at=datetime.now(UTC),
        )

    @property
    def total_cost_micro_usd(self) -> int:
        """本次记录的总成本（微美元）= quantity × unit_cost_micro_usd。"""
        return self.quantity * self.unit_cost_micro_usd


@dataclass(frozen=True, slots=True)
class CostReconciliationItem:
    """一次「已结算 token、尚未结算费用」的模型调用，供成本对账任务使用。

    correlation_id 为模型调用的计费事实键（形如 model:<run_id>:step:<n>）；
    request_id 是 New API 返回的 X-Oneapi-Request-Id，用于回查权威费用。
    """

    tenant_id: str
    agent_id: str
    session_id: uuid.UUID | None
    task_id: uuid.UUID | None
    run_id: uuid.UUID | None
    model_id: str | None
    correlation_id: str
    step_index: int | None
    input_tokens: int
    output_tokens: int
    total_tokens: int
    request_id: str | None


@dataclass(frozen=True, slots=True)
class UsageModelSummary:
    """某一模型在统计窗口内的用量与费用聚合。"""

    model_id: str
    input_tokens: int
    output_tokens: int
    cost_micro_usd: int
    unresolved_cost_records: int

    @property
    def total_tokens(self) -> int:
        return self.input_tokens + self.output_tokens


@dataclass(frozen=True, slots=True)
class ToolUsageSummary:
    """某一工具在统计窗口内的调用次数聚合。

    AgentOS 只提供次数事实，不判断业务侧怎么定价：

    - ``attempts``：实际执行尝试次数，每次执行产生一条 ``tool_call`` 记录；
    - ``logical_calls``：按模型给出的 ``tool_call.id`` 去重后的逻辑调用次数；
    - ``success`` / ``failed`` / ``unknown``：按最终判定状态拆分。

    重试或 Recovery 会让 ``attempts`` 大于 ``logical_calls``，业务侧按需要
    选择计费口径，AgentOS 不做选择。
    """

    tool_name: str
    attempts: int
    logical_calls: int
    success: int
    failed: int
    unknown: int


@dataclass(frozen=True, slots=True)
class UsageRecordPage:
    """按时间倒序的用量明细分页。"""

    items: tuple[UsageRecord, ...]
    total: int


@dataclass(frozen=True, slots=True)
class UsageSummary:
    """租户在统计窗口内的用量总账，供计量查询接口与内部查询使用。

    ``cost_micro_usd`` 只统计已由成本对账确认权威费用的调用；
    ``unresolved_cost_records`` 是窗口内仍未取到费用的调用数，提示金额可能偏低。
    """

    tenant_id: str
    since: datetime
    input_tokens: int
    output_tokens: int
    tool_calls: int
    cost_micro_usd: int
    cost_records: int
    unresolved_cost_records: int
    record_count: int
    model_count: int
    models: tuple[UsageModelSummary, ...] = ()
    until: datetime | None = None
    tools: tuple[ToolUsageSummary, ...] = ()

    @property
    def total_tokens(self) -> int:
        return self.input_tokens + self.output_tokens

    @property
    def cost_usd(self) -> float:
        return self.cost_micro_usd / 1_000_000
