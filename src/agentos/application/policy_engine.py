"""PolicyEngine：工具调用前的准入检查。

规则：
- 只依赖 Domain 类型和 Port；不直接访问数据库。
- 默认拒绝（fail closed）：工具不可用、租户配额耗尽均拒绝。
- 审计决策链：每次 allow/deny 都记录到日志，包含 tenant_id、tool_name 和决策依据。
- 不持有任何全局可变状态；每次调用是独立的无状态决策。

**本引擎不做风险审批**。工具能否被调用只由可见范围与用户授权决定
（``visibility`` + ``os_tool_grants``，见 ``grant_authorized_names.sql``）；
``risk_level`` 只用于展示与后续可能接入的交互式确认，不构成准入条件。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from agentos.domain.tool import Tool

if TYPE_CHECKING:
    import uuid

LOGGER = logging.getLogger(__name__)


class PolicyDecision(StrEnum):
    ALLOW = "allow"
    DENY = "deny"


@dataclass(frozen=True, slots=True)
class PolicyResult:
    """PolicyEngine 的决策结果。"""

    decision: PolicyDecision
    reason: str  # 决策依据（面向内部日志，不直接暴露给用户）


class PolicyViolationError(Exception):
    """PolicyEngine 拒绝执行时抛出。"""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class PolicyEngine:
    """工具调用前的策略检查引擎。

    检查顺序（按优先级从高到低）：
    1. Tool 是否可调用（ACTIVE 状态）
    2. 租户配额是否充足

    每项检查失败均立即返回 DENY，不继续后续检查（fail fast）。
    """

    async def check(
        self,
        *,
        tool: Tool,
        tenant_id: str,
        run_id: uuid.UUID,
        current_quota: QuotaStatus,
    ) -> PolicyResult:
        """执行准入检查，返回决策结果。"""
        # 1. Tool 可用性
        if not tool.is_callable:
            result = PolicyResult(
                decision=PolicyDecision.DENY,
                reason=f"工具 {tool.name!r} 当前状态为 {tool.status}，不可调用",
            )
            self._audit(tenant_id, tool.name, result)
            return result

        # 2. 租户配额
        if current_quota.is_exceeded:
            result = PolicyResult(
                decision=PolicyDecision.DENY,
                reason=f"租户 {tenant_id!r} 配额已耗尽：{current_quota.exceeded_reason}",
            )
            self._audit(tenant_id, tool.name, result)
            return result

        # 3. 允许执行
        result = PolicyResult(
            decision=PolicyDecision.ALLOW,
            reason="策略检查通过",
        )
        self._audit(tenant_id, tool.name, result)
        return result

    def _audit(self, tenant_id: str, tool_name: str, result: PolicyResult) -> None:
        """记录策略决策审计日志。"""
        LOGGER.info(
            "PolicyEngine 决策",
            extra={
                "tenant_id": tenant_id,
                "tool_name": tool_name,
                "decision": result.decision,
                "reason": result.reason,
            },
        )


@dataclass(frozen=True, slots=True)
class QuotaStatus:
    """租户当前配额状态快照，由 QuotaService 计算后传入 PolicyEngine。"""

    tenant_id: str
    token_used: int
    token_limit: int
    tool_calls_used: int
    tool_calls_limit: int
    exceeded_reason: str = ""

    @property
    def is_exceeded(self) -> bool:
        if self.token_limit > 0 and self.token_used >= self.token_limit:
            return True
        if self.tool_calls_limit > 0 and self.tool_calls_used >= self.tool_calls_limit:
            return True
        return False
