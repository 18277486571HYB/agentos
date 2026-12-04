"""ToolApprovalGate：工具执行审批闸（human-in-the-loop）。

职责：按租户的审批策略（``agentos.approval.policy``）判定当前工具调用
是否需要人工批准；需要时创建/复用审批单并给出「挂起」结论；已被拒绝
或过期的调用给出「拒绝」结论。它不做任何执行——四种结论由调用方
（AuthorizedToolExecutor）转换为继续执行或抛出对应异常。

判定顺序：
1. policy=none → PASS（零查询，存量租户零影响）；
2. 风险低于阈值 → PASS；
3. 该 tool_call 已有审批单 → 按其状态裁决（APPROVED=PASS、PENDING=挂起、
   REJECTED/EXPIRED=拒绝）；
4. 该任务曾拒绝过同工具 → 拒绝（防骚扰：不重复弹审批单）；
5. 其余 → 创建 PENDING 审批单（fail-closed：无法创建时拒绝执行）。

一切失败路径（设置不可用、任务上下文缺失、审批单写入失败）都收敛为
「拒绝执行」——审批闸绝不能把不确定变成放行。
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING

from agentos.application.settings_registry import SettingsDefaults
from agentos.domain.approval import Approval
from agentos.domain.tool import RiskLevel, Tool

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]

# 审批单 prompt 里工具参数摘要的上限；防超长参数刷爆审批界面。
_PROMPT_MAX_CHARS = 2000

# 风险阈值映射：policy 值 → 需要审批的风险等级集合。
_HIGH_ONLY = frozenset({RiskLevel.HIGH, RiskLevel.CRITICAL})
_MEDIUM_UP = frozenset({RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL})
_POLICY_RISKS: dict[str, frozenset[RiskLevel]] = {
    "none": frozenset(),
    "high_only": _HIGH_ONLY,
    "medium_up": _MEDIUM_UP,
}


class ApprovalOutcomeKind(StrEnum):
    """审批闸的四种结论。"""

    PASS = "pass"  # 不需要审批（或已批准），继续执行
    RAISED = "raised"  # 新建了 PENDING 审批单，本次调用挂起
    WAITING_EXIST = "waiting_exist"  # 已有 PENDING 审批单（重入），挂起
    DENIED = "denied"  # 被拒绝/过期/重复询问，不得执行


@dataclass(frozen=True, slots=True)
class ApprovalOutcome:
    """审批闸裁决结果；kind 决定调用方行为，其余字段供事件与异常携带。"""

    kind: ApprovalOutcomeKind
    approval: Approval | None = None  # RAISED / WAITING_EXIST 时必填
    denial_kind: str = ""  # DENIED 时：rejected / expired / previously_denied


class ToolApprovalGate:
    """按租户策略裁决工具调用是否需要人工批准；审批单是挂起状态的唯一权威。"""

    def __init__(
        self,
        *,
        uow_factory: UowFactory,
        defaults: SettingsDefaults,
    ) -> None:
        self._uow_factory = uow_factory
        # 文件层默认；租户级 DB 设置由 resolve 在判定时读取，失败回落这里。
        self._defaults = defaults

    async def evaluate(
        self,
        tool: Tool,
        *,
        tenant_id: str,
        task_id: str | None,
        run_id: str,
        user_id: str,
        tool_call_id: str,
        operation_id: str,
        session_id: str | None,
        policy: str,
        timeout_seconds: int,
    ) -> ApprovalOutcome:
        """裁决一次工具调用。

        ``policy`` / ``timeout_seconds`` 由调用方从 SettingsSnapshot 解出
        （Loop 每次执行已解析租户设置，不必每闸重查）；本闸只负责把
        策略值映射为判定。
        """
        risks = _POLICY_RISKS.get(policy)
        if risks is None:
            # 未知策略值 fail-closed：按 high_only 收敛并告警，绝不当作 none。
            risks = _HIGH_ONLY
        if tool.risk_level not in risks:
            return ApprovalOutcome(kind=ApprovalOutcomeKind.PASS)

        # 没有任务上下文的调用无法定位审批单与恢复流程：拒绝而非放行。
        if not task_id:
            return ApprovalOutcome(kind=ApprovalOutcomeKind.DENIED, denial_kind="no_task_context")

        task_uuid = uuid.UUID(task_id)
        async with self._uow_factory() as uow:
            existing = await uow.approvals.select_by_tool_call(tenant_id, task_uuid, tool_call_id)
            if existing is not None:
                return self._judge_existing(existing)
            # 防重复询问：该任务已拒绝过同工具 → 直接拒绝，不再弹审批单。
            history = await uow.approvals.list_by_task(tenant_id, task_uuid)
            if any(
                a.status.value in ("rejected", "expired")
                and a.tool_call_id
                and (a.metadata or {}).get("tool_name") == tool.name
                for a in history
            ):
                return ApprovalOutcome(
                    kind=ApprovalOutcomeKind.DENIED, denial_kind="previously_denied"
                )

            approval = Approval.create(
                tenant_id=tenant_id,
                task_id=task_uuid,
                run_id=uuid.UUID(run_id) if run_id else uuid.uuid4(),
                step_id=None,
                prompt=self._build_prompt(tool),
                expires_at=datetime.now(UTC) + timedelta(seconds=timeout_seconds),
                metadata={
                    "tool_name": tool.name,
                    "risk_level": tool.risk_level.value,
                    "tool_call_id": tool_call_id,
                    "operation_id": operation_id,
                    "session_id": session_id or "",
                    "user_id": user_id,
                },
                tool_call_id=tool_call_id,
            )
            await uow.approvals.save(approval)
            await uow.commit()
        return ApprovalOutcome(kind=ApprovalOutcomeKind.RAISED, approval=approval)

    def _judge_existing(self, existing: Approval) -> ApprovalOutcome:
        """已有审批单时按状态裁决；REJECTED/EXPIRED 带上 denial_kind。"""
        status = existing.status.value
        if status == "approved":
            return ApprovalOutcome(kind=ApprovalOutcomeKind.PASS, approval=existing)
        if status == "pending":
            return ApprovalOutcome(kind=ApprovalOutcomeKind.WAITING_EXIST, approval=existing)
        denial_kind = "rejected" if status == "rejected" else "expired"
        return ApprovalOutcome(
            kind=ApprovalOutcomeKind.DENIED,
            approval=existing,
            denial_kind=denial_kind,
        )

    def _build_prompt(self, tool: Tool) -> str:
        """审批提示：工具名 + 风险等级；参数摘要放 metadata，prompt 只留要点。"""
        return (
            f"Agent 请求执行工具「{tool.name}」（风险等级 {tool.risk_level.value}）。\n"
            f"说明：{tool.description}\n"
            f"请确认是否允许执行；未处理将自动过期。"
        )


def truncate_arguments(args_json: str | None) -> str:
    """工具参数摘要；审批界面展示用，超长截断。"""
    if not args_json:
        return ""
    try:
        parsed = json.loads(args_json)
        text = json.dumps(parsed, ensure_ascii=False)
    except (ValueError, TypeError):
        text = args_json
    return text[:_PROMPT_MAX_CHARS]
