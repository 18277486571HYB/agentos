"""Skill 的 Session 配置校验：写入时校验 skill_names 全部可加载。

与 ``assert_tools_allowed`` 同构：在调用方已有的事务内判定，避免为一次
校验再开事务、产生判定与写入之间的竞态。

判定口径：
- Skill 存在（本租户或平台 ``__platform__``，由仓储 SQL 与 RLS 共同保证）；
- 状态为 ACTIVE（draft/pending_review/disabled 一律拒绝）；
- 重名多版本取任意 ACTIVE 行即视为可用（加载时取最新 ACTIVE，与
  ``DbSkillContentStore.load_instructions_by_name`` 同一规则）。

Skill 不是权限凭证：配置校验只保证「可加载」，工具执行权限仍由
tool_names + AuthorizedToolExecutor 决定。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from agentos.domain.errors import ForbiddenError
from agentos.domain.skill import SkillStatus

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork


async def assert_skills_available(
    uow: UnitOfWork,
    *,
    tenant_id: str,
    skill_names: list[str],
) -> None:
    """校验 skill_names 全部可加载；任一不可用即整体拒绝（403）。

    独立成函数与 ``assert_tools_allowed`` 同一理由：Session 写入方已持有
    UoW 与事务，判定必须发生在同一事务内。
    """
    wanted = list(dict.fromkeys(skill_names))
    if not wanted:
        return
    found = await uow.skills.list_by_tenant(tenant_id, names=wanted)
    active_names = {s.name for s in found if s.status is SkillStatus.ACTIVE}
    denied = tuple(name for name in wanted if name not in active_names)
    if denied:
        raise ForbiddenError(
            "以下 Skill 不存在或未启用：「" + "、".join(denied) + "」，请确认 Skill 已安装并启用",
            denials=denied,
            source="skill_availability",
        )
