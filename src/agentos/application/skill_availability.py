"""Skill 的 Session 配置校验与版本解析。

与 ``assert_tools_allowed`` 同构：在调用方已有的事务内判定，避免为一次
校验再开事务、产生判定与写入之间的竞态。

判定口径：
- Skill 存在（本租户或平台 ``__platform__``，由仓储 SQL 与 RLS 共同保证）；
- 状态为 ACTIVE（draft/pending_review/disabled 一律拒绝）；
- 同名多版本取「最新创建的 ACTIVE 行」为锚定版本，与
  ``DbSkillContentStore.load_instructions_by_name`` 同一规则。

锚定产物写入 Session config 的 ``skills`` 字段：``[{name, version,
content_hash}]``。此后该会话的 ``skills.load`` 按版本精确加载，管理员
上传新版本不影响已锚定会话——恢复与重放的确定性来源。

Skill 不是权限凭证：配置校验只保证「可加载」，工具执行权限仍由
tool_names + AuthorizedToolExecutor 决定。
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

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
    await resolve_session_skills(uow, tenant_id=tenant_id, skill_names=skill_names)


async def resolve_session_skills(
    uow: UnitOfWork,
    *,
    tenant_id: str,
    skill_names: list[str],
) -> list[dict[str, Any]]:
    """把 skill_names 解析成版本锚定列表；任一不可用即整体拒绝（403）。

    每项取该名称最新创建的 ACTIVE 行：``list_by_tenant`` 按创建时间倒序，
    每个名称首个 ACTIVE 即锚定对象。返回
    ``[{"name", "version", "content_hash"}]``，由 Session 写入方原样放进
    config["skills"]。
    """
    wanted = list(dict.fromkeys(skill_names))
    if not wanted:
        return []
    found = await uow.skills.list_by_tenant(tenant_id, names=wanted)
    anchored: dict[str, dict[str, Any]] = {}
    denied = set(wanted)
    for skill in found:
        if skill.name not in denied:
            continue
        if skill.status is not SkillStatus.ACTIVE:
            continue
        # 倒序遍历的首个 ACTIVE 即最新版本；此后同名不再覆盖。
        anchored[skill.name] = {
            "name": skill.name,
            "version": skill.version,
            "content_hash": skill.content_hash,
        }
        denied.discard(skill.name)
    if denied:
        listed = "、".join(sorted(denied))
        raise ForbiddenError(
            f"以下 Skill 不存在或未启用：「{listed}」，请确认 Skill 已安装并启用",
            denials=tuple(sorted(denied)),
            source="skill_availability",
        )
    # 保持请求顺序输出，与会话配置里 skill_names 的书写顺序一致。
    return [anchored[name] for name in wanted if name in anchored]
