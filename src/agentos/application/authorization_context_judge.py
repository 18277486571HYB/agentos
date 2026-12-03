"""授权上下文判定：Run 级 Context 与进程缓存共用的交集逻辑。

``grant_authorized_names.sql`` 与这里的 Python 判定是同一语义的两个载体：

    可用 = (工具未限部门 ∨ 数据范围不限 ∨ 部门有交集)
           ∧ (工具未限角色 ∨ 角色有交集)

工具侧的「ACTIVE ∧ 未被租户下线」不在这些函数里：它由查库的
``tools.get_by_name`` / ``tools.list_by_names`` 负责（那条 SQL 的 WHERE 已
包含，返回 None 即不可用）。用户侧结论一律来自 ``AuthorizationContext``
或进程缓存，绝不在执行路径上现查授权表。

判定函数返回列表而不是布尔：注入闸要的是「可用子集」，执行闸复用时
判断单个名字是否在结果里，同一份逻辑两种用法。
"""

from __future__ import annotations

from collections.abc import Callable

from agentos.domain.authorization_snapshot import AuthorizationSnapshotSubject
from agentos.domain.tool_authorization import ToolScopePair


def subject_allows_tool(
    subject: AuthorizationSnapshotSubject,
    scopes: ToolScopePair,
) -> bool:
    """单个工具的范围闸：subject（角色原文 × 部门展开）与工具范围求交。

    与 SQL 的口径逐条对应：
    - 角色闸：工具配了角色就必须持有其一，没有 unrestricted 豁免；
    - 部门闸：工具未限定即放行；限定了则 unrestricted（数据范围 ALL）或
      可见部门有交集才放行。
    """
    if scopes.role_codes and not subject.has_any_role(scopes.role_codes):
        return False
    if (
        scopes.dept_ids
        and not subject.unrestricted
        and not (scopes.dept_ids & set(subject.dept_ids))
    ):
        return False
    return True


def filter_names_by_subject(
    subject: AuthorizationSnapshotSubject,
    names: list[str],
    *,
    scope_lookup: Callable[[str], ToolScopePair | None],
) -> list[str] | None:
    """按 subject 过滤工具名；任一工具的范围配置未知即返回 None（整单回退）。

    ``scope_lookup(name) -> ToolScopePair | None`` 由调用方注入（进程缓存
    或查库），本函数不关心数据来源。返回 None 而不是部分结果：判定必须
    整单要么全走已知数据，要么交给回库路径，混用会出现「一部分旧缓存、
    一部分新库」的错位。
    """
    allowed: list[str] = []
    for name in names:
        scopes = scope_lookup(name)
        if scopes is None:
            return None
        if subject_allows_tool(subject, scopes):
            allowed.append(name)
    return allowed
