"""SessionApplicationService：Session 管理的应用服务。

规则：
- 只依赖 domain 层实体、domain/ports.py 中的 Port 和 stdlib。
- 业务状态变更必须通过 UnitOfWork 提交，保证原子性。
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any

from agentos.application.session_access_policy import resolve_viewer_scope
from agentos.application.skill_availability import resolve_session_skills
from agentos.application.tool_authorization_service import assert_tools_allowed
from agentos.domain.errors import ConflictError, ForbiddenError, NotFoundError
from agentos.domain.hooks import HookConfigError, parse_session_hooks
from agentos.domain.runtime_policy import RuntimePolicyError, parse_runtime_policy
from agentos.domain.session import Session, SessionConfigLockedError, SessionStatus
from agentos.domain.tool_authorization import SYSTEM_CODE

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork


class SessionApplicationService:
    """聚合 Session 用例的应用服务。"""

    def __init__(self, uow: UnitOfWork) -> None:
        self._uow = uow

    async def create_session(
        self,
        *,
        tenant_id: str,
        config: dict[str, Any],
        user_id: str,
        title: str = "",
        bypass_tool_scope: bool = False,
    ) -> Session:
        """创建 IDLE 状态的新通用 Agent Session。"""
        self._validate_config(config)
        async with self._uow as uow:
            # 与写入同事务：判定与落库之间不会出现授权被撤销的竞态。
            await self._validate_tools_for_session(
                uow,
                tenant_id=tenant_id,
                user_id=user_id,
                tool_names=list(config.get("tool_names") or []),
                bypass_tool_scope=bypass_tool_scope,
            )
            # skill_names 在同一事务内解析成版本锚定（name/version/
            # content_hash）：此后该会话按版本加载，管理员上传新版本不影响
            # 已锚定会话。config["skills"] 是执行口径，config["skill_names"]
            # 保留为展示口径。
            config = {
                **config,
                "skills": await resolve_session_skills(
                    uow,
                    tenant_id=tenant_id,
                    skill_names=list(config.get("skill_names") or []),
                ),
            }
            session = Session.create(
                tenant_id=tenant_id,
                config=config,
                user_id=user_id,
                title=title,
            )
            await uow.sessions.save(session)
            await uow.commit()
        return session

    @staticmethod
    async def _validate_tools_for_session(
        uow: UnitOfWork,
        *,
        tenant_id: str,
        user_id: str,
        tool_names: list[str],
        bypass_tool_scope: bool,
    ) -> None:
        """校验会话配置的工具列表。

        - 普通用户与租户令牌：严格按部门/角色范围执行 ``assert_tools_allowed``；
        - 平台管理员机器令牌（Console 调试通道）：不归属人类用户授权快照，跳过
          部门/角色范围限制，但仍校验工具在注册表中存在且处于可调用状态。
        """
        if not bypass_tool_scope:
            await assert_tools_allowed(
                uow,
                tenant_id=tenant_id,
                user_id=user_id,
                tool_names=tool_names,
            )
            return
        wanted = list(dict.fromkeys(tool_names))
        if not wanted:
            return
        found = await uow.tools.list_by_names(wanted, tenant_id)
        callable_names = {tool.name for tool in found if tool.is_callable}
        missing = tuple(name for name in wanted if name not in callable_names)
        if missing:
            raise ForbiddenError(
                "以下工具不存在或已停用：「" + "、".join(missing) + "」",
                denials=missing,
                source="tool_authorization",
            )

    @staticmethod
    def _validate_config(config: dict[str, Any]) -> None:
        model = config.get("model_config") or {}
        if not isinstance(model, dict) or not model.get("provider") or not model.get("model"):
            raise ConflictError("config.model_config 必须包含 provider 和 model")
        tools = config.get("tool_names", [])
        bad_tool = any(not isinstance(name, str) or not name for name in tools)
        if not isinstance(tools, list) or bad_tool:
            raise ConflictError("config.tool_names 必须是非空字符串列表")
        skills = config.get("skill_names", [])
        bad_skill = any(not isinstance(name, str) or not name for name in skills)
        if not isinstance(skills, list) or bad_skill:
            raise ConflictError("config.skill_names 必须是非空字符串列表")
        # 写入时就按 Worker 的解析规则校验一遍：非法窗口、比例或未知字段
        # 在这里返回明确的 409，而不是等任务跑起来才变成「执行异常」。
        try:
            parse_runtime_policy(config.get("runtime_policy"))
            parse_session_hooks(config.get("hooks"))
        except (RuntimePolicyError, HookConfigError) as exc:
            raise ConflictError(str(exc)) from exc

    async def get_session(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
    ) -> Session:
        """查询 Session；不存在或不属于当前租户时抛出 NotFoundError。"""
        async with self._uow as uow:
            session = await uow.sessions.get(session_id, tenant_id)
        if session is None:
            raise NotFoundError("Session", str(session_id))
        return session

    async def update_session_config(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        config: dict[str, Any],
        user_id: str,
        bypass_tool_scope: bool = False,
    ) -> Session:
        """更新 Session 的运行配置（指令/模型/工具/运行策略）。

        仅 IDLE 状态允许更新；典型用途是老会话补齐新上线的内置工具，
        历史消息上下文保持不变，模型在下一轮即可拿到工具。
        """
        self._validate_config(config)
        async with self._uow as uow:
            # 授权以操作者为准而不是会话创建者：变更配置的人必须自己有权使用这些工具。
            await self._validate_tools_for_session(
                uow,
                tenant_id=tenant_id,
                user_id=user_id,
                tool_names=list(config.get("tool_names") or []),
                bypass_tool_scope=bypass_tool_scope,
            )
            config = {
                **config,
                "skills": await resolve_session_skills(
                    uow,
                    tenant_id=tenant_id,
                    skill_names=list(config.get("skill_names") or []),
                ),
            }
            session = await uow.sessions.get(session_id, tenant_id)
            if session is None:
                raise NotFoundError("Session", str(session_id))
            try:
                updated = session.with_config(config)
            except SessionConfigLockedError as exc:
                raise ConflictError(str(exc)) from exc
            await uow.sessions.save(updated)
            await uow.commit()
        return updated

    async def list_sessions(
        self,
        *,
        tenant_id: str,
        user_id: str,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Session]:
        """分页列出当前账号可见的 Session，按 created_at 降序。

        可见范围取自 chat-auth 同步来的授权副本；副本里没有该账号时只返回本人创建的
        会话——绝不放宽成租户全量，否则同租户任意账号都能看到别人的会话。
        """
        async with self._uow as uow:
            scope = await resolve_viewer_scope(uow, tenant_id=tenant_id, user_id=user_id)
            return await uow.sessions.list_visible(
                tenant_id,
                scope,
                system_code=SYSTEM_CODE,
                limit=limit,
                offset=offset,
            )

    async def update_session_status(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        status: SessionStatus,
    ) -> Session:
        """变更 Session 状态；终态（ARCHIVED）保护在领域层完成。"""
        async with self._uow as uow:
            session = await uow.sessions.get(session_id, tenant_id)
            if session is None:
                raise NotFoundError("Session", str(session_id))
            updated = session.with_status(status)
            await uow.sessions.save(updated)
            await uow.commit()
        return updated
