"""Tool Registry 应用服务：管理 Tool 的完整生命周期。

规则：
- 只依赖 domain 层实体、UnitOfWork Port 和 stdlib。
- 路由层统一通过此服务操作，禁止直接访问 Repository。
- 已 ACTIVE 状态的 Tool 在运行中的 AgentRevision 不被隐式升级。
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any

from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.tool import RiskLevel, Tool, ToolSchema, ToolStatus, ToolStatusError

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork


class ToolRegistryService:
    """Tool Registry 的应用服务。

    步骤八仅实现 Tool 生命周期管理；Tool 持久化 Port 在步骤八集成时完善。
    当前版本使用内存字典作为临时存储，待步骤八集成数据库后替换。
    """

    def __init__(self) -> None:
        # 临时内存存储；步骤八集成数据库时替换为 UnitOfWork.tools
        self._tools: dict[uuid.UUID, Tool] = {}

    def register_tool(
        self,
        *,
        tenant_id: str,
        name: str,
        display_name: str,
        description: str,
        version: str,
        risk_level: RiskLevel,
        input_schema: dict[str, Any],
        output_schema: dict[str, Any],
        runtime_endpoint: str,
        metadata: dict[str, Any] | None = None,
    ) -> Tool:
        """注册新 Tool，初始状态为 DRAFT。

        同租户内 name+version 组合冲突时抛出 ConflictError。
        """
        # 检查 name+version 冲突
        for existing in self._tools.values():
            if (
                existing.tenant_id == tenant_id
                and existing.name == name
                and existing.version == version
            ):
                raise ConflictError(
                    f"租户 {tenant_id!r} 下已存在 Tool {name!r} v{version}"
                )

        schema = ToolSchema(
            input_schema=input_schema,
            output_schema=output_schema,
            version=version,
        )
        tool = Tool.create(
            tenant_id=tenant_id,
            name=name,
            display_name=display_name,
            description=description,
            version=version,
            risk_level=risk_level,
            schema=schema,
            runtime_endpoint=runtime_endpoint,
            metadata=metadata,
        )
        self._tools[tool.id] = tool
        return tool

    def publish_tool(self, *, tenant_id: str, tool_id: uuid.UUID) -> Tool:
        """发布 Tool（DRAFT → ACTIVE）。"""
        tool = self._get_or_raise(tool_id, tenant_id)
        try:
            published = tool.publish()
        except ToolStatusError as exc:
            raise ConflictError(str(exc)) from exc
        self._tools[tool_id] = published
        return published

    def disable_tool(self, *, tenant_id: str, tool_id: uuid.UUID) -> Tool:
        """禁用 Tool（任何状态 → DISABLED）。"""
        tool = self._get_or_raise(tool_id, tenant_id)
        try:
            disabled = tool.disable()
        except ToolStatusError as exc:
            raise ConflictError(str(exc)) from exc
        self._tools[tool_id] = disabled
        return disabled

    def get_tool(self, *, tenant_id: str, tool_id: uuid.UUID) -> Tool:
        """查询 Tool；不存在或不属于当前租户时抛出 NotFoundError。"""
        return self._get_or_raise(tool_id, tenant_id)

    def get_callable_tool(self, *, tenant_id: str, name: str) -> Tool:
        """按名称查找 ACTIVE 状态的最新版本 Tool；不存在时抛出 NotFoundError。

        运行时调用工具前使用此方法校验工具可用性。
        """
        candidates = [
            t
            for t in self._tools.values()
            if t.tenant_id in (tenant_id, "__platform__")
            and t.name == name
            and t.is_callable
        ]
        if not candidates:
            raise NotFoundError("Tool", f"{name}（tenant={tenant_id}）")
        # 返回版本号最大的 ACTIVE Tool（简单字符串比较，正式版应用语义版本比较）
        return max(candidates, key=lambda t: t.version)

    def list_tools(self, *, tenant_id: str, status: ToolStatus | None = None) -> list[Tool]:
        """列出租户下所有 Tool，可按状态过滤。"""
        return [
            t
            for t in self._tools.values()
            if t.tenant_id in (tenant_id, "__platform__")
            and (status is None or t.status == status)
        ]

    def _get_or_raise(self, tool_id: uuid.UUID, tenant_id: str) -> Tool:
        tool = self._tools.get(tool_id)
        if tool is None or tool.tenant_id not in (tenant_id, "__platform__"):
            raise NotFoundError("Tool", str(tool_id))
        return tool
