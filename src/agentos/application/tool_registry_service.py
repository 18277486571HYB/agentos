"""Tool Registry 应用服务：工具清单的查询、上线与下线。

规则：
- 只依赖 domain 层实体、UnitOfWork Port 和 stdlib。
- 路由层统一通过此服务操作，禁止直接访问 Repository。
- 上下线是运维动作，只影响「之后能否被调用」：已开始的 Run 拿到的是本轮
  推理开始时加载的工具 schema，下一轮才反映新状态。

内置工具与插件的租户归属不同，下线因此走两条路径：

- **内置工具**的行属 ``__platform__``、被所有租户共享。租户下线不能改这行
  （单库部署会波及其它租户，启用 RLS 后租户也无权写），改为在
  ``tool_tenant_overrides`` 里记一条本租户覆盖；重新上线就删除该覆盖。
- **外部工具**的行本就属租户自己，直接改行状态即可；卸载插件时也是这条路径。
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from agentos.application.tool_authorization_service import filter_authorized_tool_entities
from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.tool import Tool, ToolOrigin, ToolStatus, ToolStatusError

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]


@dataclass(frozen=True, slots=True)
class ToolPage:
    """管理端工具列表的一页。"""

    items: list[Tool]
    total: int


class ToolRegistryService:
    """Tool Registry 的应用服务：清单查询与上线/下线。"""

    def __init__(self, *, uow_factory: UowFactory) -> None:
        self._uow_factory = uow_factory

    async def list_tools(
        self,
        *,
        tenant_id: str,
        origin: ToolOrigin | None = None,
        status: ToolStatus | None = None,
        query: str | None = None,
        plugin: str | None = None,
        limit: int = 50,
        offset: int = 0,
        authorized_only: bool = False,
        user_id: str | None = None,
        bypass_tool_scope: bool = False,
    ) -> ToolPage:
        """列出本租户可见的工具（含平台内置），支持按来源、状态、关键字、插件与当前用户权限过滤。"""
        async with self._uow_factory() as uow:
            if authorized_only and user_id:
                effective_status = status if status is not None else ToolStatus.ACTIVE
                all_items = list(
                    await uow.tools.list(
                        tenant_id,
                        origin=origin,
                        status=effective_status,
                        query=query,
                        plugin=plugin,
                        limit=500,
                        offset=0,
                    )
                )
                if bypass_tool_scope:
                    filtered = [t for t in all_items if t.is_callable]
                else:
                    filtered = await filter_authorized_tool_entities(
                        uow,
                        tenant_id=tenant_id,
                        user_id=user_id,
                        tools=all_items,
                    )
                return ToolPage(
                    items=filtered[offset : offset + limit],
                    total=len(filtered),
                )

            items = await uow.tools.list(
                tenant_id,
                origin=origin,
                status=status,
                query=query,
                plugin=plugin,
                limit=limit,
                offset=offset,
            )
            total = await uow.tools.count(
                tenant_id, origin=origin, status=status, query=query, plugin=plugin
            )
        return ToolPage(items=items, total=total)

    async def get_tool(self, *, tenant_id: str, tool_id: uuid.UUID) -> Tool:
        """按 ID 查询；不存在或不属于该租户时抛出 NotFoundError。"""
        async with self._uow_factory() as uow:
            tool = await uow.tools.get(tool_id, tenant_id)
        if tool is None:
            raise NotFoundError("Tool", str(tool_id))
        return tool

    async def disable_tool(self, *, tenant_id: str, tool_id: uuid.UUID) -> Tool:
        """下线工具：之后所有新调用被拒绝（已开始的 Run 不受影响）。"""
        return await self._transition(tenant_id=tenant_id, tool_id=tool_id, enable=False)

    async def enable_tool(self, *, tenant_id: str, tool_id: uuid.UUID) -> Tool:
        """重新上线工具：恢复可调用。"""
        return await self._transition(tenant_id=tenant_id, tool_id=tool_id, enable=True)

    async def _transition(self, *, tenant_id: str, tool_id: uuid.UUID, enable: bool) -> Tool:
        async with self._uow_factory() as uow:
            # 用原始行判断：被覆盖为 disabled 的平台工具行状态仍是 active，
            # 只看叠加后的状态会把「本租户已下线」误判成「本来就没上线」。
            raw = await uow.tools.get_raw(tool_id, tenant_id)
            if raw is None:
                raise NotFoundError("Tool", str(tool_id))
            overridden = await uow.tools.is_overridden(tool_id, tenant_id)

            if raw.tenant_id != tenant_id:
                # 共享的平台行：只动本租户的覆盖，绝不改行本身。
                if not enable:
                    if overridden or not raw.is_callable:
                        raise ConflictError(self._conflict_message(raw, enable))
                    await uow.tools.add_override(tool_id, tenant_id)
                else:
                    if not overridden:
                        raise ConflictError(self._conflict_message(raw, enable))
                    if not raw.is_callable:
                        raise ConflictError("该工具已被平台全局下线，租户无法单独恢复")
                    await uow.tools.remove_override(tool_id, tenant_id)
            else:
                # 本租户自己的行（插件工具）：直接改状态。
                if raw.origin == ToolOrigin.BUILTIN:
                    raise ConflictError("内置工具归属于平台，当前租户无法直接修改其状态")
                try:
                    await uow.tools.save(raw.enable() if enable else raw.disable())
                except ToolStatusError as exc:
                    raise ConflictError(str(exc)) from exc

            # 回读叠加后的视图，返回值与后续 GET 保持一致（同事务内可见）。
            updated = await uow.tools.get(tool_id, tenant_id)
            await uow.commit()
        if updated is None:
            raise NotFoundError("Tool", str(tool_id))
        return updated

    @staticmethod
    def _conflict_message(tool: Tool, enable: bool) -> str:
        if enable:
            return f"工具 {tool.name} 当前未被本租户下线，无需重新上线"
        return f"工具 {tool.name} 已处于下线状态"
