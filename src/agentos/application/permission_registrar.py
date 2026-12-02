"""AgentOS 权限目录注册服务。

把接口权限与工具权限幂等注册到 chat-auth。父级必须与子级同批次提交——
chat-auth 要求 ACTION 挂在 MODULE/PAGE 下，且父权限在提交时已存在。

接口权限清单来自路由声明（``collect_permission_codes``），与真实生效的
校验同源；工具权限清单来自 tool_registry。两者都在启动时对账一次。
"""

from __future__ import annotations

from collections.abc import Callable, Iterable

from agentos.application.permission_catalog import (
    PermissionDefinition,
    api_permission_definition,
    api_permission_definitions,
    tool_module_permission,
    tool_permission,
)
from agentos.application.ports.authorization_snapshot import PermissionCatalogRegistrar
from agentos.domain.ports import UnitOfWork
from agentos.domain.tool_authorization import SYSTEM_CODE


class PermissionRegistrar:
    def __init__(
        self, *, uow_factory: Callable[[], UnitOfWork], client: PermissionCatalogRegistrar
    ) -> None:
        self._uow_factory = uow_factory
        self._client = client

    async def register_builtin_permissions(self, api_permission_codes: Iterable[str]) -> int:
        """注册接口权限与内置工具权限，返回提交的权限条数。

        ``api_permission_codes`` 只用于启动自检（见 ``unknown_api_permissions``）：
        提交给 chat-auth 的是权限目录的全集，而不是路由扫描结果本身——父级
        必须先于子级存在，提交全集才能保证层级完整。
        """
        del api_permission_codes  # 自检在调用方完成，这里只负责注册全集
        uow = self._uow_factory()
        async with uow as active:
            tools = await active.tools.list("__platform__", origin=None, status=None, limit=1000)

        definitions: list[PermissionDefinition] = list(api_permission_definitions())
        definitions.append(tool_module_permission())
        definitions.extend(tool_permission(tool.name, tool.description) for tool in tools)
        registered: int = await self._client.register_permissions(_to_payload(definitions))
        return registered


def unknown_api_permissions(codes: Iterable[str]) -> list[str]:
    """返回路由声明了、但权限目录里没有定义的权限码（启动自检用）。"""
    return sorted(code for code in codes if api_permission_definition(code) is None)


def _to_payload(definitions: list[PermissionDefinition]) -> list[dict[str, str]]:
    payload: list[dict[str, str]] = []
    for item in definitions:
        entry = {
            "permissionCode": item.code,
            "permissionName": item.name,
            "groupName": item.group,
            "description": item.description,
            "moduleCode": SYSTEM_CODE,
            "moduleName": "AgentOS",
            "resourceType": item.resource_type,
        }
        if item.action:
            entry["action"] = item.action
        if item.parent_code:
            entry["parentPermissionCode"] = item.parent_code
        payload.append(entry)
    return payload
