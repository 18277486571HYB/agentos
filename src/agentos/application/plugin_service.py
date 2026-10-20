"""PluginService：插件上传、安装、卸载和内置插件管理。

流程（无审核模式）：
  1. 上传插件 manifest → 直接创建 Plugin（状态 ACTIVE，跳过 PENDING_REVIEW）
  2. 点击安装 → Plugin.install() → 状态 INSTALLED，把 manifest.tools 写入 tool_registry
  3. 卸载 → Plugin.uninstall() → 状态回到 ACTIVE，tool_registry 条目标记 DISABLED

规则：
- 只依赖 domain 实体和 UnitOfWork Port。
- 安装时自动把 manifest 里声明的每个工具写入 tool_registry，
  runtime_endpoint 来自 manifest.entry_endpoint。
- 内置插件 tenant_id = '__platform__'，基座启动时自动预装，不可卸载。
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.plugin import Plugin, PluginManifest, PluginStatus, PluginStatusError
from agentos.domain.tool import RiskLevel, Tool, ToolOrigin, ToolSchema, ToolStatus

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork


class PluginService:
    """插件生命周期管理：上传、安装、卸载、列表。"""

    def __init__(self, uow_factory: Callable[[], UnitOfWork]) -> None:
        self._uow_factory = uow_factory

    async def upload_plugin(
        self,
        *,
        tenant_id: str,
        manifest_name: str,
        display_name: str,
        version: str,
        description: str,
        tools: list[dict[str, Any]],
        required_scopes: list[str],
        entry_endpoint: str,
        metadata: dict[str, Any] | None = None,
    ) -> Plugin:
        """上传插件 manifest，直接进入 ACTIVE 状态（无审核流程）。

        tools 格式：[{"name", "description", "input_schema", "risk_level"}]。
        完整定义随 manifest 落库（``tool_definitions``），安装时才能还原出
        带参数 schema 的 Tool；只存工具名会让模型拿不到参数定义。
        """
        tool_definitions = [_normalize_tool_definition(item) for item in tools]
        # 计算 manifest_hash：包含完整工具定义，工具 schema 变更必须换版本
        manifest_data = json.dumps(
            {
                "name": manifest_name,
                "version": version,
                "tools": tool_definitions,
                "entry_endpoint": entry_endpoint,
            },
            sort_keys=True,
        ).encode()
        manifest_hash = hashlib.sha256(manifest_data).hexdigest()

        manifest = PluginManifest(
            name=manifest_name,
            display_name=display_name,
            version=version,
            description=description,
            tools=[item["name"] for item in tool_definitions],
            required_scopes=required_scopes,
            entry_endpoint=entry_endpoint,
            manifest_hash=manifest_hash,
            tool_definitions=tuple(tool_definitions),
        )

        # 直接 ACTIVE，跳过审核，使用专用工厂方法
        plugin = Plugin.create_active(
            tenant_id=tenant_id,
            manifest=manifest,
            metadata=metadata or {},
        )

        async with self._uow_factory() as uow:
            existing = await uow.plugins.get_by_name_version(
                manifest_name, version, tenant_id
            )
            if existing is not None:
                raise ConflictError(
                    f"插件 {manifest_name!r} v{version} 已存在"
                )
            await uow.plugins.save(plugin)
            await uow.commit()

        return plugin

    async def install_plugin(self, *, plugin_id: uuid.UUID, tenant_id: str) -> Plugin:
        """安装插件：ACTIVE → INSTALLED，将 manifest 里的工具写入 tool_registry。"""
        async with self._uow_factory() as uow:
            plugin = await uow.plugins.get(plugin_id, tenant_id)
            if plugin is None:
                raise NotFoundError("Plugin", str(plugin_id))

            try:
                installed = plugin.install()
            except PluginStatusError as exc:
                raise ConflictError(str(exc)) from exc

            await uow.plugins.save(installed)

            # 把 manifest 里的每个工具写入 tool_registry。
            # 重装同一版本时沿用已有行的 ID 与创建时间：直接 Tool.create 会生成
            # 新 UUID，与 UNIQUE(tenant_id, name, version) 冲突，导致重装必然失败。
            for tool_def in _parse_tools_from_manifest(installed):
                existing = await uow.tools.get_any_by_name(tool_def.name, plugin.tenant_id)
                if existing is not None:
                    tool_def = Tool(
                        id=existing.id,
                        tenant_id=tool_def.tenant_id,
                        name=tool_def.name,
                        display_name=tool_def.display_name,
                        description=tool_def.description,
                        version=tool_def.version,
                        status=ToolStatus.ACTIVE,
                        risk_level=tool_def.risk_level,
                        schema=tool_def.schema,
                        runtime_endpoint=tool_def.runtime_endpoint,
                        metadata=tool_def.metadata,
                        created_at=existing.created_at,
                        updated_at=tool_def.updated_at,
                        origin=ToolOrigin.EXTERNAL,
                    )
                await uow.tools.save(tool_def)

            await uow.commit()

        return installed

    async def uninstall_plugin(self, *, plugin_id: uuid.UUID, tenant_id: str) -> Plugin:
        """卸载插件：INSTALLED → ACTIVE，工具标记 DISABLED（下线，可重新安装恢复）。"""
        async with self._uow_factory() as uow:
            plugin = await uow.plugins.get(plugin_id, tenant_id)
            if plugin is None:
                raise NotFoundError("Plugin", str(plugin_id))
            if plugin.tenant_id == "__platform__":
                raise ConflictError("内置插件不可卸载")

            try:
                uninstalled = plugin.uninstall()
            except PluginStatusError as exc:
                raise ConflictError(str(exc)) from exc

            await uow.plugins.save(uninstalled)

            # 将该插件的工具标记为 DISABLED。用 get_any_by_name 定位任意状态，
            # 再按 metadata.plugin_id 确认归属，避免同名工具被误伤。
            for tool_name in plugin.manifest.tools:
                tool = await uow.tools.get_any_by_name(tool_name, tenant_id)
                if tool is None or tool.metadata.get("plugin_id") != str(plugin.id):
                    continue
                if tool.status != ToolStatus.DISABLED:
                    await uow.tools.save(tool.disable())

            await uow.commit()

        return uninstalled

    async def list_plugins(
        self,
        *,
        tenant_id: str,
        status: PluginStatus | None = None,
    ) -> list[Plugin]:
        """列出租户下的插件，包含平台内置插件。"""
        async with self._uow_factory() as uow:
            return await uow.plugins.list_by_tenant(tenant_id, status=status)

    async def get_plugin(self, *, plugin_id: uuid.UUID, tenant_id: str) -> Plugin:
        """查询单个插件。"""
        async with self._uow_factory() as uow:
            plugin = await uow.plugins.get(plugin_id, tenant_id)
        if plugin is None:
            raise NotFoundError("Plugin", str(plugin_id))
        return plugin


def _normalize_tool_definition(raw: dict[str, Any]) -> dict[str, Any]:
    """规范化上传的工具定义：只保留受支持字段，风险等级收敛到合法枚举。"""
    return {
        "name": str(raw["name"]),
        "description": str(raw.get("description") or ""),
        "input_schema": raw.get("input_schema") or {},
        "risk_level": _normalize_risk_level(raw.get("risk_level")),
    }


def _normalize_risk_level(raw: object) -> str:
    """未知风险等级回落 LOW；插件声明非法值时不应让整个上传失败。"""
    try:
        return RiskLevel(str(raw)).value
    except ValueError:
        return RiskLevel.LOW.value


def _parse_tools_from_manifest(plugin: Plugin) -> list[Tool]:
    """从 Plugin manifest 构建 Tool 实体列表，供写入 tool_registry。

    ``required_scopes`` 写进工具 metadata：执行期据此判定调用方是否具备
    插件声明的权限（见 RuntimeToolExecutor）。
    ``origin=EXTERNAL`` 标记工具来源，管理端据此区分内置工具与插件工具。
    ``plugin_id`` 写进 metadata：卸载时按插件精确定位工具，避免同名工具串扰。
    """
    definitions = {item["name"]: item for item in plugin.manifest.tool_definitions}
    tools = []
    for tool_name in plugin.manifest.tools:
        definition = definitions.get(tool_name, {})
        tool = Tool.create(
            tenant_id=plugin.tenant_id,
            name=tool_name,
            display_name=tool_name,
            description=str(definition.get("description") or f"由插件 {plugin.manifest.name} 提供"),
            version=plugin.manifest.version,
            risk_level=RiskLevel(_normalize_risk_level(definition.get("risk_level"))),
            schema=ToolSchema(
                input_schema=definition.get("input_schema") or {},
                output_schema={},
            ),
            runtime_endpoint=plugin.manifest.entry_endpoint,
            metadata={
                "required_scopes": list(plugin.manifest.required_scopes),
                "plugin_id": str(plugin.id),
                "plugin_name": plugin.manifest.name,
            },
            origin=ToolOrigin.EXTERNAL,
        )
        # 直接发布为 ACTIVE
        tools.append(tool.publish())
    return tools
