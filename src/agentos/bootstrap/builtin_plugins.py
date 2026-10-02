"""内置插件启动脚本：基座部署时自动预装文档读取、文本处理等内置插件。

内置插件规则：
- tenant_id = '__platform__'，对所有租户可见
- 状态直接为 INSTALLED，工具自动进入 tool_registry
- runtime_endpoint = 'inprocess://document' 等，走 InProcessToolExecutor
- 不可通过管理平台卸载（卸载接口对 __platform__ 租户拒绝）

使用方式：在 api_factory.py lifespan 里调用 bootstrap_builtin_plugins(uow_factory)
"""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from agentos.domain.plugin import Plugin, PluginManifest, PluginStatus
from agentos.domain.tool import RiskLevel, Tool, ToolSchema, ToolStatus
from agentos.infrastructure.tools.builtin_tools import register_all_builtin_tools

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

# 内置插件定义（tool input_schema 已内联）
_BUILTIN_PLUGINS = [
    {
        "name": "com.chatmov.builtin.document",
        "display_name": "文档处理插件",
        "version": "1.0.0",
        "description": "内置文档读取和处理工具，支持 PDF、Word、TXT、Markdown 等格式",
        "entry_endpoint": "inprocess://document",
        "tools": [
            {
                "name": "document.read_text",
                "description": "读取文档文本内容（支持 PDF、DOCX、TXT、Markdown）",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "content_base64": {"type": "string", "description": "文档内容 base64 编码"},
                        "file_type": {"type": "string", "enum": ["pdf", "docx", "txt", "md"]},
                        "max_chars": {"type": "integer", "description": "最大返回字符数，默认 10000"},
                    },
                    "required": ["content_base64", "file_type"],
                },
            },
            {
                "name": "document.chunk_text",
                "description": "将文本按固定长度切片（含重叠窗口）",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "text": {"type": "string"},
                        "chunk_size": {"type": "integer", "description": "每块最大字符数，默认 500"},
                        "overlap": {"type": "integer", "description": "相邻块重叠字符数，默认 50"},
                    },
                    "required": ["text"],
                },
            },
            {
                "name": "document.extract_json",
                "description": "从文本中提取第一个 JSON 对象或数组",
                "input_schema": {
                    "type": "object",
                    "properties": {"text": {"type": "string"}},
                    "required": ["text"],
                },
            },
        ],
    },
    {
        "name": "com.chatmov.builtin.text",
        "display_name": "文本处理插件",
        "version": "1.0.0",
        "description": "内置文本工具：截断、JSON 格式化、Markdown 转纯文本",
        "entry_endpoint": "inprocess://text",
        "tools": [
            {
                "name": "text.truncate",
                "description": "截断文本到指定长度，在句子边界处截断",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "text": {"type": "string"},
                        "max_chars": {"type": "integer"},
                    },
                    "required": ["text", "max_chars"],
                },
            },
            {
                "name": "text.format_json",
                "description": "格式化 JSON 字符串（美化输出）",
                "input_schema": {
                    "type": "object",
                    "properties": {"json_str": {"type": "string"}},
                    "required": ["json_str"],
                },
            },
            {
                "name": "text.markdown_to_text",
                "description": "将 Markdown 转换为纯文本（去除格式符号）",
                "input_schema": {
                    "type": "object",
                    "properties": {"markdown": {"type": "string"}},
                    "required": ["markdown"],
                },
            },
        ],
    },
    {
        "name": "com.chatmov.builtin.system",
        "display_name": "系统工具插件",
        "version": "1.0.0",
        "description": "内置系统工具：时间、UUID 生成、Base64 编解码",
        "entry_endpoint": "inprocess://system",
        "tools": [
            {
                "name": "system.current_time",
                "description": "获取当前 UTC 时间（ISO 8601 格式）",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "timezone": {"type": "string", "description": "时区，如 Asia/Shanghai，默认 UTC"},
                    },
                },
            },
            {
                "name": "system.generate_uuid",
                "description": "生成一个新的 UUID v4",
                "input_schema": {"type": "object", "properties": {}},
            },
            {
                "name": "system.base64_encode",
                "description": "将 UTF-8 文本编码为 base64",
                "input_schema": {
                    "type": "object",
                    "properties": {"text": {"type": "string"}},
                    "required": ["text"],
                },
            },
            {
                "name": "system.base64_decode",
                "description": "将 base64 解码为 UTF-8 文本",
                "input_schema": {
                    "type": "object",
                    "properties": {"encoded": {"type": "string"}},
                    "required": ["encoded"],
                },
            },
        ],
    },
]


async def bootstrap_builtin_plugins(uow_factory: Callable[[], "UnitOfWork"]) -> None:
    """基座启动时自动预装内置插件（幂等，已安装时跳过）。

    通过 uow_factory 注入，不直接依赖基础设施实现，符合 Application 层边界规范。
    """
    # 先注册所有内置工具函数到 InProcessToolExecutor（幂等）
    register_all_builtin_tools()

    uow = uow_factory()
    async with uow as u:
        for plugin_def in _BUILTIN_PLUGINS:
            await _ensure_plugin_installed(u, plugin_def)
        await u.commit()

    LOGGER.info("内置插件预装完成，共 %d 个", len(_BUILTIN_PLUGINS))


async def _ensure_plugin_installed(uow: "UnitOfWork", plugin_def: dict) -> None:
    """确保单个内置插件已安装（幂等：已安装时跳过）。"""
    name = plugin_def["name"]
    version = plugin_def["version"]

    existing = await uow.plugins.get_by_name_version(name, version, "__platform__")
    if existing is not None and existing.status == PluginStatus.INSTALLED:
        return  # 已安装，跳过

    tool_names = [t["name"] for t in plugin_def["tools"]]
    manifest_data = json.dumps(
        {
            "name": name,
            "version": version,
            "tools": tool_names,
            "entry_endpoint": plugin_def["entry_endpoint"],
        },
        sort_keys=True,
    ).encode()
    manifest_hash = hashlib.sha256(manifest_data).hexdigest()

    manifest = PluginManifest(
        name=name,
        display_name=plugin_def["display_name"],
        version=version,
        description=plugin_def["description"],
        tools=tool_names,
        required_scopes=[],
        entry_endpoint=plugin_def["entry_endpoint"],
        manifest_hash=manifest_hash,
    )

    now = datetime.now(UTC)
    plugin_id = existing.id if existing is not None else uuid.uuid4()
    plugin = Plugin(
        id=plugin_id,
        tenant_id="__platform__",
        manifest=manifest,
        status=PluginStatus.INSTALLED,
        signed_by="__builtin__",
        metadata={"builtin": True},
        created_at=now,
        updated_at=now,
    )
    await uow.plugins.save(plugin)

    # 将 manifest 里每个工具写入 tool_registry（已存在且 ACTIVE 时跳过）
    for tool_def in plugin_def["tools"]:
        existing_tool = await uow.tools.get_by_name(tool_def["name"], "__platform__")
        if existing_tool is not None and existing_tool.status == ToolStatus.ACTIVE:
            continue
        schema = ToolSchema(
            input_schema=tool_def.get("input_schema", {}),
            output_schema={},
            version=version,
        )
        tool = Tool(
            id=uuid.uuid4(),
            tenant_id="__platform__",
            name=tool_def["name"],
            display_name=tool_def["name"],
            description=tool_def["description"],
            version=version,
            status=ToolStatus.ACTIVE,
            risk_level=RiskLevel.LOW,
            schema=schema,
            runtime_endpoint=plugin_def["entry_endpoint"],
            metadata={"builtin": True},
            created_at=now,
            updated_at=now,
        )
        await uow.tools.save(tool)

    LOGGER.info("内置插件已安装：%s v%s，工具数量：%d", name, version, len(tool_names))


LOGGER = logging.getLogger(__name__)

# 内置插件定义
_BUILTIN_PLUGINS = [
    {
        "name": "com.chatmov.builtin.document",
        "display_name": "文档处理插件",
        "version": "1.0.0",
        "description": "内置文档读取和处理工具，支持 PDF、Word、Excel、Markdown 等格式",
        "entry_endpoint": "inprocess://document",
        "tools": [
            {
                "name": "document.read_text",
                "description": "读取文档文本内容（支持 PDF、DOCX、TXT、Markdown）",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "content_base64": {"type": "string", "description": "文档内容 base64 编码"},
                        "file_type": {"type": "string", "enum": ["pdf", "docx", "txt", "md"], "description": "文件类型"},
                        "max_chars": {"type": "integer", "description": "最大返回字符数，默认 10000"},
                    },
                    "required": ["content_base64", "file_type"],
                },
            },
            {
                "name": "document.chunk_text",
                "description": "将文本按段落或固定长度切片",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "text": {"type": "string"},
                        "chunk_size": {"type": "integer", "description": "每块最大字符数，默认 500"},
                        "overlap": {"type": "integer", "description": "相邻块重叠字符数，默认 50"},
                    },
                    "required": ["text"],
                },
            },
            {
                "name": "document.extract_json",
                "description": "从文本中提取 JSON 结构（正则模式匹配）",
                "input_schema": {
                    "type": "object",
                    "properties": {"text": {"type": "string"}},
                    "required": ["text"],
                },
            },
        ],
    },
    {
        "name": "com.chatmov.builtin.text",
        "display_name": "文本处理插件",
        "version": "1.0.0",
        "description": "内置文本处理工具，包含格式转换、截断、模板渲染等",
        "entry_endpoint": "inprocess://text",
        "tools": [
            {
                "name": "text.truncate",
                "description": "截断文本到指定长度，保留完整句子",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "text": {"type": "string"},
                        "max_chars": {"type": "integer"},
                    },
                    "required": ["text", "max_chars"],
                },
            },
            {
                "name": "text.format_json",
                "description": "格式化 JSON 字符串（美化输出）",
                "input_schema": {
                    "type": "object",
                    "properties": {"json_str": {"type": "string"}},
                    "required": ["json_str"],
                },
            },
            {
                "name": "text.markdown_to_text",
                "description": "将 Markdown 转换为纯文本（去除格式符号）",
                "input_schema": {
                    "type": "object",
                    "properties": {"markdown": {"type": "string"}},
                    "required": ["markdown"],
                },
            },
        ],
    },
    {
        "name": "com.chatmov.builtin.system",
        "display_name": "系统工具插件",
        "version": "1.0.0",
        "description": "内置系统工具，包含时间获取、UUID 生成、编解码等",
        "entry_endpoint": "inprocess://system",
        "tools": [
            {
                "name": "system.current_time",
                "description": "获取当前 UTC 时间",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "timezone": {"type": "string", "description": "时区，如 Asia/Shanghai，默认 UTC"},
                    },
                },
            },
            {
                "name": "system.generate_uuid",
                "description": "生成一个新的 UUID v4",
                "input_schema": {"type": "object", "properties": {}},
            },
            {
                "name": "system.base64_encode",
                "description": "将文本编码为 base64",
                "input_schema": {
                    "type": "object",
                    "properties": {"text": {"type": "string"}},
                    "required": ["text"],
                },
            },
            {
                "name": "system.base64_decode",
                "description": "将 base64 解码为文本",
                "input_schema": {
                    "type": "object",
                    "properties": {"encoded": {"type": "string"}},
                    "required": ["encoded"],
                },
            },
        ],
    },
]
