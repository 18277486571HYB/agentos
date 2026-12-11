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
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from agentos.application.permission_catalog import tool_permission_code
from agentos.domain.plugin import Plugin, PluginManifest, PluginStatus
from agentos.domain.tool import RiskLevel, Tool, ToolOrigin, ToolSchema, ToolStatus
from agentos.infrastructure.tools.admin_tools import ADMIN_TOOLS
from agentos.infrastructure.tools.builtin_tools import register_all_builtin_tools
from agentos.infrastructure.tools.history_tools import (
    HISTORY_CHAIN_TOOL,
    HISTORY_RETRIEVAL_TOOL,
    HISTORY_SEARCH_TOOL,
)
from agentos.infrastructure.tools.memory_tools import MEMORY_TOOLS
from agentos.infrastructure.tools.ops_tools import OPS_TOOLS
from agentos.infrastructure.tools.sandbox_tools import SANDBOX_TOOLS

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

# 内置插件定义（tool input_schema 已内联）
_BUILTIN_PLUGINS = [
    {
        "name": "com.chatmov.builtin.history",
        "display_name": "历史检索工具",
        "version": "1.0.0",
        "description": "在当前会话历史中检索与当前问题相关的参考事件",
        "entry_endpoint": "inprocess://history",
        "tools": [HISTORY_RETRIEVAL_TOOL, HISTORY_SEARCH_TOOL, HISTORY_CHAIN_TOOL],
    },
    {
        "name": "com.chatmov.builtin.memory",
        "display_name": "跨会话长期记忆",
        "version": "1.0.0",
        "description": "按租户与用户作用域跨会话保存、检索与管理长期偏好、约束和项目背景",
        "entry_endpoint": "inprocess://memory",
        "tools": MEMORY_TOOLS,
    },
    {
        "name": "com.chatmov.builtin.document",
        "display_name": "文档处理插件",
        "version": "1.0.0",
        "description": "内置文档读取和处理工具，支持 PDF、Word、TXT、Markdown 等格式",
        "entry_endpoint": "inprocess://document",
        "tools": [
            {
                "name": "document.read_attachment",
                "description": (
                    "读取本次会话已上传文档附件的内容。"
                    "参数 attachment_id 来自用户消息里的附件清单；"
                    "支持 docx / pdf / txt / md。分析文档内容前必须先调用本工具。"
                    "默认 mode=outline，只返回文档概况、章节目录和开头片段，"
                    "不会把全文塞进上下文；需要正文时用 mode=section 按标题读取，"
                    "或用 mode=range 按字符区间读取。"
                ),
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "attachment_id": {
                            "type": "string",
                            "description": "附件清单中给出的附件 ID（UUID）",
                        },
                        "mode": {
                            "type": "string",
                            "enum": ["outline", "section", "range", "full"],
                            "description": (
                                "读取方式，默认 outline："
                                "outline=概况+章节目录+开头片段；"
                                "section=按 heading 读取某一章；"
                                "range=按 offset/max_chars 读取片段；"
                                "full=全文（谨慎使用，长文档会占满上下文）"
                            ),
                        },
                        "heading": {
                            "type": "string",
                            "description": (
                                "mode=section 时的章节标题（可用目录中的标题或标题片段）"
                            ),
                        },
                        "offset": {
                            "type": "integer",
                            "description": "mode=range 时的起始字符偏移，默认 0",
                        },
                        "max_chars": {
                            "type": "integer",
                            "description": (
                                "本次返回的最大字符数；section 默认 6000，range 默认 4000"
                            ),
                        },
                    },
                    "required": ["attachment_id"],
                },
            },
            {
                "name": "document.read_text",
                "description": (
                    "读取文档文本内容（兼容入口，仅接受 attachment_id，"
                    "与 document.read_attachment 等价）"
                ),
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "attachment_id": {
                            "type": "string",
                            "description": "附件清单中给出的附件 ID（UUID）",
                        },
                        "mode": {
                            "type": "string",
                            "enum": ["outline", "section", "range", "full"],
                            "description": "读取方式，默认 outline",
                        },
                        "heading": {
                            "type": "string",
                            "description": "mode=section 时的章节标题",
                        },
                        "offset": {
                            "type": "integer",
                            "description": "mode=range 时的起始字符偏移",
                        },
                        "max_chars": {
                            "type": "integer",
                            "description": "最大返回字符数",
                        },
                    },
                    "required": ["attachment_id"],
                },
            },
            {
                "name": "document.chunk_text",
                "description": "将文本按固定长度切片（含重叠窗口）",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "text": {"type": "string"},
                        "chunk_size": {
                            "type": "integer",
                            "description": "每块最大字符数，默认 500",
                        },
                        "overlap": {
                            "type": "integer",
                            "description": "相邻块重叠字符数，默认 50",
                        },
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
            {
                "name": "document.write_text",
                "description": (
                    "把你生成的文本保存为文件，用户可在会话中点击预览或下载。"
                    "支持 .md（推荐，适合报告/文档）、.txt、.json、.csv、.html。"
                    "当用户要求「生成/导出/保存一份文档」时使用，而不是把长文直接写在回复里。"
                    "正文超过约 3000 字符时改用 document.write_start / write_append / "
                    "write_finalize 分段写入，避免单次工具参数过大。"
                ),
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "display_name": {
                            "type": "string",
                            "description": "文件展示名（含扩展名），如 季度报告.md",
                        },
                        "content": {
                            "type": "string",
                            "description": "完整文件内容（UTF-8 文本）",
                        },
                    },
                    "required": ["display_name", "content"],
                },
            },
            {
                "name": "document.write_start",
                "description": (
                    "开始一份长文档的分块写入，返回 draft_id。适合超过约 3000 字符的"
                    "报告/方案/交底书。可先带第一段内容；随后用 document.write_append "
                    "逐段追加，全部写完后用 document.write_finalize 生成文件。"
                ),
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "display_name": {
                            "type": "string",
                            "description": (
                                "文件展示名（含扩展名），如 项目方案.md / 报告.docx / 方案.pdf"
                            ),
                        },
                        "content": {
                            "type": "string",
                            "description": "第一段内容，可选；每段建议不超过 3000 字符",
                        },
                    },
                    "required": ["display_name"],
                },
            },
            {
                "name": "document.write_append",
                "description": (
                    "向 document.write_start 创建的草稿追加一段内容。"
                    "每段建议不超过约 3000 字符，分批写完再 finalize。"
                ),
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "draft_id": {
                            "type": "string",
                            "description": "document.write_start 返回的 draft_id",
                        },
                        "content": {"type": "string", "description": "本段内容"},
                    },
                    "required": ["draft_id", "content"],
                },
            },
            {
                "name": "document.write_finalize",
                "description": (
                    "结束分块写入并把累计内容生成正式文件，返回 artifact_id。"
                    "文件格式由 display_name 的扩展名决定（.md/.txt/.docx/.pdf 等）。"
                ),
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "draft_id": {
                            "type": "string",
                            "description": "document.write_start 返回的 draft_id",
                        },
                        "title": {
                            "type": "string",
                            "description": "文档大标题（可选，用于 .docx/.pdf 封面）",
                        },
                    },
                    "required": ["draft_id"],
                },
            },
            {
                "name": "document.write_docx",
                "description": (
                    "把内容保存为 Word 文档（.docx），用户可下载。"
                    "content 支持简化 Markdown（# 标题、- 列表、**加粗**、代码块），"
                    "会转换为 Word 标题/列表/段落样式。"
                    "正文超过约 3000 字符时改用 write_start / write_append / write_finalize。"
                ),
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "display_name": {
                            "type": "string",
                            "description": "文件展示名（含或不含 .docx），如 项目方案.docx",
                        },
                        "title": {
                            "type": "string",
                            "description": "文档大标题（可选，作为封面标题）",
                        },
                        "content": {"type": "string", "description": "文档正文，支持简化 Markdown"},
                    },
                    "required": ["display_name", "content"],
                },
            },
            {
                "name": "document.write_pdf",
                "description": (
                    "把内容保存为 PDF 文档（.pdf），用户可下载。"
                    "用户明确要求 PDF 格式时必须使用本工具，而不是写 HTML 或其他格式。"
                    "content 支持简化 Markdown（# 标题、- 列表、代码块），"
                    "会渲染为带中文字体的排版页面。"
                    "正文超过约 3000 字符时改用 write_start / write_append / write_finalize。"
                ),
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "display_name": {
                            "type": "string",
                            "description": "文件展示名（含或不含 .pdf），如 项目方案.pdf",
                        },
                        "title": {
                            "type": "string",
                            "description": "文档大标题（可选，居中显示在开头）",
                        },
                        "content": {"type": "string", "description": "文档正文，支持简化 Markdown"},
                    },
                    "required": ["display_name", "content"],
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
                        "timezone": {
                            "type": "string",
                            "description": "时区，如 Asia/Shanghai，默认 UTC",
                        },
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
    {
        "name": "com.chatmov.builtin.ops",
        "display_name": "可观测性排障插件",
        "version": "1.0.0",
        "description": "只读排障工具：查询当前租户的事件流、任务、会话与运行记录",
        "entry_endpoint": "inprocess://ops",
        "tools": OPS_TOOLS,
    },
    {
        "name": "com.chatmov.builtin.admin",
        "display_name": "管理域只读插件",
        "version": "1.0.0",
        "description": (
            "只读查询插件清单与工具清单：回答装了哪些插件、某插件包含哪些工具、"
            "某工具是否可用。不含上传、安装、卸载与上下线等写操作"
        ),
        "entry_endpoint": "inprocess://admin",
        "tools": ADMIN_TOOLS,
    },
    {
        "name": "com.chatmov.builtin.sandbox",
        "display_name": "企业加密沙箱",
        "version": "1.0.0",
        "description": (
            "在隔离加密工作区运行脚本与敏感附件脱敏分析，"
            "支持经 Egress Proxy 代理注密调用外部受限接口及任务结束 Crypto-Shredding"
        ),
        "entry_endpoint": "inprocess://sandbox",
        "tools": SANDBOX_TOOLS,
    },
]


async def bootstrap_builtin_plugins(uow_factory: Callable[[], UnitOfWork]) -> None:
    """基座启动时自动预装内置插件（幂等，已安装时跳过）。

    通过 uow_factory 注入，不直接依赖基础设施实现，符合 Application 层边界规范。
    """
    # 先注册所有内置工具函数到 InProcessToolExecutor（幂等）
    register_all_builtin_tools()

    # RLS 配合：内置插件行属 __platform__ 租户；启动预装必须在该作用域内
    # 执行，否则受 RLS 约束的应用角色会被 WITH CHECK 拒绝。
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    uow = uow_factory()
    with tenant_scope("__platform__"):
        async with uow as u:
            for plugin_def in _BUILTIN_PLUGINS:
                await _ensure_plugin_installed(u, plugin_def)
            await u.commit()

    LOGGER.info("内置插件预装完成，共 %d 个", len(_BUILTIN_PLUGINS))


async def _ensure_plugin_installed(uow: UnitOfWork, plugin_def: dict[str, Any]) -> None:
    """确保单个内置插件已安装（幂等：已安装时跳过）。"""
    name = plugin_def["name"]
    version = plugin_def["version"]

    existing = await uow.plugins.get_by_name_version(name, version, "__platform__")
    if existing is not None and existing.status == PluginStatus.INSTALLED:
        # 插件已安装；但工具 schema 可能在本版本更新（如新增 document.read_attachment），
        # 逐工具执行幂等 upsert，保证注册表与代码定义一致。
        await _ensure_tools_registered(uow, plugin_def, version)
        await _ensure_plugin_tools_declared(uow, existing, plugin_def)
        return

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
        required_permissions=[],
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

    await _ensure_tools_registered(uow, plugin_def, version)

    LOGGER.info("内置插件已安装：%s v%s，工具数量：%d", name, version, len(tool_names))


async def _ensure_plugin_tools_declared(
    uow: UnitOfWork, plugin: Plugin, plugin_def: dict[str, Any]
) -> None:
    """把代码里新增的工具补进已安装插件的 manifest 声明。

    历史缺陷：已安装分支只补注册表（_ensure_tools_registered），不更新插件行，
    于是新增工具存在于 tool_registry 却在 plugins.tools 里查不到，按插件下钻
    会漏掉它们。manifest_hash 按清单内容重算，与首次安装的算法保持一致。
    """
    declared = list(plugin.manifest.tools)
    tool_names = [t["name"] for t in plugin_def["tools"]]
    if declared == tool_names:
        return

    manifest_data = json.dumps(
        {
            "name": plugin_def["name"],
            "version": plugin_def["version"],
            "tools": tool_names,
            "entry_endpoint": plugin_def["entry_endpoint"],
        },
        sort_keys=True,
    ).encode()
    manifest = replace(
        plugin.manifest,
        tools=tool_names,
        manifest_hash=hashlib.sha256(manifest_data).hexdigest(),
    )
    await uow.plugins.save(replace(plugin, manifest=manifest, updated_at=datetime.now(UTC)))
    added = sorted(set(tool_names) - set(declared))
    LOGGER.info("内置插件工具声明已同步：%s，新增 %s", plugin_def["name"], added)


async def _ensure_tools_registered(
    uow: UnitOfWork, plugin_def: dict[str, Any], version: str
) -> None:
    """将插件内每个工具写入 tool_registry（幂等 upsert，schema 变化时更新）。

    用 ``get_any_by_name`` 而非 ``get_by_name``：后者只查 ACTIVE，租户下线某个
    内置工具后会被当成「不存在」而用新 ID 重建，下线决定被静默撤销。这里
    保留已有行的 ID 与状态，只同步 schema 与描述，上下线由租户决定。
    """
    now = datetime.now(UTC)
    for tool_def in plugin_def["tools"]:
        existing_tool = await uow.tools.get_any_by_name(tool_def["name"], "__platform__")
        if (
            existing_tool is not None
            and existing_tool.schema.input_schema == tool_def.get("input_schema", {})
            and existing_tool.description == tool_def["description"]
            and existing_tool.metadata.get("required_permissions")
            == [tool_permission_code(tool_def["name"])]
        ):
            continue
        schema = ToolSchema(
            input_schema=tool_def.get("input_schema", {}),
            output_schema={},
            version=version,
        )
        tool = Tool(
            id=existing_tool.id if existing_tool is not None else uuid.uuid4(),
            tenant_id="__platform__",
            name=tool_def["name"],
            display_name=tool_def["name"],
            description=tool_def["description"],
            version=version,
            # 保留租户的上下线决定；新工具默认上线。
            status=existing_tool.status if existing_tool is not None else ToolStatus.ACTIVE,
            risk_level=RiskLevel.LOW,
            schema=schema,
            runtime_endpoint=plugin_def["entry_endpoint"],
            metadata={
                "builtin": True,
                "required_permissions": [tool_permission_code(tool_def["name"])],
            },
            created_at=existing_tool.created_at if existing_tool is not None else now,
            updated_at=now,
            origin=ToolOrigin.BUILTIN,
        )
        await uow.tools.save(tool)
