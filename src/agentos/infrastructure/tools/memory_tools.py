"""内置跨会话长期记忆工具：让 Agent 按需跨会话记忆并召回用户偏好、约束与项目事实。

设计约束：
- 隔离与防伪造：tenant_id、user_id、session_id 全部来自受信任的 ToolInvocationContext，
  模型无法通过参数伪造租户或冒充其他用户读写记忆；
- Prefix Cache 友好：不向 System Prompt 自动拼装动态记忆，仅由模型按需调用，且
  ``memory.search`` 返回标记 ``"context_policy": "ephemeral"``（当轮可见，不污染后续基础上下文）；
- 存储一致：通过 ``tenant_scope(ctx.tenant_id)`` 路由至对应租户库并复用 MemoryApplicationService。
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from typing import Any

from agentos.application.memory_service import MemoryApplicationService
from agentos.domain.errors import AgentOSError
from agentos.domain.memory import MAX_MEMORY_CONTENT_CHARS, MemoryCategory, MemoryScope
from agentos.domain.ports import UnitOfWork
from agentos.infrastructure.postgres.tenant_context import tenant_scope
from agentos.infrastructure.tools.inprocess_executor import register_tool
from agentos.infrastructure.tools.tool_context import ToolInvocationContext

UowFactory = Callable[[], UnitOfWork]

_uow_factory: UowFactory | None = None


def set_uow_factory(factory: UowFactory | None) -> None:
    """由组装层（Worker _build_tool_executor）注入按租户路由的 UoW 工厂。"""
    global _uow_factory
    _uow_factory = factory


MEMORY_TOOLS: list[dict[str, Any]] = [
    {
        "name": "memory.search",
        "description": (
            "跨会话检索当前用户及本租户的长期记忆（用户偏好、固定规范、长期项目背景、已知约束）。\n\n"
            "仅当新会话或当前上下文缺少用户的长期偏好、历史约定、项目长期背景时调用；"
            "不要重复检索当前上下文已经包含的信息。检索结果仅在本轮任务内临时可见。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": (
                        "关键词（匹配正文、memory_key 与标签）；留空按重要度列出高优记忆"
                    ),
                },
                "scope": {
                    "type": "string",
                    "enum": ["user", "tenant"],
                    "description": (
                        "可选过滤：user=当前用户私有记忆，tenant=租户共享规范；不传则同时查两者"
                    ),
                },
                "category": {
                    "type": "string",
                    "enum": ["preference", "fact", "constraint", "project", "general"],
                    "description": "可选过滤记忆分类",
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 20,
                    "default": 8,
                    "description": "最多返回条数",
                },
            },
        },
    },
    {
        "name": "memory.save",
        "description": (
            "将需要跨会话长期保留的重要信息持久化到长期记忆（例如：用户明确表达的风格偏好、"
            "长期有效的业务规则、关键项目背景）。\n\n"
            "禁止保存一次性临时对话细节或密码/密钥。"
            "若同一主题需要覆盖更新，请传入稳定的 memory_key。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "content": {
                    "type": "string",
                    "description": f"简洁明确的记忆正文（不超过 {MAX_MEMORY_CONTENT_CHARS} 字符）",
                },
                "scope": {
                    "type": "string",
                    "enum": ["user", "tenant"],
                    "default": "user",
                    "description": "user=当前用户跨会话私有记忆，tenant=本租户共享规范",
                },
                "category": {
                    "type": "string",
                    "enum": ["preference", "fact", "constraint", "project", "general"],
                    "default": "general",
                    "description": "记忆分类",
                },
                "memory_key": {
                    "type": "string",
                    "description": (
                        "可选稳定键（如 reply_style、db_convention）；同键保存会幂等覆盖更新"
                    ),
                },
                "tags": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "可选关键词标签",
                },
                "importance": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 5,
                    "default": 3,
                    "description": "重要度 1~5（5 为最高）",
                },
            },
            "required": ["content"],
        },
    },
    {
        "name": "memory.delete",
        "description": (
            "删除当前用户不再需要的长期记忆（按 memory_id 或 memory_key 定位）。"
            "只允许删除当前用户自己作用域内的记忆，无法通过本工具删除租户共享规范或他人记忆。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "memory_id": {
                    "type": "string",
                    "description": "要删除的记忆 UUID（与 memory_key 二选一）",
                },
                "memory_key": {
                    "type": "string",
                    "description": "要删除的用户记忆稳定键（与 memory_id 二选一）",
                },
            },
        },
    },
]


def _require_factory() -> UowFactory:
    if _uow_factory is None:
        raise RuntimeError("长期记忆工具尚未初始化（缺少 UoW 工厂）")
    return _uow_factory


def _parse_optional_uuid(raw: str | None) -> uuid.UUID | None:
    if not raw or not str(raw).strip():
        return None
    try:
        return uuid.UUID(str(raw).strip())
    except ValueError:
        return None


@register_tool("memory.search")
async def memory_search(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """按租户/当前用户安全检索长期记忆，结果标为 ephemeral 以保护主对话缓存与上下文。"""
    try:
        svc = MemoryApplicationService(_require_factory())
        query = str(args.get("query") or "").strip()
        raw_scope = args.get("scope")
        raw_category = args.get("category")
        raw_limit = args.get("limit", 8)
        limit = (
            int(raw_limit) if isinstance(raw_limit, int) and not isinstance(raw_limit, bool) else 8
        )
        scope = MemoryScope(str(raw_scope)) if raw_scope else None
        category = MemoryCategory(str(raw_category)) if raw_category else None

        with tenant_scope(ctx.tenant_id):
            items = await svc.search_memories(
                tenant_id=ctx.tenant_id,
                user_id=ctx.user_id,
                scope=scope,
                category=category,
                query=query,
                limit=max(1, min(limit, 20)),
                record_access=True,
            )
        return json.dumps(
            {
                "context_policy": "ephemeral",
                "count": len(items),
                "memories": [
                    {
                        "id": str(item.id),
                        "scope": item.scope.value,
                        "category": item.category.value,
                        "memory_key": item.memory_key,
                        "content": item.content,
                        "tags": list(item.tags),
                        "importance": item.importance,
                        "updated_at": item.updated_at.isoformat(),
                    }
                    for item in items
                ],
            },
            ensure_ascii=False,
        )
    except (AgentOSError, ValueError, RuntimeError) as exc:
        return json.dumps({"context_policy": "ephemeral", "error": str(exc)}, ensure_ascii=False)


@register_tool("memory.save")
async def memory_save(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """保存或更新跨会话长期记忆，强制绑定受信任的 tenant_id 与 user_id。"""
    try:
        svc = MemoryApplicationService(_require_factory())
        scope = MemoryScope(str(args.get("scope") or MemoryScope.USER.value))
        user_id = str(ctx.user_id or "").strip()
        if scope is MemoryScope.USER and not user_id:
            return json.dumps(
                {"error": "当前调用缺少受信任的 user_id，无法写入用户级记忆"},
                ensure_ascii=False,
            )
        raw_tags = args.get("tags") or []
        tags = [str(tag) for tag in raw_tags] if isinstance(raw_tags, list) else []
        raw_importance = args.get("importance", 3)
        importance = (
            int(raw_importance)
            if isinstance(raw_importance, int) and not isinstance(raw_importance, bool)
            else 3
        )
        raw_key = args.get("memory_key")
        memory_key = str(raw_key) if raw_key is not None else None

        with tenant_scope(ctx.tenant_id):
            saved = await svc.save_memory(
                tenant_id=ctx.tenant_id,
                scope=scope,
                user_id=user_id if scope is MemoryScope.USER else "",
                category=str(args.get("category") or MemoryCategory.GENERAL.value),
                memory_key=memory_key,
                content=str(args.get("content") or ""),
                tags=tags,
                importance=importance,
                source_session_id=_parse_optional_uuid(ctx.session_id),
            )
        return json.dumps(
            {
                "saved": True,
                "memory": {
                    "id": str(saved.id),
                    "scope": saved.scope.value,
                    "category": saved.category.value,
                    "memory_key": saved.memory_key,
                    "importance": saved.importance,
                },
            },
            ensure_ascii=False,
        )
    except (AgentOSError, ValueError, RuntimeError) as exc:
        return json.dumps({"saved": False, "error": str(exc)}, ensure_ascii=False)


@register_tool("memory.delete")
async def memory_delete(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """删除当前用户的长期记忆；严格校验本人归属。"""
    try:
        svc = MemoryApplicationService(_require_factory())
        user_id = str(ctx.user_id or "").strip()
        if not user_id:
            return json.dumps(
                {"deleted": False, "error": "当前调用缺少受信任的 user_id，拒绝删除记忆"},
                ensure_ascii=False,
            )
        raw_id = args.get("memory_id")
        memory_id: uuid.UUID | None = None
        if raw_id is not None and str(raw_id).strip():
            try:
                memory_id = uuid.UUID(str(raw_id).strip())
            except ValueError:
                return json.dumps(
                    {"deleted": False, "error": "memory_id 格式非法"}, ensure_ascii=False
                )
        raw_key = args.get("memory_key")
        memory_key = str(raw_key).strip() if raw_key is not None and str(raw_key).strip() else None

        with tenant_scope(ctx.tenant_id):
            await svc.delete_memory(
                tenant_id=ctx.tenant_id,
                actor_user_id=user_id,
                memory_id=memory_id,
                memory_key=memory_key,
                scope=MemoryScope.USER,
                is_admin=False,
            )
        return json.dumps({"deleted": True}, ensure_ascii=False)
    except (AgentOSError, ValueError, RuntimeError) as exc:
        return json.dumps({"deleted": False, "error": str(exc)}, ensure_ascii=False)
