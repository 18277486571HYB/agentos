"""跨会话长期记忆领域模型；纯标准库实现，不依赖基础设施与 Web 框架。"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from agentos.domain.errors import InvalidArgumentError

MAX_MEMORY_CONTENT_CHARS = 2000
MAX_MEMORY_KEY_CHARS = 128
MAX_MEMORY_TAGS = 16
MAX_MEMORY_TAG_CHARS = 48


class MemoryScope(StrEnum):
    """记忆可见范围。"""

    USER = "user"
    TENANT = "tenant"


class MemoryCategory(StrEnum):
    """记忆内容分类。"""

    PREFERENCE = "preference"
    FACT = "fact"
    CONSTRAINT = "constraint"
    PROJECT = "project"
    GENERAL = "general"


class MemoryStatus(StrEnum):
    """记忆生命周期状态。"""

    ACTIVE = "active"
    DELETED = "deleted"


@dataclass(frozen=True, slots=True)
class LongTermMemory:
    """租户或用户维度的跨会话长期记忆条目。"""

    id: uuid.UUID
    tenant_id: str
    scope: MemoryScope
    user_id: str
    category: MemoryCategory
    memory_key: str | None
    content: str
    tags: tuple[str, ...]
    importance: int
    source_session_id: uuid.UUID | None
    status: MemoryStatus
    created_at: datetime
    updated_at: datetime
    last_accessed_at: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        scope: MemoryScope | str,
        user_id: str = "",
        category: MemoryCategory | str = MemoryCategory.GENERAL,
        memory_key: str | None = None,
        content: str,
        tags: tuple[str, ...] | list[str] = (),
        importance: int = 3,
        source_session_id: uuid.UUID | None = None,
        now: datetime | None = None,
    ) -> LongTermMemory:
        """创建并通过领域约束校验的长期记忆条目。"""
        clean_tenant = tenant_id.strip()
        if not clean_tenant:
            raise InvalidArgumentError("tenant_id 不能为空", field="tenant_id")

        try:
            resolved_scope = scope if isinstance(scope, MemoryScope) else MemoryScope(str(scope))
        except ValueError as exc:
            raise InvalidArgumentError(f"非法记忆作用域：{scope}", field="scope") from exc

        try:
            resolved_category = (
                category if isinstance(category, MemoryCategory) else MemoryCategory(str(category))
            )
        except ValueError as exc:
            raise InvalidArgumentError(f"非法记忆分类：{category}", field="category") from exc

        clean_user = user_id.strip()
        if resolved_scope is MemoryScope.USER and not clean_user:
            raise InvalidArgumentError("用户级记忆必须指定 user_id", field="user_id")
        if resolved_scope is MemoryScope.TENANT:
            clean_user = ""

        clean_content = content.strip()
        if not clean_content:
            raise InvalidArgumentError("记忆正文 content 不能为空", field="content")
        if len(clean_content) > MAX_MEMORY_CONTENT_CHARS:
            raise InvalidArgumentError(
                f"记忆正文长度不能超过 {MAX_MEMORY_CONTENT_CHARS} 个字符",
                field="content",
            )

        clean_key: str | None = None
        if memory_key is not None:
            stripped_key = memory_key.strip()
            if stripped_key:
                if len(stripped_key) > MAX_MEMORY_KEY_CHARS:
                    raise InvalidArgumentError(
                        f"memory_key 长度不能超过 {MAX_MEMORY_KEY_CHARS} 个字符",
                        field="memory_key",
                    )
                clean_key = stripped_key

        if (
            isinstance(importance, bool)
            or not isinstance(importance, int)
            or not 1 <= importance <= 5
        ):
            raise InvalidArgumentError(
                "记忆重要度 importance 必须为 1 到 5 的整数", field="importance"
            )

        normalized_tags: list[str] = []
        seen_tags: set[str] = set()
        for raw_tag in tags:
            tag = str(raw_tag).strip()
            if not tag or tag in seen_tags:
                continue
            if len(tag) > MAX_MEMORY_TAG_CHARS:
                raise InvalidArgumentError(
                    f"单个标签长度不能超过 {MAX_MEMORY_TAG_CHARS} 个字符",
                    field="tags",
                )
            seen_tags.add(tag)
            normalized_tags.append(tag)
        if len(normalized_tags) > MAX_MEMORY_TAGS:
            raise InvalidArgumentError(
                f"记忆标签数量不能超过 {MAX_MEMORY_TAGS} 个",
                field="tags",
            )

        timestamp = now or datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=clean_tenant,
            scope=resolved_scope,
            user_id=clean_user,
            category=resolved_category,
            memory_key=clean_key,
            content=clean_content,
            tags=tuple(normalized_tags),
            importance=importance,
            source_session_id=source_session_id,
            status=MemoryStatus.ACTIVE,
            created_at=timestamp,
            updated_at=timestamp,
            last_accessed_at=None,
        )
