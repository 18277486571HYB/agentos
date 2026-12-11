"""跨会话长期记忆应用服务：负责租户/用户边界、事务提交与访问审计。"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from agentos.domain.errors import ForbiddenError, InvalidArgumentError, NotFoundError
from agentos.domain.memory import LongTermMemory, MemoryCategory, MemoryScope

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]

_DEFAULT_SEARCH_LIMIT = 10
_MAX_SEARCH_LIMIT = 50


class MemoryApplicationService:
    """聚合跨会话长期记忆的读写与治理用例。"""

    def __init__(self, uow_factory: UowFactory) -> None:
        self._uow_factory = uow_factory

    async def save_memory(
        self,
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
    ) -> LongTermMemory:
        """持久化一条长期记忆；相同 memory_key 的活跃条目幂等覆盖。"""
        memory = LongTermMemory.create(
            tenant_id=tenant_id,
            scope=scope,
            user_id=user_id,
            category=category,
            memory_key=memory_key,
            content=content,
            tags=tags,
            importance=importance,
            source_session_id=source_session_id,
        )
        async with self._uow_factory() as uow:
            persisted = await uow.memories.upsert(memory)
            await uow.commit()
        return persisted

    async def search_memories(
        self,
        *,
        tenant_id: str,
        user_id: str | None = None,
        scope: MemoryScope | str | None = None,
        category: MemoryCategory | str | None = None,
        query: str = "",
        limit: int = _DEFAULT_SEARCH_LIMIT,
        offset: int = 0,
        record_access: bool = True,
    ) -> list[LongTermMemory]:
        """检索长期记忆并在命中时刷新最近访问时间。"""
        resolved_scope: MemoryScope | None = None
        if scope is not None:
            try:
                resolved_scope = (
                    scope if isinstance(scope, MemoryScope) else MemoryScope(str(scope))
                )
            except ValueError as exc:
                raise InvalidArgumentError(f"非法记忆作用域：{scope}", field="scope") from exc

        resolved_category: MemoryCategory | None = None
        if category is not None:
            try:
                resolved_category = (
                    category
                    if isinstance(category, MemoryCategory)
                    else MemoryCategory(str(category))
                )
            except ValueError as exc:
                raise InvalidArgumentError(f"非法记忆分类：{category}", field="category") from exc

        capped_limit = max(1, min(int(limit), _MAX_SEARCH_LIMIT))
        safe_offset = max(0, int(offset))

        async with self._uow_factory() as uow:
            items = await uow.memories.search(
                tenant_id,
                user_id=user_id,
                scope=resolved_scope,
                category=resolved_category,
                query=query,
                limit=capped_limit,
                offset=safe_offset,
            )
            if record_access and items:
                await uow.memories.touch(
                    tenant_id,
                    [item.id for item in items],
                    datetime.now(UTC),
                )
                await uow.commit()
        return items

    async def delete_memory(
        self,
        *,
        tenant_id: str,
        actor_user_id: str,
        memory_id: uuid.UUID | None = None,
        memory_key: str | None = None,
        scope: MemoryScope | str | None = None,
        is_admin: bool = False,
    ) -> None:
        """软删除长期记忆；非管理员仅允许删除本人用户级记忆。"""
        resolved_scope: MemoryScope | None = None
        if scope is not None:
            try:
                resolved_scope = (
                    scope if isinstance(scope, MemoryScope) else MemoryScope(str(scope))
                )
            except ValueError as exc:
                raise InvalidArgumentError(f"非法记忆作用域：{scope}", field="scope") from exc

        if memory_id is None and not (memory_key and memory_key.strip()):
            raise InvalidArgumentError(
                "删除记忆必须提供 memory_id 或 memory_key", field="memory_id"
            )

        now = datetime.now(UTC)
        async with self._uow_factory() as uow:
            if memory_id is not None:
                existing = await uow.memories.get(memory_id, tenant_id)
                if existing is None:
                    raise NotFoundError("LongTermMemory", str(memory_id))
                if not is_admin:
                    if existing.scope is not MemoryScope.USER or existing.user_id != actor_user_id:
                        raise ForbiddenError("无权删除其他用户或租户级长期记忆")
                deleted = await uow.memories.soft_delete(
                    tenant_id,
                    memory_id=memory_id,
                    updated_at=now,
                )
                if not deleted:
                    raise NotFoundError("LongTermMemory", str(memory_id))
                await uow.commit()
                return

            clean_key = (memory_key or "").strip()
            target_scope = resolved_scope or MemoryScope.USER
            if not is_admin and target_scope is not MemoryScope.USER:
                raise ForbiddenError("无权按 key 删除租户级长期记忆")
            target_user_id = "" if target_scope is MemoryScope.TENANT else actor_user_id
            deleted = await uow.memories.soft_delete(
                tenant_id,
                scope=target_scope,
                user_id=target_user_id,
                memory_key=clean_key,
                updated_at=now,
            )
            if not deleted:
                raise NotFoundError("LongTermMemory", clean_key)
            await uow.commit()
