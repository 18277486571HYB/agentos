"""跨会话长期记忆、活跃事件增量裁剪与多模态图片 Token 估算集成测试。"""

from __future__ import annotations

import json
import struct
import uuid

import asyncpg  # type: ignore[import-untyped]
import pytest

from agentos.domain.event import AgentEvent, EventType
from agentos.domain.model_history import estimate_image_tokens
from agentos.domain.session import Session
from agentos.infrastructure.postgres.tenant_context import tenant_scope
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork
from agentos.infrastructure.tools import memory_tools
from agentos.infrastructure.tools.tool_context import ToolInvocationContext

_TENANT = "tenant-memory-int"


@pytest.mark.asyncio
async def test_memory_tools_crud_key_upsert_and_user_isolation(
    postgres_pool: asyncpg.Pool,
) -> None:
    """验证 memory.save / search / delete 跨会话记忆、key 幂等覆盖及严格跨用户隔离。"""

    def _uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    memory_tools.set_uow_factory(_uow_factory)
    try:
        sid_a = str(uuid.uuid4())
        sid_b = str(uuid.uuid4())
        ctx_a = ToolInvocationContext(tenant_id=_TENANT, session_id=sid_a, user_id="user-alice")
        ctx_b = ToolInvocationContext(tenant_id=_TENANT, session_id=sid_b, user_id="user-bob")

        # 1. Alice 保存一条用户偏好记忆并按同一 memory_key 幂等覆盖
        r1 = json.loads(
            await memory_tools.memory_save(
                {
                    "content": "回复保持简洁英文",
                    "scope": "user",
                    "category": "preference",
                    "memory_key": "reply_style",
                    "tags": ["style"],
                    "importance": 4,
                },
                ctx_a,
            )
        )
        assert r1["saved"] is True

        r2 = json.loads(
            await memory_tools.memory_save(
                {
                    "content": "回复保持中文并附带表格",
                    "scope": "user",
                    "category": "preference",
                    "memory_key": "reply_style",
                    "tags": ["style", "zh"],
                    "importance": 5,
                },
                ctx_a,
            )
        )
        assert r2["saved"] is True
        assert r2["memory"]["id"] == r1["memory"]["id"]

        # 保存一条租户级共享规范
        r_tenant = json.loads(
            await memory_tools.memory_save(
                {
                    "content": "SQL 文件禁止硬编码表名，必须放在 sql 目录",
                    "scope": "tenant",
                    "category": "constraint",
                    "memory_key": "sql_rule",
                    "importance": 5,
                },
                ctx_a,
            )
        )
        assert r_tenant["saved"] is True

        # 2. Alice 跨会话新 Session 检索：应标为 ephemeral 且返回更新后的内容
        ctx_a_new = ToolInvocationContext(
            tenant_id=_TENANT, session_id=str(uuid.uuid4()), user_id="user-alice"
        )
        search_a = json.loads(
            await memory_tools.memory_search(
                {"query": "表格", "category": "preference"},
                ctx_a_new,
            )
        )
        assert search_a["context_policy"] == "ephemeral"
        assert search_a["count"] == 1
        assert search_a["memories"][0]["content"] == "回复保持中文并附带表格"

        # 3. 跨用户隔离：Bob 查不到 Alice 的 user 级记忆，只能看到租户共享记忆
        search_b_user = json.loads(
            await memory_tools.memory_search({"scope": "user", "query": "表格"}, ctx_b)
        )
        assert search_b_user["count"] == 0

        search_b_tenant = json.loads(
            await memory_tools.memory_search({"scope": "tenant", "query": "SQL"}, ctx_b)
        )
        assert search_b_tenant["count"] == 1

        # Bob 尝试按 memory_id 删除 Alice 的私有记忆应被拒绝
        del_by_bob = json.loads(
            await memory_tools.memory_delete({"memory_id": r1["memory"]["id"]}, ctx_b)
        )
        assert del_by_bob["deleted"] is False

        # 4. Alice 按 memory_key 删除自己的私有记忆成功
        del_by_alice = json.loads(
            await memory_tools.memory_delete({"memory_key": "reply_style"}, ctx_a_new)
        )
        assert del_by_alice["deleted"] is True

        search_a_after = json.loads(
            await memory_tools.memory_search({"scope": "user", "query": "表格"}, ctx_a_new)
        )
        assert search_a_after["count"] == 0
    finally:
        memory_tools.set_uow_factory(None)


@pytest.mark.asyncio
async def test_load_active_session_events_cuts_at_last_compaction(
    postgres_pool: asyncpg.Pool,
) -> None:
    """验证 load_active_session_events 只加载最后一次 CONTEXT_COMPACTED 及之后的活跃事件。"""
    sess = Session.create(tenant_id=_TENANT, config={}, user_id="u-evt")
    with tenant_scope(_TENANT):
        async with PostgresUnitOfWork(postgres_pool) as uow:
            await uow.sessions.save(sess)
            for idx in range(1, 5):
                await uow.events.append(
                    AgentEvent.create(
                        tenant_id=_TENANT,
                        session_id=sess.id,
                        event_type=EventType.USER_MESSAGE,
                        payload={"content": f"旧消息 {idx}"},
                    )
                )
            await uow.events.append(
                AgentEvent.create(
                    tenant_id=_TENANT,
                    session_id=sess.id,
                    event_type=EventType.CONTEXT_COMPACTED,
                    payload={"summary": "前 4 条历史已压缩摘要", "compressed_to_sequence": 4},
                )
            )
            await uow.events.append(
                AgentEvent.create(
                    tenant_id=_TENANT,
                    session_id=sess.id,
                    event_type=EventType.USER_MESSAGE,
                    payload={"content": "压缩后的新提问"},
                )
            )
            await uow.commit()

        async with PostgresUnitOfWork(postgres_pool) as uow:
            full_events = await uow.events.load_session_events(sess.id, _TENANT)
            active_events = await uow.events.load_active_session_events(sess.id, _TENANT)

    assert len(full_events) == 6
    assert len(active_events) == 2
    assert active_events[0].event_type == EventType.CONTEXT_COMPACTED
    assert active_events[1].payload["content"] == "压缩后的新提问"


def test_estimate_image_tokens_png_jpeg_and_fallback() -> None:
    """验证纯标准库图片尺寸探针按 tile 规则精确估算，非法输入安全回落。"""
    # 1. 合法 1024x1024 PNG 头（24 字节 IHDR）：短边限至 768 -> 2x2=4 tiles -> 85+170*4=765
    png_1024 = (
        b"\x89PNG\r\n\x1a\n" + struct.pack(">I", 13) + b"IHDR" + struct.pack(">II", 1024, 1024)
    )
    assert estimate_image_tokens(png_1024, mime_type="image/png") == 765

    # 2. 合法 512x512 JPEG SOF0 头：1 tile -> clamp(85+170=255, 256, 2048) = 256
    sof0 = b"\xff\xc0" + struct.pack(">HBHH", 11, 8, 512, 512) + b"\x03\x01\x11\x00"
    jpeg_512 = b"\xff\xd8" + sof0 + b"\xff\xd9"
    assert estimate_image_tokens(jpeg_512, mime_type="image/jpeg") == 256

    # 3. 空字节与非法字节安全兜底
    assert estimate_image_tokens(b"") == 0
    assert estimate_image_tokens(b"corrupted-image-payload-123456") == 1024
