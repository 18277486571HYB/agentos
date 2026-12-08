"""Skill 渐进式加载与 Execution 链路真实基础设施集成测试（PostgreSQL + Elasticsearch）。

覆盖最近两轮核心改造：
1. Skill：PG 轻量资源元数据（list_resource_meta）、类 grep 定位（search_resources +
   grep_resources）、按行分页与单次体积截断（read_resource）、ES resource_outline 检索。
2. Execution 与账本：心跳写入真实提交、Recovery 租约有效不误杀、租约过期后收敛并
   将 Operation 记为 UNKNOWN、Operation upsert 终态防回写保护。
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg  # type: ignore[import-untyped]
import pytest
import pytest_asyncio

from agentos.domain.execution import Execution, ExecutionMode
from agentos.domain.operation import Operation, OperationStatus
from agentos.domain.session import Session
from agentos.domain.skill import Skill, SkillResource
from agentos.domain.task import Task
from agentos.infrastructure.elasticsearch.skill_search_index import (
    ElasticsearchSkillSearcher,
    SkillSearchIndexer,
)
from agentos.infrastructure.postgres.tenant_context import tenant_scope
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork
from agentos.infrastructure.skills.skill_content_store import DbSkillContentStore
from agentos.runtime.skill_loader import (
    run_skill_grep_resources,
    run_skill_load,
    run_skill_read_resource,
)
from agentos.worker.execution_handler import ExecutionHandler
from agentos.worker.execution_lease import ExecutionLeaseRepository
from agentos.worker.execution_recovery import ExecutionRecoveryScanner

_TENANT = "tenant-skill-exec"


@pytest_asyncio.fixture
async def skill_es_env() -> tuple[Any, str, str]:
    url = os.environ.get("AGENTOS_TEST_ES_URL")
    if not url:
        pytest.skip("未设置 AGENTOS_TEST_ES_URL")
    from elasticsearch import AsyncElasticsearch

    suffix = uuid.uuid4().hex[:12]
    client = AsyncElasticsearch(hosts=[url])
    write_index = f"agentos_skilltest_{suffix}"
    alias = f"agentos_skilltest_alias_{suffix}"
    try:
        await client.indices.delete(index=write_index, ignore=[404])
        yield client, write_index, alias
    finally:
        await client.indices.delete(index=write_index, ignore=[404])
        await client.close()


@pytest.mark.asyncio
async def test_skill_progressive_load_grep_and_paginated_read(postgres_pool: asyncpg.Pool) -> None:
    """验证 Skill 渐进加载：load 附带轻量资源清单、grep 定位行号、read_resource 分页。"""

    def uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    skill = Skill.create(
        tenant_id=_TENANT,
        name="payment-ops",
        display_name="支付排障手册",
        description="支付网关错误码排查与退款重试流程",
        instructions="# 操作流程\n\n1. 先核对订单状态。\n2. 错误码详见 references/error-codes.md。",
        content_hash="hash-v1",
        version="1.0.0",
    )
    small_res = SkillResource.create(
        skill_id=skill.id,
        tenant_id=_TENANT,
        path="references/checklist.md",
        content="核对项 1：确认商户号\n核对项 2：确认幂等键",
        content_hash="res-small",
    )
    big_lines = [f"第 {i} 行：常规日志说明" for i in range(1, 250)]
    big_lines[149] = "第 150 行：错误码 4029 表示渠道限流，需退避 30 秒后重试"
    big_res = SkillResource.create(
        skill_id=skill.id,
        tenant_id=_TENANT,
        path="references/error-codes.md",
        content="\n".join(big_lines),
        content_hash="res-big",
    )

    with tenant_scope(_TENANT):
        async with uow_factory() as uow:
            await uow.skills.save(skill)
            await uow.skills.save_resource(small_res)
            await uow.skills.save_resource(big_res)
            await uow.commit()

        # 1. list_resource_meta 不拉正文也能拿到准确行数与字符数
        async with uow_factory() as uow:
            metas = await uow.skills.list_resource_meta(skill_id=skill.id, tenant_id=_TENANT)
        assert [m.path for m in metas] == ["references/checklist.md", "references/error-codes.md"]
        assert metas[1].line_count == 249
        assert metas[1].char_count == len("\n".join(big_lines))

        store = DbSkillContentStore(uow_factory)  # type: ignore[arg-type]

        # 2. skills.load 返回正文 + 资源清单（含行数提示）
        loaded_text, _ = await run_skill_load(
            store=store,
            tool_call_id="c1",
            name="payment-ops",
            tenant_id=_TENANT,
            session_skill_names=frozenset({"payment-ops"}),
            session_skill_versions={"payment-ops": "1.0.0"},
        )
        assert "先核对订单状态" in loaded_text
        assert "references/error-codes.md（249 行" in loaded_text

        # 3. skills.grep_resources 在 PG 侧粗筛并精确返回行号 150 与 ephemeral 策略
        grep_json, _ = await run_skill_grep_resources(
            store=store,
            tool_call_id="c2",
            name="payment-ops",
            query="4029",
            tenant_id=_TENANT,
            session_skill_names=frozenset({"payment-ops"}),
            session_skill_versions={"payment-ops": "1.0.0"},
            path_prefix="references/",
            context_lines=1,
        )
        grep_data = json.loads(grep_json)
        assert grep_data["context_policy"] == "ephemeral"
        assert len(grep_data["matches"]) == 1
        assert grep_data["matches"][0]["path"] == "references/error-codes.md"
        assert grep_data["matches"][0]["line_no"] == 150
        assert "渠道限流" in grep_data["matches"][0]["snippet"]

        # 4. 小文件整篇返回；大文件按行分页并提示后续行号
        small_out, _ = await run_skill_read_resource(
            store=store,
            tool_call_id="c3",
            name="payment-ops",
            path="references/checklist.md",
            tenant_id=_TENANT,
            session_skill_names=frozenset({"payment-ops"}),
        )
        assert "确认商户号" in small_out
        assert "[已截断" not in small_out

        paged_out, _ = await run_skill_read_resource(
            store=store,
            tool_call_id="c4",
            name="payment-ops",
            path="references/error-codes.md",
            tenant_id=_TENANT,
            session_skill_names=frozenset({"payment-ops"}),
            start_line=148,
            max_lines=5,
        )
        assert "150: 第 150 行：错误码 4029" in paged_out
        assert "start_line=153" in paged_out


@pytest.mark.asyncio
async def test_skill_es_index_matches_resource_outline(
    skill_es_env: tuple[Any, str, str],
) -> None:
    """验证 ES Skill 单文档索引写入 resource_outline 后可按资源路径关键词召回。"""
    client, write_index, alias = skill_es_env
    indexer = SkillSearchIndexer(client, index_name=write_index, content_analyzer="ik_max_word")
    await indexer.ensure_index(read_alias=alias, write_index=write_index)

    skill = Skill.create(
        tenant_id=_TENANT,
        name="db-tuning",
        display_name="数据库调优",
        description="常见索引与慢查询排查",
        instructions="按需查阅参考资料。",
        content_hash="h1",
    )
    await indexer.reindex_all(
        [skill],
        resource_paths_by_skill={skill.id: ["references/innodb-deadlock-troubleshooting.md"]},
    )
    await client.indices.refresh(index=write_index)

    searcher = ElasticsearchSkillSearcher(client, indexer, index_name=alias)
    names = await searcher.ranked_names(
        query="deadlock",
        tenant_id=_TENANT,
        allowed_names=["db-tuning"],
        limit=5,
    )
    assert names == ["db-tuning"]


@pytest.mark.asyncio
async def test_execution_heartbeat_recovery_lease_guard_and_operation_protection(
    postgres_pool: asyncpg.Pool,
) -> None:
    """验证：心跳确实提交入库、Recovery 不误杀未过期租约、过期收敛记 UNKNOWN、账本防回写。"""

    def uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    session = Session.create(tenant_id=_TENANT, config={}, user_id="u1")
    task = Task.create(tenant_id=_TENANT, session_id=session.id, input_message="run")
    op_id = f"exec-{task.id}-call-1"
    op = Operation.create(
        operation_id=op_id,
        tenant_id=_TENANT,
        category="tool_call.slow_tool",
        intent="测试执行与账本保护",
    )
    execution = Execution.create(
        tenant_id=_TENANT,
        task_id=task.id,
        tool_call_id="call-1",
        operation_id=op_id,
        tool_name="slow_tool",
        mode=ExecutionMode.INLINE,
        idempotency_key=f"exec:{task.id}:call-1",
        max_attempts=1,
    )

    with tenant_scope(_TENANT):
        async with uow_factory() as uow:
            await uow.sessions.save(session)
            await uow.tasks.save(task)
            await uow.operations.save(op)
            await uow.executions.insert(execution)
            await uow.commit()

        # 1. 验证 ExecutionRepository.heartbeat 在 UoW 内提交后真实落库
        lease_repo = ExecutionLeaseRepository(postgres_pool)
        lease = await lease_repo.acquire(
            execution_id=execution.id,
            tenant_id=_TENANT,
            worker_id="worker-1",
            ttl_seconds=60,
        )
        async with uow_factory() as uow:
            started = execution.start(worker_id="worker-1", fencing_token=lease.fencing_token)
            assert await uow.executions.save_status_fenced(
                started,
                worker_id="worker-1",
                fencing_token=lease.fencing_token,
            )
            await uow.commit()

        dummy_backend = object()
        handler = ExecutionHandler(
            worker_id="worker-1",
            uow_factory=uow_factory,  # type: ignore[arg-type]
            lease_repo=lease_repo,
            inline_backend=dummy_backend,  # type: ignore[arg-type]
            thread_backend=dummy_backend,  # type: ignore[arg-type]
        )
        # 缩短续租间隔，真实跑过一轮 _renew_loop，验证心跳写入在事务内提交落库。
        import agentos.worker.execution_handler as eh_mod

        old_interval = eh_mod._RENEW_INTERVAL_SECONDS
        eh_mod._RENEW_INTERVAL_SECONDS = 0.05  # type: ignore[misc]
        cancel_event = asyncio.Event()
        lease_lost_event = asyncio.Event()
        try:
            renew_task = asyncio.create_task(
                handler._renew_loop(
                    execution_id=execution.id,
                    tenant_id=_TENANT,
                    fencing_token=lease.fencing_token,
                    cancel_event=cancel_event,
                    lease_lost_event=lease_lost_event,
                )
            )
            await asyncio.sleep(0.25)
            cancel_event.set()
            await renew_task
        finally:
            eh_mod._RENEW_INTERVAL_SECONDS = old_interval  # type: ignore[misc]

        async with uow_factory() as uow:
            after_hb = await uow.executions.get(execution.id, _TENANT)
        assert after_hb is not None and after_hb.heartbeat_at is not None

        # 2. 即使 heartbeat_at 人为调旧，只要租约仍未过期，Recovery 不得误杀活 Worker
        async with postgres_pool.acquire() as conn:
            await conn.execute(
                "UPDATE executions SET heartbeat_at = $1 WHERE id = $2::uuid",
                datetime.now(UTC) - timedelta(minutes=10),
                str(execution.id),
            )
        scanner = ExecutionRecoveryScanner(
            uow_factory=uow_factory,  # type: ignore[arg-type]
            pool=postgres_pool,
            heartbeat_stale_seconds=60,
        )
        await scanner._scan_once()
        async with uow_factory() as uow:
            still_running = await uow.executions.get(execution.id, _TENANT)
        assert still_running is not None
        assert still_running.status.value == "running"

        # 3. 租约过期后，Recovery 收敛为 FAILED，且 Operation 账本记 UNKNOWN（非 FAILED）
        async with postgres_pool.acquire() as conn:
            await conn.execute(
                "UPDATE execution_leases SET expires_at = $1 WHERE execution_id = $2::uuid",
                datetime.now(UTC) - timedelta(seconds=30),
                str(execution.id),
            )
        await scanner._scan_once()
        async with uow_factory() as uow:
            failed_exec = await uow.executions.get(execution.id, _TENANT)
            final_op = await uow.operations.get(op_id, _TENANT)
        assert failed_exec is not None and failed_exec.status.value == "failed"
        assert final_op is not None and final_op.status == OperationStatus.UNKNOWN

        # 4. Operation upsert 终态保护：尝试再写入 PENDING 不会覆盖已落定的 UNKNOWN
        async with uow_factory() as uow:
            await uow.operations.save(
                Operation.create(
                    operation_id=op_id,
                    tenant_id=_TENANT,
                    category="tool_call.slow_tool",
                    intent="重入测试",
                )
            )
            await uow.commit()
        async with uow_factory() as uow:
            protected_op = await uow.operations.get(op_id, _TENANT)
        assert protected_op is not None and protected_op.status == OperationStatus.UNKNOWN
