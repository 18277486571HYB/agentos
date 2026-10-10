from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from agentos.application.ports.event_indexer import EventIndexerError, EventIndexerUnavailableError
from agentos.bootstrap.config import AppConfig
from agentos.worker import runner


@pytest.mark.asyncio
async def test_worker_initializes_uow_and_closes_pool_on_adapter_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = SimpleNamespace(close=AsyncMock())
    create_pool = AsyncMock(return_value=pool)
    build_queue = Mock(side_effect=RuntimeError("队列装配失败"))
    monkeypatch.setattr(runner.asyncpg, "create_pool", create_pool)
    monkeypatch.setattr(runner, "_build_queue_producer", build_queue)
    config = AppConfig(database_url="postgresql://unused")

    # 真实执行启动路径，确保 UoW 类型转换不会因 TYPE_CHECKING 导入而失败。
    with pytest.raises(RuntimeError, match="队列装配失败"):
        await runner.run_worker(config)

    create_pool.assert_awaited_once_with(
        config.database_url,
        min_size=config.database_pool_min,
        max_size=config.database_pool_max,
        command_timeout=30,
    )
    build_queue.assert_called_once_with(config)
    pool.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_worker_requires_database_before_opening_resources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    create_pool = AsyncMock()
    monkeypatch.setattr(runner.asyncpg, "create_pool", create_pool)

    with pytest.raises(RuntimeError, match="AGENTOS_DATABASE_URL"):
        await runner.run_worker(AppConfig(database_url=""))



@pytest.mark.asyncio
async def test_worker_degrades_when_embedding_dependency_is_unavailable() -> None:
    event_indexer = SimpleNamespace(
        validate_embedding_dimensions=AsyncMock(
            side_effect=EventIndexerUnavailableError("模型未注册")
        )
    )

    assert await runner._validate_embedding_for_worker(event_indexer) is False
    event_indexer.validate_embedding_dimensions.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_worker_keeps_failing_on_embedding_dimension_mismatch() -> None:
    event_indexer = SimpleNamespace(
        validate_embedding_dimensions=AsyncMock(
            side_effect=EventIndexerError("ES 向量维度不匹配")
        )
    )

    with pytest.raises(EventIndexerError, match="维度不匹配"):
        await runner._validate_embedding_for_worker(event_indexer)
