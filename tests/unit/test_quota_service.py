"""QuotaService：租户配额准入、缓存与进程内并发。"""

from __future__ import annotations

from typing import Any

import pytest

from agentos.application.quota_service import (
    QuotaExceededError,
    QuotaLimits,
    QuotaService,
)

TENANT = "acme"


class _Usage:
    def __init__(self, *, tokens: int = 0, tool_calls: int = 0) -> None:
        self.tokens = tokens
        self.tool_calls = tool_calls
        self.calls = 0

    async def sum_tokens_by_tenant(self, tenant_id: str, *, since: Any) -> int:
        self.calls += 1
        return self.tokens

    async def sum_tool_calls_by_tenant(self, tenant_id: str, *, since: Any) -> int:
        return self.tool_calls


class _Tasks:
    def __init__(self, active: int = 0) -> None:
        self.active = active

    async def count_active(self, tenant_id: str) -> int:
        return self.active


class _Uow:
    def __init__(self, usage: _Usage, tasks: _Tasks) -> None:
        self.usage = usage
        self.tasks = tasks

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None


def _service(usage: _Usage, *, tasks: _Tasks | None = None, **kwargs: Any) -> QuotaService:
    task_repo = tasks or _Tasks()
    return QuotaService(lambda: _Uow(usage, task_repo), **kwargs)


@pytest.mark.asyncio
async def test_no_limits_allows_everything() -> None:
    service = _service(_Usage(tokens=10**9, tool_calls=10**9))
    await service.ensure_within_quota(tenant_id=TENANT)


@pytest.mark.asyncio
async def test_token_limit_exceeded_raises() -> None:
    service = _service(_Usage(tokens=500), limits=QuotaLimits(token_limit_per_hour=500))
    with pytest.raises(QuotaExceededError) as exc:
        await service.ensure_within_quota(tenant_id=TENANT)
    assert exc.value.retry_after_seconds == 60


@pytest.mark.asyncio
async def test_tool_call_limit_exceeded_raises() -> None:
    service = _service(
        _Usage(tokens=0, tool_calls=20),
        limits=QuotaLimits(tool_calls_limit_per_hour=10),
    )
    with pytest.raises(QuotaExceededError):
        await service.ensure_within_quota(tenant_id=TENANT)


@pytest.mark.asyncio
async def test_limits_resolver_overrides_defaults() -> None:
    async def resolver(tenant_id: str) -> QuotaLimits:
        assert tenant_id == TENANT
        return QuotaLimits(tool_calls_limit_per_hour=1)

    service = _service(_Usage(tool_calls=5), limits_resolver=resolver)
    with pytest.raises(QuotaExceededError):
        await service.ensure_within_quota(tenant_id=TENANT)


@pytest.mark.asyncio
async def test_resolver_failure_falls_back_to_defaults() -> None:
    async def resolver(tenant_id: str) -> QuotaLimits:
        raise RuntimeError("settings unavailable")

    service = _service(_Usage(tokens=1), limits_resolver=resolver)
    await service.ensure_within_quota(tenant_id=TENANT)


@pytest.mark.asyncio
async def test_status_cache_avoids_repeated_aggregation() -> None:
    usage = _Usage(tokens=1)
    service = _service(usage, limits=QuotaLimits(token_limit_per_hour=10))
    await service.get_quota_status(tenant_id=TENANT)
    await service.get_quota_status(tenant_id=TENANT)
    assert usage.calls == 1

    service.invalidate_cache(TENANT)
    await service.get_quota_status(tenant_id=TENANT)
    assert usage.calls == 2


@pytest.mark.asyncio
async def test_inflight_tasks_unlimited_allows_submission() -> None:
    service = _service(_Usage(), tasks=_Tasks(active=10_000))
    await service.ensure_within_quota(tenant_id=TENANT)


@pytest.mark.asyncio
async def test_inflight_tasks_limit_rejects_new_task() -> None:
    service = _service(_Usage(), tasks=_Tasks(active=3), limits=QuotaLimits(max_inflight_tasks=3))
    with pytest.raises(QuotaExceededError) as exc:
        await service.ensure_within_quota(tenant_id=TENANT)
    assert exc.value.retry_after_seconds == 10


@pytest.mark.asyncio
async def test_inflight_tasks_below_limit_allows_submission() -> None:
    service = _service(_Usage(), tasks=_Tasks(active=2), limits=QuotaLimits(max_inflight_tasks=3))
    await service.ensure_within_quota(tenant_id=TENANT)


@pytest.mark.asyncio
async def test_overview_reports_remaining_and_reason() -> None:
    service = _service(
        _Usage(tokens=400, tool_calls=2),
        tasks=_Tasks(active=3),
        limits=QuotaLimits(
            token_limit_per_hour=1000,
            tool_calls_limit_per_hour=10,
            max_inflight_tasks=3,
        ),
    )
    overview = await service.get_quota_overview(tenant_id=TENANT)
    assert overview.token_used == 400
    assert overview.token_remaining == 600
    assert overview.tool_calls_remaining == 8
    assert overview.inflight_tasks == 3
    assert overview.inflight_tasks_remaining == 0
    assert overview.exceeded is True
    assert "在途任务" in overview.exceeded_reason


@pytest.mark.asyncio
async def test_overview_remaining_is_none_when_unlimited() -> None:
    service = _service(_Usage(tokens=400))
    overview = await service.get_quota_overview(tenant_id=TENANT)
    assert overview.token_remaining is None
    assert overview.inflight_tasks_remaining is None
    assert overview.exceeded is False
