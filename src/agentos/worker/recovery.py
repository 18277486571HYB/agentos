"""RecoveryScanner：扫描超时租约和 UNKNOWN 状态的 Operation，推送恢复消息。

规则：
- 扫描周期独立于 Worker 执行循环，以固定间隔运行。
- 发现超时未续租的 Task（租约过期但 Task 未终态）时，写入恢复消息到 Outbox。
- 发现 UNKNOWN Operation 时，记录日志供人工或自动核查。
- 所有恢复动作通过 Outbox 写入，不直接修改 Task 状态（由 Worker Handler 负责）。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import asyncpg  # type: ignore[import-untyped]

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

from agentos.worker.message import TaskMessage

LOGGER = logging.getLogger(__name__)


class RecoveryScanner:
    """扫描并恢复超时 Task 和 UNKNOWN Operation 的后台 Worker。

    停止：将 _running 设为 False 或取消 asyncio.Task 即可优雅退出。
    """

    def __init__(
        self,
        pool: asyncpg.Pool,
        uow_factory: Callable[[], UnitOfWork],
        *,
        scan_interval_seconds: float = 30.0,
        recovery_claim_seconds: int = 300,
        batch_size: int = 50,
        control_uow_factory: Callable[[], UnitOfWork] | None = None,
        scan_pools_provider: Callable[[], Awaitable[list[asyncpg.Pool]]] | None = None,
    ) -> None:
        self._pool = pool
        # 跨租户扫描（stale 领取 / UNKNOWN 列举）走控制通道；未注入时回落
        # 主 UoW 工厂（本地超级用户连接不受 RLS 约束，行为不变）。
        self._control_uow_factory = control_uow_factory or uow_factory
        # 多库部署：按租户库扇出扫描；未提供时维持单池行为。
        self._scan_pools_provider = scan_pools_provider
        self._scan_interval = scan_interval_seconds
        self._recovery_claim_seconds = recovery_claim_seconds
        self._batch_size = batch_size
        self._running = False

    async def run_forever(self) -> None:
        """持续扫描，直到收到停止信号。"""
        self._running = True
        LOGGER.info("RecoveryScanner 启动，scan_interval=%.0fs", self._scan_interval)
        while self._running:
            try:
                await self._scan_once()
            except asyncio.CancelledError:
                break
            except Exception:
                LOGGER.exception("RecoveryScanner 单轮扫描异常")
            try:
                await asyncio.sleep(self._scan_interval)
            except asyncio.CancelledError:
                break
        LOGGER.info("RecoveryScanner 已停止")

    async def _scan_once(self) -> None:
        """执行一轮恢复扫描。"""
        await self._recover_stale_tasks()
        await self._log_unknown_operations()

    async def _recover_stale_tasks(self) -> None:
        """原子领取过期 Task，并在同一事务中写入恢复消息。

        多库部署下逐租户库执行(每库独立事务,claim 与 outbox 同库原子);
        单库模式 provider 为 None,直接执行一次。
        """
        if self._scan_pools_provider is None:
            await self._recover_stale_in_uow(self._control_uow_factory)
            return
        pools = await self._scan_pools_provider()
        for pool in pools or [self._pool]:
            try:
                await self._recover_stale_in_uow(lambda p=pool: _PoolUoW(p))  # type: ignore[misc]
            except Exception:
                LOGGER.exception("RecoveryScanner 单库恢复扫描异常，跳过该库")

    async def _recover_stale_in_uow(
        self, uow_factory: Callable[[], UnitOfWork]
    ) -> None:
        """原子领取过期 Task，并在同一事务中写入恢复消息。"""
        now = datetime.now(UTC)
        claim_until = now + timedelta(seconds=self._recovery_claim_seconds)
        uow = uow_factory()
        async with uow as u:
            claims = await u.tasks.claim_stale_for_recovery(
                now=now,
                claim_until=claim_until,
                limit=self._batch_size,
            )
            if not claims:
                return

            for claim in claims:
                msg = TaskMessage.for_recover(
                    tenant_id=claim.tenant_id,
                    task_id=str(claim.task_id),
                    reason="租约超时，Worker 可能已崩溃",
                    generation=claim.generation,
                )
                await u.outbox.publish(
                    topic="agentos.tasks",
                    payload=msg.to_bytes(),
                    idempotency_key=msg.idempotency_key,
                    tenant_id=claim.tenant_id,
                )
            await u.commit()

        LOGGER.info("RecoveryScanner 已领取 %d 条超时 Task", len(claims))

    async def _log_unknown_operations(self) -> None:
        """扫描 UNKNOWN 状态的 Operation，记录日志供人工核查。

        多库部署下逐库执行;单库模式 provider 为 None 直接执行一次。
        """
        if self._scan_pools_provider is None:
            await self._log_unknown_in_uow(self._control_uow_factory)
            return
        pools = await self._scan_pools_provider()
        for pool in pools or [self._pool]:
            try:
                await self._log_unknown_in_uow(lambda p=pool: _PoolUoW(p))  # type: ignore[misc]
            except Exception:
                LOGGER.exception("RecoveryScanner 单库 UNKNOWN 扫描异常，跳过该库")

    async def _log_unknown_in_uow(self, uow_factory: Callable[[], UnitOfWork]) -> None:
        uow = uow_factory()
        async with uow as u:
            unknown_ops = await u.operations.list_unknown(limit=50)

        if not unknown_ops:
            return

        for op in unknown_ops:
            LOGGER.warning(
                "发现 UNKNOWN Operation，需人工核查",
                extra={
                    "operation_id": op.operation_id,
                    "tenant_id": op.tenant_id,
                    "category": op.category,
                    "created_at": op.created_at.isoformat(),
                },
            )

    def stop(self) -> None:
        self._running = False


def _PoolUoW(pool: asyncpg.Pool):  # type: ignore[no-untyped-def]
    """按显式池构建 UoW(多库恢复扫描;控制面连接应具备 BYPASSRLS)。"""
    from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

    return PostgresUnitOfWork(pool)
