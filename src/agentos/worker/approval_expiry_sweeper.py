"""ApprovalExpirySweeper：审批单过期与等待任务的后台兜底扫描。

职责（每轮两件事）：
1. **过期驱动**：把超过 ``expires_at`` 仍 PENDING 的审批单迁移到 EXPIRED，
   并重投其任务——「不决策等超时」路径的 liveness 来源。
2. **兜底重投**：发现 status=WAITING 且没有任何 PENDING 审批单的任务
   （决策与 Worker 翻转的竞态窗口、恢复消息丢失），按 generation 重投
   EXECUTE，保证等待审批的任务永不永久卡死。

多库部署与 RecoveryScanner 同款扇出模式：逐租户库独立事务扫描；
单库模式回落控制库（BYPASSRLS 连接）。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

import asyncpg  # type: ignore[import-untyped]

from agentos.application.approval_service import ApprovalApplicationService
from agentos.domain.ports import UnitOfWork
from agentos.worker.message import TaskMessage

LOGGER = logging.getLogger(__name__)

UowFactory = Callable[[], UnitOfWork]


class ApprovalExpirySweeper:
    """审批过期与 WAITING 兜底扫描器。"""

    def __init__(
        self,
        *,
        uow_factory: UowFactory,
        pool: asyncpg.Pool,
        scan_pools_provider: Callable[[], Awaitable[list[asyncpg.Pool]]] | None = None,
        scan_interval_seconds: float = 60.0,
    ) -> None:
        # 单库扫描走控制库（BYPASSRLS，跨租户可见）；与 RecoveryScanner 同款。
        self._scan_uow_factory: UowFactory = uow_factory
        self._pool = pool
        self._scan_pools_provider = scan_pools_provider
        self._scan_interval = scan_interval_seconds
        self._running = False

    def stop(self) -> None:
        """请求停止；当前轮次结束后退出。"""
        self._running = False

    async def run_forever(self) -> None:
        """持续扫描，直到收到停止信号。"""
        self._running = True
        LOGGER.info("ApprovalExpirySweeper 启动，scan_interval=%.0fs", self._scan_interval)
        while self._running:
            try:
                await self._scan_once()
            except asyncio.CancelledError:
                break
            except Exception:
                LOGGER.exception("ApprovalExpirySweeper 单轮扫描异常")
            try:
                await asyncio.sleep(self._scan_interval)
            except asyncio.CancelledError:
                break
        LOGGER.info("ApprovalExpirySweeper 已停止")

    async def _scan_once(self) -> None:
        """执行一轮：逐库扫描（多库扇出），先过期驱动再兜底重投。"""
        if self._scan_pools_provider is None:
            await self._scan_in_uow(self._scan_uow_factory)
            return
        pools = await self._scan_pools_provider()
        for pool in pools or [self._pool]:
            try:
                await self._scan_in_uow(_pool_uow_factory(pool))
            except Exception:
                LOGGER.exception("ApprovalExpirySweeper 单库扫描异常，跳过该库")

    async def _scan_in_uow(self, uow_factory: UowFactory) -> None:
        """单库内的一轮：过期迁移 + 兜底重投，各自独立事务。

        决策服务必须用本库的 UoW 工厂构造：多库部署下审批单在租户库，
        用控制库连接去 get 会一律 NotFound（分库前单库能跑通，分库后失效）。
        """
        now = datetime.now(UTC)
        service = ApprovalApplicationService(uow_factory=uow_factory)
        async with uow_factory() as u:
            expired = await u.approvals.list_expired_global(now)
        for approval in expired:
            try:
                await service.expire_and_resume(
                    tenant_id=approval.tenant_id,
                    approval_id=approval.id,
                )
            except Exception:
                LOGGER.exception(
                    "过期审批单迁移失败，下轮重试",
                    extra={"approval_id": str(approval.id)},
                )
        await self._re_enqueue_orphan_waiting(uow_factory)

    async def _re_enqueue_orphan_waiting(self, uow_factory: UowFactory) -> None:
        """WAITING 且无 PENDING 审批单的任务重投（决策竞态/消息丢失兜底）。"""
        async with uow_factory() as u:
            waiting = await u.tasks.list_waiting_for_approval(limit=100)
        for claim in waiting:
            try:
                async with uow_factory() as u:
                    pending = await u.approvals.list_pending_by_task(claim.task_id, claim.tenant_id)
                if pending:
                    continue
                # 无 PENDING 审批单：决策竞态或恢复链路中断。必须 bump 代次后
                # 重投——沿用旧代次会撞上一条恢复消息的幂等键，被 Outbox 的
                # ON CONFLICT DO NOTHING 静默吞掉，兜底反而失效。
                async with uow_factory() as u2:
                    bumped = await u2.tasks.bump_generation_for_resume(
                        claim.task_id, claim.tenant_id
                    )
                    if bumped is None:
                        # CAS 未命中：任务已离开 waiting（已被恢复或取消）。
                        continue
                    message = TaskMessage.for_execute(
                        tenant_id=claim.tenant_id,
                        task_id=str(claim.task_id),
                        session_id=str(bumped.session_id),
                        generation=bumped.generation,
                    )
                    await u2.outbox.publish(
                        topic="agentos.tasks",
                        payload=message.to_bytes(),
                        idempotency_key=message.idempotency_key,
                        tenant_id=claim.tenant_id,
                    )
                    await u2.commit()
                LOGGER.info(
                    "WAITING 任务无待审批单，兜底重投",
                    extra={
                        "task_id": str(claim.task_id),
                        "tenant_id": claim.tenant_id,
                        "generation": claim.generation,
                    },
                )
            except Exception:
                LOGGER.exception(
                    "WAITING 任务兜底重投失败，下轮重试",
                    extra={"task_id": str(claim.task_id)},
                )


def _pool_uow_factory(pool: asyncpg.Pool) -> UowFactory:
    """按显式池构建 UoW（多库扫描；控制面连接应具备 BYPASSRLS）。"""
    from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

    def factory() -> UnitOfWork:
        return PostgresUnitOfWork(pool)  # type: ignore[return-value]

    return factory
