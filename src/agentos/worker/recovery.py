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
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import asyncpg  # type: ignore[import-untyped]

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

from agentos.worker.message import TaskMessage

LOGGER = logging.getLogger(__name__)

_SQL_DIR = Path(__file__).parent.parent / "infrastructure" / "postgres" / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_STALE_TASKS = _load_sql("recovery_stale_tasks.sql")


class RecoveryScanner:
    """扫描并恢复超时 Task 和 UNKNOWN Operation 的后台 Worker。

    停止：将 _running 设为 False 或取消 asyncio.Task 即可优雅退出。
    """

    def __init__(
        self,
        pool: asyncpg.Pool,
        uow_factory: "UoWFactory",
        *,
        scan_interval_seconds: float = 30.0,
    ) -> None:
        self._pool = pool
        self._uow_factory = uow_factory
        self._scan_interval = scan_interval_seconds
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
        """扫描租约已过期但 Task 仍在非终态的记录，写入 RECOVER_TASK 消息到 Outbox。"""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(_SQL_STALE_TASKS, datetime.now(UTC))

        if not rows:
            return

        LOGGER.info("RecoveryScanner 发现 %d 条超时 Task，写入恢复消息", len(rows))

        uow = self._uow_factory()
        async with uow as u:
            for row in rows:
                task_id = str(row["task_id"])
                tenant_id = str(row["tenant_id"])
                msg = TaskMessage.for_recover(
                    tenant_id=tenant_id,
                    task_id=task_id,
                    reason="租约超时，Worker 可能已崩溃",
                )
                await u.outbox.publish(
                    topic="agentos.tasks",
                    payload=msg.to_bytes(),
                    idempotency_key=msg.idempotency_key,
                    tenant_id=tenant_id,
                )
            await u.commit()

    async def _log_unknown_operations(self) -> None:
        """扫描 UNKNOWN 状态的 Operation，记录日志供人工核查。"""
        uow = self._uow_factory()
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


# 类型别名，避免循环引用
class UoWFactory:
    """UnitOfWork 工厂接口存根，生产环境由 PostgresUnitOfWork 工厂替换。"""

    def __call__(self) -> "UnitOfWork":  # type: ignore[return]
        ...
