"""分区与幂等键的运行期维护任务(Worker 后台)。

职责:
- 分区预建:每日确保 agent_events / usage_records 有「当月 + N 月」分区,
  避免未来时间戳写入撞不到分区;可选按保留期 DROP 老分区(默认 0=永久保留,
  事件是事实源,不自动删)。
- 幂等键保留:每小时分批删除保留窗口(默认 90 天)之前的键,
  防止不分区小表无限增长。

控制通道语义:跨租户维护,直接经控制连接池执行(维护 DDL 不走业务 UoW);
单库模式下即主池。
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Awaitable, Callable
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

LOGGER = logging.getLogger(__name__)

_PARTITION_INTERVAL_SECONDS = 24 * 3600.0
_IDEMPOTENCY_INTERVAL_SECONDS = 3600.0
_PRUNE_BATCH_SIZE = 5000

_SQL_DIR = Path(__file__).parent.parent / "infrastructure" / "postgres" / "sql"
_SQL_PRUNE = (_SQL_DIR / "usage_idempotency_prune.sql").read_text(encoding="utf-8")

_PARTITION_TABLES = ("agent_events", "usage_records")

# 分区名 = <table>_YYYY_MM,白名单前缀 + 严格格式校验后才能进 DDL。
_PARTITION_NAME_RE = re.compile(r"^(agent_events|usage_records)_\d{4}_\d{2}$")


class PartitionMaintenance:
    """周期性预建分区并清理过期幂等键。"""

    def __init__(
        self,
        *,
        pool: asyncpg.Pool,
        create_ahead_months: int = 2,
        event_retention_days: int = 0,
        usage_retention_days: int = 0,
        idempotency_retention_days: int = 90,
        pools_provider: Callable[[], Awaitable[list[asyncpg.Pool]]] | None = None,
    ) -> None:
        if create_ahead_months < 0:
            raise ValueError("create_ahead_months 不能为负数")
        for name, days in (
            ("event_retention_days", event_retention_days),
            ("usage_retention_days", usage_retention_days),
            ("idempotency_retention_days", idempotency_retention_days),
        ):
            if days < 0:
                raise ValueError(f"{name} 不能为负数")
        self._pool = pool
        # 多库部署:逐租户库预建分区/清幂等键;未提供时只维护主池(单库模式)。
        self._pools_provider = pools_provider
        self._create_ahead_months = create_ahead_months
        self._event_retention_days = event_retention_days
        self._usage_retention_days = usage_retention_days
        self._idempotency_retention_days = idempotency_retention_days
        self._stop_event = asyncio.Event()
        self._running = False

    async def _target_pools(self) -> list[asyncpg.Pool]:
        """维护目标池:多库模式枚举租户库;单库模式即主池。"""
        if self._pools_provider is None:
            return [self._pool]
        try:
            pools = await self._pools_provider()
        except Exception:
            LOGGER.exception("枚举租户库失败，本轮仅维护主池")
            return [self._pool]
        return pools or [self._pool]

    async def run_forever(self) -> None:
        """启动即各跑一轮,之后按各自周期休眠(可被 stop 唤醒)。"""
        self._running = True
        LOGGER.info(
            "PartitionMaintenance 启动，预建 %d 月，幂等键保留 %d 天",
            self._create_ahead_months,
            self._idempotency_retention_days,
        )
        partition_task = asyncio.create_task(
            self._loop(self._ensure_partitions_once, _PARTITION_INTERVAL_SECONDS, "分区预建"),
            name="partition-ensure",
        )
        idempotency_task = asyncio.create_task(
            self._loop(self._prune_idempotency_once, _IDEMPOTENCY_INTERVAL_SECONDS, "幂等键清理"),
            name="idempotency-prune",
        )
        try:
            await asyncio.gather(partition_task, idempotency_task)
        finally:
            LOGGER.info("PartitionMaintenance 已停止")

    async def _loop(
        self,
        action: Callable[[], Awaitable[None]],
        interval_seconds: float,
        label: str,
    ) -> None:
        while self._running:
            try:
                await action()
            except asyncio.CancelledError:
                raise
            except Exception:
                LOGGER.exception("PartitionMaintenance 单轮 %s 异常", label)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval_seconds)
            except TimeoutError:
                pass

    async def _ensure_partitions_once(self) -> None:
        # DO 块不接受绑定参数($1 在动态 SQL 内不解析),月数经整数校验后
        # 直接内插——create_ahead_months 在构造时已限为非负 int。
        for pool in await self._target_pools():
            try:
                async with pool.acquire() as conn:
                    await conn.execute(_build_ensure_sql(int(self._create_ahead_months)))
                    await self._drop_expired_partitions(
                        conn, "agent_events", self._event_retention_days
                    )
                    await self._drop_expired_partitions(
                        conn, "usage_records", self._usage_retention_days
                    )
            except Exception:
                LOGGER.exception("分区预建单库失败，跳过该库")
        LOGGER.debug("分区预建完成")

    async def _drop_expired_partitions(
        self, conn: asyncpg.Connection, table: str, retention_days: int
    ) -> None:
        """按保留期 DROP 老分区;retention_days=0 表示永久保留,不执行。

        只处理 <table>_YYYY_MM 命名的分区;分区月初早于保留窗口月初才删。
        """
        if retention_days <= 0:
            return
        import datetime as dt

        rows = await conn.fetch(_SQL_LIST_PARTITIONS, table)
        today = dt.datetime.now(dt.UTC).date()
        cutoff_month = (today - dt.timedelta(days=retention_days)).replace(day=1)
        for row in rows:
            name = str(row["partition_name"])
            if not _PARTITION_NAME_RE.match(name):
                continue
            suffix = name.rsplit("_", 2)[-2:]
            try:
                part_month = dt.datetime.strptime(f"{suffix[0]}-{suffix[1]}", "%Y-%m").date()
                part_month = part_month.replace(day=1)
            except ValueError:
                continue
            if part_month < cutoff_month:
                await conn.execute(f'DROP TABLE IF EXISTS "{name}"')
                LOGGER.info(
                    "已按保留期删除过期分区：%s（保留 %d 天）",
                    name,
                    retention_days,
                )

    async def _prune_idempotency_once(self) -> None:
        if self._idempotency_retention_days <= 0:
            return
        total = 0
        for pool in await self._target_pools():
            try:
                async with pool.acquire() as conn:
                    while True:
                        deleted = await conn.execute(
                            _SQL_PRUNE,
                            self._idempotency_retention_days,
                            _PRUNE_BATCH_SIZE,
                        )
                        count = _parse_deleted(deleted)
                        total += count
                        if count < _PRUNE_BATCH_SIZE:
                            break
            except Exception:
                LOGGER.exception("幂等键清理单库失败，跳过该库")
        if total:
            LOGGER.info("幂等键清理完成，删除 %d 行", total)

    def stop(self) -> None:
        self._running = False
        self._stop_event.set()


_SQL_ENSURE_TEMPLATE = """
DO $$
DECLARE
    m INT;
    month_start DATE;
    suffix TEXT;
BEGIN
    FOR m IN 0 .. GREATEST({months}, 0) LOOP
        month_start := date_trunc('month', now())::date
                       + (m || ' months')::interval;
        suffix := to_char(month_start, 'YYYY_MM');
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS agent_events_%s '
            'PARTITION OF agent_events FOR VALUES FROM (%L) TO (%L)',
            suffix, month_start, month_start + INTERVAL '1 month'
        );
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS usage_records_%s '
            'PARTITION OF usage_records FOR VALUES FROM (%L) TO (%L)',
            suffix, month_start, month_start + INTERVAL '1 month'
        );
    END LOOP;
END
$$
"""


def _build_ensure_sql(months: int) -> str:
    """月数只允许非负整数,杜绝 SQL 注入面后内插 DO 块。"""
    if not isinstance(months, int) or months < 0:
        raise ValueError("months 必须是非负整数")
    return _SQL_ENSURE_TEMPLATE.format(months=months)


_SQL_LIST_PARTITIONS = """
SELECT c.relname AS partition_name
FROM pg_inherits i
JOIN pg_class parent ON parent.oid = i.inhparent
JOIN pg_class c ON c.oid = i.inhrelid
WHERE parent.relname = $1
"""


def _parse_deleted(status: str) -> int:
    """解析 asyncpg execute 返回的 'DELETE n' 状态串。"""
    try:
        return int(status.rsplit(" ", 1)[-1])
    except (ValueError, IndexError):
        return 0
