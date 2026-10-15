"""CostReconciler：异步把 New API 的权威费用补齐到用量账本。

为什么异步：
- 模型调用路径绝不因费用回查而增加延迟；token 计数在推理返回时即时上报，
  权威费用随后由本任务按 request_id 回查 New API 日志补齐。
- DB 即队列：候选来自 ``usage_records`` 中「已结算 token、尚未写 llm_cost」的行，
  无需额外表或消息中间件；多实例并行安全（幂等约束 + ON CONFLICT DO NOTHING）。

每轮对每个候选调用：
1. 用 request_id 回查 New API 日志，得到 quota → micro_usd（权威值）。
2. 同一事务内写入一条 category=llm_cost 的费用记录（幂等键 cost:<request_id>）。
3. 追加一条 cost_status=final 的 usage_recorded 事件，把费用随事件流回推给客户端。

失败收敛（避免永久 pending）：
- 超过对账窗口（window_seconds，默认 1800s）仍未取到权威费用的调用，
  每轮由过期清扫写入一条 category=llm_cost_unresolved 的**终态标记**并
  补发 cost_status=unresolved 事件：费用显式「未知」，绝不伪造为 0。
- 已写入 llm_cost 或 llm_cost_unresolved 的调用不再进入任何候选，
  账本收敛，业务侧可按 category 精确区分「已计费 / 费用未知」。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

from agentos.domain.event import AgentEvent, EventType
from agentos.domain.usage import CostReconciliationItem, UsageCategory, UsageRecord

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork
    from agentos.infrastructure.http.new_api_log_cost_lookup import NewApiLogCostLookup

LOGGER = logging.getLogger(__name__)

_DEFAULT_BATCH_SIZE = 50
_DEFAULT_INTERVAL_SECONDS = 5.0
_DEFAULT_WINDOW_SECONDS = 1800.0


class CostReconciler:
    """轮询未结算费用的模型调用，回查 New API 后写入 llm_cost 并回推事件。"""

    def __init__(
        self,
        *,
        uow_factory: Callable[[], UnitOfWork],
        cost_lookup: NewApiLogCostLookup,
        batch_size: int = _DEFAULT_BATCH_SIZE,
        interval_seconds: float = _DEFAULT_INTERVAL_SECONDS,
        window_seconds: float = _DEFAULT_WINDOW_SECONDS,
        control_uow_factory: Callable[[], UnitOfWork] | None = None,
        scan_uow_factories_provider: Callable[[], Awaitable[list[Callable[[], UnitOfWork]]]]
        | None = None,
    ) -> None:
        if batch_size <= 0:
            raise ValueError("batch_size 必须大于 0")
        if interval_seconds <= 0:
            raise ValueError("interval_seconds 必须大于 0")
        if window_seconds <= 0:
            raise ValueError("window_seconds 必须大于 0")
        self._uow_factory = uow_factory
        # 扫描候选（跨租户全局查询）走控制通道；未注入时回落主 UoW 工厂
        # （本地单超级用户连接不受 RLS 约束，行为不变）。
        self._control_uow_factory = control_uow_factory or uow_factory
        # 多库部署：按租户库扇出扫描；未提供时维持单库行为。
        self._scan_uow_factories_provider = scan_uow_factories_provider
        self._cost_lookup = cost_lookup
        self._batch_size = batch_size
        self._interval = interval_seconds
        self._window_seconds = window_seconds
        self._stop_event = asyncio.Event()
        self._running = False

    async def run_forever(self) -> None:
        """持续对账，直到收到停止信号。"""
        self._running = True
        LOGGER.info("CostReconciler 启动，interval=%.1fs", self._interval)
        while self._running:
            try:
                processed = await self.reconcile_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                LOGGER.exception("CostReconciler 单轮对账异常，等待后重试")
                processed = 0
            # 有待处理项时立即继续；否则按间隔休眠（可被 stop 唤醒）。
            if processed == 0:
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=self._interval)
                except TimeoutError:
                    pass
        LOGGER.info("CostReconciler 已停止")

    async def reconcile_once(self) -> int:
        """对账一批候选并清扫过期项，返回本轮写入终态记录的数量。"""
        # 多库部署：逐租户库执行扫描+对账；单库模式 provider 为 None。
        if self._scan_uow_factories_provider is not None:
            processed = 0
            factories: list[Callable[[], UnitOfWork]] = (
                await self._scan_uow_factories_provider()
            )
            for uow_factory in factories:
                try:
                    processed += await self._reconcile_once_in(uow_factory)
                except Exception:
                    LOGGER.exception("CostReconciler 单库对账异常，跳过该库")
            return processed
        return await self._reconcile_once_in(self._control_uow_factory)

    async def _reconcile_once_in(
        self, scan_uow_factory: Callable[[], UnitOfWork]
    ) -> int:
        await self._expire_stale_in(scan_uow_factory)
        items = await self._load_pending_in(scan_uow_factory)
        processed = 0
        for item in items:
            if await self._reconcile_one(item):
                processed += 1
        return processed

    async def _load_pending_in(
        self, scan_uow_factory: Callable[[], UnitOfWork]
    ) -> list[CostReconciliationItem]:
        uow = scan_uow_factory()
        async with uow as active:
            return await active.usage.list_pending_cost(
                limit=self._batch_size, window_seconds=self._window_seconds
            )

    async def _expire_stale_in(
        self, scan_uow_factory: Callable[[], UnitOfWork]
    ) -> int:
        """把窗口外仍无权威费用的调用标记为 llm_cost_unresolved（终态收敛）。"""
        uow = scan_uow_factory()
        async with uow as active:
            expired = await active.usage.list_expired_cost(
                limit=self._batch_size, window_seconds=self._window_seconds
            )
        if not expired:
            return 0
        for item in expired:
            await self._mark_unresolved(item)
        LOGGER.warning(
            "成本对账窗口已过，%d 次模型调用标记为费用未知（llm_cost_unresolved）",
            len(expired),
            extra={
                "window_seconds": self._window_seconds,
                "oldest_correlation_id": expired[0].correlation_id,
                "newest_correlation_id": expired[-1].correlation_id,
            },
        )
        return len(expired)

    async def _mark_unresolved(self, item: CostReconciliationItem) -> None:
        """写入放弃标记并发 cost_status=unresolved 事件（费用未知，不伪造为 0）。"""
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        uow = self._uow_factory()
        with tenant_scope(item.tenant_id):
            async with uow as active:
                await active.usage.save(
                    UsageRecord.create(
                        tenant_id=item.tenant_id,
                        agent_id=item.agent_id,
                        category=UsageCategory.LLM_COST_UNRESOLVED,
                        quantity=1,
                        session_id=item.session_id,
                        task_id=item.task_id,
                        run_id=item.run_id,
                        model_id=item.model_id,
                        unit_cost_micro_usd=0,
                        correlation_id=item.correlation_id,
                        metadata={
                            "new_api_request_id": item.request_id,
                            "total_tokens": item.total_tokens,
                            "source": "new_api_log",
                            "reason": "reconciliation_window_expired",
                        },
                    )
                )
                if item.session_id is not None:
                    await active.events.append(
                        AgentEvent.create(
                            tenant_id=item.tenant_id,
                            session_id=item.session_id,
                            event_type=EventType.USAGE_RECORDED,
                            task_id=item.task_id,
                            step_index=item.step_index,
                            correlation_id=item.correlation_id,
                            payload={
                                "cost_status": "unresolved",
                                "model_id": item.model_id,
                                "input_tokens": item.input_tokens,
                                "output_tokens": item.output_tokens,
                                "total_tokens": item.total_tokens,
                                "cost_micro_usd": None,
                                "currency": "USD",
                                "new_api_request_id": item.request_id,
                            },
                        )
                    )
                await active.commit()

    async def _reconcile_one(self, item: CostReconciliationItem) -> bool:
        if not item.request_id:
            return False
        cost_micro_usd = await self._cost_lookup.lookup_cost_micro_usd(item.request_id)
        if cost_micro_usd is None:
            # 日志尚未产生或接口不可用；下一轮重试（受 30 分钟窗口约束）。
            return False
        await self._record_cost(item, cost_micro_usd)
        return True

    async def _record_cost(self, item: CostReconciliationItem, cost_micro_usd: int) -> None:
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        uow = self._uow_factory()
        with tenant_scope(item.tenant_id):
            async with uow as active:
                await active.usage.save(
                    UsageRecord.create(
                        tenant_id=item.tenant_id,
                        agent_id=item.agent_id,
                        category=UsageCategory.LLM_COST,
                        quantity=1,
                        session_id=item.session_id,
                        task_id=item.task_id,
                        run_id=item.run_id,
                        model_id=item.model_id,
                        unit_cost_micro_usd=cost_micro_usd,
                        correlation_id=item.correlation_id,
                        metadata={
                            "new_api_request_id": item.request_id,
                            "total_tokens": item.total_tokens,
                            "source": "new_api_log",
                        },
                    )
                )
                if item.session_id is not None:
                    await active.events.append(
                        AgentEvent.create(
                            tenant_id=item.tenant_id,
                            session_id=item.session_id,
                            event_type=EventType.USAGE_RECORDED,
                            task_id=item.task_id,
                            step_index=item.step_index,
                            correlation_id=item.correlation_id,
                            payload={
                                "cost_status": "final",
                                "model_id": item.model_id,
                                "input_tokens": item.input_tokens,
                                "output_tokens": item.output_tokens,
                                "total_tokens": item.total_tokens,
                                "cost_micro_usd": cost_micro_usd,
                                "currency": "USD",
                                "new_api_request_id": item.request_id,
                            },
                        )
                    )
                await active.commit()
        LOGGER.info(
            "模型调用费用已对账",
            extra={
                "correlation_id": item.correlation_id,
                "cost_micro_usd": cost_micro_usd,
                "new_api_request_id": item.request_id,
            },
        )

    def stop(self) -> None:
        """请求停止并立即唤醒等待中的循环。"""
        self._running = False
        self._stop_event.set()
