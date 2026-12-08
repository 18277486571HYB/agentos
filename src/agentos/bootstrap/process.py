"""共享的进程生命周期辅助函数。"""

from __future__ import annotations

import asyncio
import logging
import signal
from collections.abc import Callable
from typing import Any

from agentos.domain.trace_context import current_trace_id

LOGGER = logging.getLogger(__name__)
_LOG_RECORD_FACTORY_INSTALLED = False


def _install_trace_log_record_factory() -> None:
    """为所有新创建的日志记录默认注入 trace_id 字段，避免格式化缺键报错。"""
    global _LOG_RECORD_FACTORY_INSTALLED
    if _LOG_RECORD_FACTORY_INSTALLED:
        return
    previous_factory = logging.getLogRecordFactory()

    def _record_factory(*args: Any, **kwargs: Any) -> logging.LogRecord:
        record = previous_factory(*args, **kwargs)
        if not hasattr(record, "trace_id"):
            record.trace_id = current_trace_id() or "-"
        return record

    logging.setLogRecordFactory(_record_factory)
    _LOG_RECORD_FACTORY_INSTALLED = True


async def wait_for_shutdown(
    service_name: str,
    *,
    stop_event: asyncio.Event | None = None,
    install_signal_handlers: bool = True,
) -> None:
    """让进程持续运行，直到收到取消请求或终止信号。"""

    event = stop_event or asyncio.Event()
    loop = asyncio.get_running_loop()

    def request_stop() -> None:
        LOGGER.info("shutdown requested", extra={"service_name": service_name})
        event.set()

    if install_signal_handlers:
        for signum in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(signum, request_stop)
            except (NotImplementedError, RuntimeError):
                # Windows 事件循环和非主线程可能不支持信号处理器。
                LOGGER.debug("signal handler unavailable", extra={"signal": signum.name})

    LOGGER.info("process ready", extra={"service_name": service_name})
    try:
        await event.wait()
    finally:
        LOGGER.info("process stopped", extra={"service_name": service_name})


def configure_logging(level: str) -> None:
    """在启动阶段统一配置进程日志。"""
    _install_trace_log_record_factory()
    logging.basicConfig(
        level=getattr(logging, level),
        format="%(asctime)s %(levelname)s [trace=%(trace_id)s] %(name)s %(message)s",
    )


async def run_health_check(
    service_name: str,
    check: Callable[[], dict[str, str]],
    write: Callable[[str], None],
) -> None:
    """通过注入的输出函数写出一次健康检查结果。"""

    del service_name
    import json

    write(json.dumps(check(), ensure_ascii=False, sort_keys=True))
    await asyncio.sleep(0)
