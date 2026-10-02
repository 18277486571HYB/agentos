"""共享的进程生命周期辅助函数。"""

from __future__ import annotations

import asyncio
import logging
import signal
from collections.abc import Callable

LOGGER = logging.getLogger(__name__)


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

    logging.basicConfig(
        level=getattr(logging, level),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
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
