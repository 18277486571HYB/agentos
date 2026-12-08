"""跨协程、跨进程链路追踪上下文（TraceId）。

规则：
- 只依赖 Python 标准库，不引入第三方追踪 SDK，允许被 Domain / Application /
  Runtime / Interface / Worker / Infrastructure 各层安全引用。
- 通过 contextvars 隔离并发请求与协程，退出作用域时严格 reset。
- 下游 HTTP / Outbox / RabbitMQ 消费端统一通过本模块读取或恢复当前 trace_id。
"""

from __future__ import annotations

import contextvars
import uuid
from collections.abc import Iterator, Mapping
from contextlib import contextmanager

TRACE_ID_HEADER = "X-Trace-Id"
_TRACEPARENT_HEADER = "traceparent"
_REQUEST_ID_HEADER = "X-Request-Id"

_current_trace_id: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "agentos_trace_id",
    default=None,
)


def current_trace_id() -> str | None:
    """返回当前协程绑定的 trace_id；未绑定时返回 None。"""
    return _current_trace_id.get()


def generate_trace_id() -> str:
    """生成紧凑的 32 位十六进制 trace_id。"""
    return uuid.uuid4().hex


def extract_trace_id(headers: Mapping[str, str]) -> str | None:
    """从 HTTP 请求头提取上游 trace_id。

    提取优先级：
    1. ``X-Trace-Id``（大小写无关）
    2. W3C ``traceparent`` 中的 trace-id 段（格式 ``version-traceid-parentid-flags``）
    3. ``X-Request-Id``（未显式传链路头时复用请求 ID）
    """
    normalized = {key.lower(): value.strip() for key, value in headers.items() if value}
    explicit = normalized.get(TRACE_ID_HEADER.lower())
    if explicit:
        return explicit

    traceparent = normalized.get(_TRACEPARENT_HEADER)
    if traceparent:
        parts = traceparent.split("-")
        if len(parts) >= 4 and len(parts[1]) == 32 and parts[1] != "0" * 32:
            return parts[1]

    request_id = normalized.get(_REQUEST_ID_HEADER.lower())
    return request_id or None


@contextmanager
def trace_scope(trace_id: str | None) -> Iterator[str | None]:
    """在当前异步任务或同步代码块中绑定 trace_id，退出时恢复原值。"""
    normalized = trace_id.strip() if isinstance(trace_id, str) and trace_id.strip() else None
    token = _current_trace_id.set(normalized)
    try:
        yield normalized
    finally:
        _current_trace_id.reset(token)
