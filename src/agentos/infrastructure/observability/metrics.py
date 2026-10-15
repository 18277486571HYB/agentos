"""进程内 Prometheus 指标注册表：仅用 stdlib，不引入 prometheus_client。

规则：
- 指标以 Prometheus 文本 exposition 格式输出（version 0.0.4）：
  每个指标先输出 # HELP / # TYPE，随后是样本行；标签按名称排序序列化。
- 全部线程/协程安全由 GIL + 单事件循环写入保证：指标只在请求处理路径
  和后台任务的循环内更新，无跨线程竞争。
- Histogram 用显式桶边界（秒），_sum/_count 与桶计数一并输出；
  桶必须含 +Inf（le="+Inf"）才能被 Prometheus 正确解析。
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any

_METRIC_NAME_OK = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_")
_LABEL_NAME_OK = _METRIC_NAME_OK


def _valid_name(name: str) -> bool:
    return bool(name) and all(ch in _METRIC_NAME_OK for ch in name)


def _valid_label_name(name: str) -> bool:
    return _valid_name(name) and not name.startswith("__") and not name[0].isdigit()


def _escape_label_value(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_labels(labels: dict[str, str]) -> str:
    if not labels:
        return ""
    parts = [
        f'{name}="{_escape_label_value(str(value))}"' for name, value in sorted(labels.items())
    ]
    return "{" + ",".join(parts) + "}"


@dataclass
class _Child:
    """一个标签组合的样本值。"""

    value: float = 0.0
    buckets: list[float] | None = None  # histogram 各桶的累计计数
    sum_value: float = 0.0
    count: int = 0


class Counter:
    """单调递增计数器。"""

    def __init__(self, name: str, help_text: str, label_names: tuple[str, ...] = ()) -> None:
        if not _valid_name(name):
            raise ValueError(f"非法指标名：{name}")
        self._name = name
        self._help = help_text
        self._label_names = label_names
        self._children: dict[tuple[str, ...], float] = {}
        self._lock = threading.Lock()

    def labels(self, **label_values: str) -> _CounterChild:
        return _CounterChild(self, self._to_key(label_values))

    def inc(self, amount: float = 1.0, *, key: tuple[str, ...] = ()) -> None:
        if amount < 0:
            raise ValueError("Counter 只能增加")
        with self._lock:
            self._children[key] = self._children.get(key, 0.0) + amount

    def _to_key(self, label_values: dict[str, str]) -> tuple[str, ...]:
        if sorted(label_values) != sorted(self._label_names):
            raise ValueError(f"标签不匹配：期望 {self._label_names}，得到 {sorted(label_values)}")
        return tuple(label_values[name] for name in self._label_names)

    def collect(self) -> list[str]:
        lines = [f"# HELP {self._name} {self._help}", f"# TYPE {self._name} counter"]
        with self._lock:
            items = sorted(self._children.items())
        for key, value in items:
            labels = dict(zip(self._label_names, key, strict=True))
            lines.append(f"{self._name}{_format_labels(labels)} {_format_number(value)}")
        return lines


class _CounterChild:
    def __init__(self, counter: Counter, key: tuple[str, ...]) -> None:
        self._counter = counter
        self._key = key

    def inc(self, amount: float = 1.0) -> None:
        self._counter.inc(amount, key=self._key)


class Gauge:
    """瞬时值（可增可减）。"""

    def __init__(self, name: str, help_text: str, label_names: tuple[str, ...] = ()) -> None:
        if not _valid_name(name):
            raise ValueError(f"非法指标名：{name}")
        self._name = name
        self._help = help_text
        self._label_names = label_names
        self._children: dict[tuple[str, ...], float] = {}
        self._lock = threading.Lock()

    def labels(self, **label_values: str) -> _GaugeChild:
        return _GaugeChild(self, self._to_key(label_values))

    def set(self, value: float, *, key: tuple[str, ...] = ()) -> None:
        with self._lock:
            self._children[key] = float(value)

    def inc(self, amount: float = 1.0, *, key: tuple[str, ...] = ()) -> None:
        with self._lock:
            self._children[key] = self._children.get(key, 0.0) + amount

    def dec(self, amount: float = 1.0, *, key: tuple[str, ...] = ()) -> None:
        self.inc(-amount, key=key)

    def _to_key(self, label_values: dict[str, str]) -> tuple[str, ...]:
        if sorted(label_values) != sorted(self._label_names):
            raise ValueError(f"标签不匹配：期望 {self._label_names}，得到 {sorted(label_values)}")
        return tuple(label_values[name] for name in self._label_names)

    def collect(self) -> list[str]:
        lines = [f"# HELP {self._name} {self._help}", f"# TYPE {self._name} gauge"]
        with self._lock:
            items = sorted(self._children.items())
        for key, value in items:
            labels = dict(zip(self._label_names, key, strict=True))
            lines.append(f"{self._name}{_format_labels(labels)} {_format_number(value)}")
        return lines


class _GaugeChild:
    def __init__(self, gauge: Gauge, key: tuple[str, ...]) -> None:
        self._gauge = gauge
        self._key = key

    def set(self, value: float) -> None:
        self._gauge.set(value, key=self._key)

    def inc(self, amount: float = 1.0) -> None:
        self._gauge.inc(amount, key=self._key)

    def dec(self, amount: float = 1.0) -> None:
        self._gauge.dec(amount, key=self._key)


@dataclass
class _HistogramState:
    children: dict[tuple[str, ...], _Child] = field(default_factory=dict)


class Histogram:
    """累积直方图：预定义桶边界（秒/字节等），输出桶计数 + sum + count。"""

    def __init__(
        self,
        name: str,
        help_text: str,
        buckets: tuple[float, ...],
        label_names: tuple[str, ...] = (),
    ) -> None:
        if not _valid_name(name):
            raise ValueError(f"非法指标名：{name}")
        self._name = name
        self._help = help_text
        self._buckets = tuple(sorted(set(buckets)))
        if self._buckets and self._buckets[-1] != float("inf"):
            self._buckets = self._buckets + (float("inf"),)
        self._label_names = label_names
        self._state = _HistogramState()
        self._lock = threading.Lock()

    def observe(self, value: float, *, key: tuple[str, ...] = ()) -> None:
        with self._lock:
            child = self._state.children.get(key)
            if child is None:
                child = _Child(buckets=[0.0] * len(self._buckets))
                self._state.children[key] = child
            assert child.buckets is not None
            child.sum_value += value
            child.count += 1
            # 只记入第一个容纳该值的桶；collect 时再做跨桶累积。
            for i, bound in enumerate(self._buckets):
                if value <= bound:
                    child.buckets[i] += 1
                    break

    def _to_key(self, label_values: dict[str, str]) -> tuple[str, ...]:
        if sorted(label_values) != sorted(self._label_names):
            raise ValueError(f"标签不匹配：期望 {self._label_names}，得到 {sorted(label_values)}")
        return tuple(label_values[name] for name in self._label_names)

    def observe_labeled(self, value: float, **label_values: str) -> None:
        self.observe(value, key=self._to_key(label_values))

    def collect(self) -> list[str]:
        lines = [f"# HELP {self._name} {self._help}", f"# TYPE {self._name} histogram"]
        with self._lock:
            items = sorted(self._state.children.items())
        for key, child in items:
            labels = dict(zip(self._label_names, key, strict=True))
            # 桶是累积的
            cumulative = 0.0
            for bound, count in zip(self._buckets, child.buckets or [], strict=True):
                cumulative += count
                le = "+Inf" if bound == float("inf") else _format_number(bound)
                bucket_labels = {**labels, "le": le}
                bucket_line = f"{self._name}_bucket{_format_labels(bucket_labels)}"
                lines.append(f"{bucket_line} {_format_number(cumulative)}")
            sum_line = f"{self._name}_sum{_format_labels(labels)}"
            lines.append(f"{sum_line} {_format_number(child.sum_value)}")
            count_line = f"{self._name}_count{_format_labels(labels)}"
            lines.append(f"{count_line} {_format_number(child.count)}")
        return lines


def _format_number(value: float) -> str:
    if value == int(value):
        return str(int(value))
    return repr(value)


class Registry:
    """收集全部指标并渲染 Prometheus 文本格式。"""

    def __init__(self) -> None:
        self._metrics: list[Counter | Gauge | Histogram] = []

    def register(self, metric: Counter | Gauge | Histogram) -> Counter | Gauge | Histogram:
        names = {m._name for m in self._metrics}  # noqa: SLF001 - 同模块内协作
        if metric._name in names:  # noqa: SLF001
            raise ValueError(f"指标已注册：{metric._name}")
        self._metrics.append(metric)
        return metric

    def render(self) -> str:
        lines: list[str] = []
        for metric in self._metrics:
            lines.extend(metric.collect())
        return "\n".join(lines) + "\n"


# ── AgentOS 全局指标 ─────────────────────────────────────────────

REGISTRY = Registry()

HTTP_REQUESTS_TOTAL = Counter(
    "agentos_http_requests_total",
    "HTTP 请求总数",
    label_names=("method", "path", "status"),
)
HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "agentos_http_request_duration_seconds",
    "HTTP 请求延迟（秒）",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
    label_names=("method", "path"),
)
HTTP_REQUESTS_IN_FLIGHT = Gauge(
    "agentos_http_requests_in_flight",
    "处理中的 HTTP 请求数",
)

REGISTRY.register(HTTP_REQUESTS_TOTAL)
REGISTRY.register(HTTP_REQUEST_DURATION_SECONDS)
REGISTRY.register(HTTP_REQUESTS_IN_FLIGHT)


class HttpMetricsMiddleware:
    """记录 HTTP 请求计数/延迟/进行中的 ASGI 中间件。

    path 用路由模板（如 /v1/sessions/{id}/tasks）而非实际路径，
    避免指标基数爆炸。
    """

    def __init__(self, app: object) -> None:
        self._app = app

    async def __call__(self, scope: dict[str, Any], receive: object, send: object) -> None:
        if scope["type"] != "http":
            await _call_app(self._app, scope, receive, send)
            return
        method = str(scope.get("method", ""))
        HTTP_REQUESTS_IN_FLIGHT.inc()
        status_holder: list[int] = [500]
        path_holder: list[str] = [str(scope.get("path", ""))]
        start = time.perf_counter()
        try:
            await self._send_with_status_tracking(
                scope, receive, send, status_holder, path_holder, method
            )
        finally:
            duration = time.perf_counter() - start
            HTTP_REQUESTS_IN_FLIGHT.dec()
            route = scope.get("route")
            path_template = getattr(route, "path", None) if route is not None else None
            path = path_template if isinstance(path_template, str) else path_holder[0]
            HTTP_REQUESTS_TOTAL.labels(method=method, path=path, status=str(status_holder[0])).inc()
            HTTP_REQUEST_DURATION_SECONDS.observe_labeled(duration, method=method, path=path)

    async def _send_with_status_tracking(
        self,
        scope: dict[str, Any],
        receive: object,
        send: object,
        status_holder: list[int],
        path_holder: list[str],
        method: str,
    ) -> None:
        async def send_wrapper(message: dict[str, Any]) -> None:
            if message.get("type") == "http.response.start":
                status_holder[0] = int(message.get("status", 500))
            if callable(send):
                await send(message)

        await _call_app(self._app, scope, receive, send_wrapper)


async def _call_app(app: object, scope: dict[str, Any], receive: object, send: object) -> None:
    await app(scope, receive, send)  # type: ignore[operator]
