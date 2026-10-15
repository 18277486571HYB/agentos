"""/metrics 可观测性单元测试：注册表文本格式 + 业务投影渲染 + 中间件计数。

不触真实数据库：pool 为 None 的分支（仅运行时段）与假 rows 的渲染逻辑。
"""

from __future__ import annotations

from agentos.infrastructure.observability import metrics as metrics_module
from agentos.infrastructure.observability.metrics import (
    Counter,
    Gauge,
    Histogram,
    Registry,
)
from agentos.interface.routes.metrics import _render_business_rows


def test_counter_renders_prometheus_text() -> None:
    counter = Counter("test_requests_total", "测试计数", ("method",))
    counter.labels(method="GET").inc()
    counter.labels(method="GET").inc(2)
    counter.labels(method="POST").inc(1)

    lines = counter.collect()
    assert lines[0] == "# HELP test_requests_total 测试计数"
    assert lines[1] == "# TYPE test_requests_total counter"
    assert 'test_requests_total{method="GET"} 3' in lines
    assert 'test_requests_total{method="POST"} 1' in lines


def test_histogram_renders_buckets_sum_count() -> None:
    hist = Histogram(
        "test_latency_seconds",
        "延迟",
        buckets=(0.1, 1.0),
    )
    hist.observe(0.05)
    hist.observe(0.5)
    hist.observe(5.0)  # 超出最大有限桶，只进 +Inf

    lines = hist.collect()
    # 桶必须含 +Inf，且累积单调
    assert 'test_latency_seconds_bucket{le="0.1"} 1' in lines
    assert 'test_latency_seconds_bucket{le="1"} 2' in lines
    assert 'test_latency_seconds_bucket{le="+Inf"} 3' in lines
    assert "test_latency_seconds_sum 5.55" in lines
    assert "test_latency_seconds_count 3" in lines


def test_gauge_inc_dec() -> None:
    gauge = Gauge("test_in_flight", "进行中")
    gauge.inc()
    gauge.inc()
    gauge.dec()
    assert "test_in_flight 1" in gauge.collect()


def test_registry_rejects_duplicate_names() -> None:
    registry = Registry()
    registry.register(Counter("dup_total", "一"))
    import pytest

    with pytest.raises(ValueError, match="已注册"):
        registry.register(Counter("dup_total", "二"))


def test_label_value_escaping() -> None:
    counter = Counter("test_esc_total", "转义", ("path",))
    counter.labels(path='a"b\\c\nd').inc()
    rendered = "\n".join(counter.collect())
    assert 'path="a\\"b\\\\c\\nd"' in rendered


def test_business_rows_render_gauges_and_counters() -> None:
    rows = [
        {"metric": "outbox_pending", "label": "", "value": 3},
        {"metric": "tasks_by_status", "label": "running", "value": 2},
        {"metric": "tasks_by_status", "label": "completed", "value": 10},
        {"metric": "cost_unresolved_total", "label": "", "value": 1},
    ]
    lines = _render_business_rows(rows)
    text = "\n".join(lines)
    assert "# TYPE agentos_outbox_pending gauge" in text
    assert "agentos_outbox_pending 3" in text
    assert 'agentos_tasks_by_status{status="running"} 2' in text
    assert 'agentos_tasks_by_status{status="completed"} 10' in text
    assert "# TYPE agentos_cost_unresolved_total counter" in text


def test_middleware_counts_request(tmp_path):  # type: ignore[no-untyped-def]
    """纯 ASGI 中间件对一次 http 请求记录计数/延迟/进行中归零。"""
    import anyio

    class _Route:
        path = "/v1/test/{id}"

    class _FakeApp:
        def __init__(self) -> None:
            self.called = False

        async def __call__(self, scope, receive, send):  # type: ignore[no-untyped-def]
            self.called = True
            scope["route"] = _Route()
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"ok"})

    requests_before = _collect_value("agentos_http_requests_total")
    middleware = metrics_module.HttpMetricsMiddleware(_FakeApp())

    async def run() -> None:
        scope: dict[str, object] = {"type": "http", "method": "GET", "path": "/v1/test/abc"}
        messages: list[dict[str, object]] = []

        async def receive() -> dict[str, object]:
            return {"type": "http.request", "body": b""}

        async def send(message: dict[str, object]) -> None:
            messages.append(message)

        await middleware(scope, receive, send)
        assert messages[0]["status"] == 200

    anyio.run(run)

    text = metrics_module.REGISTRY.render()
    requests_after = _count_samples(text, "agentos_http_requests_total")
    assert requests_after == requests_before + 1
    assert 'agentos_http_requests_total{method="GET",path="/v1/test/{id}",status="200"}' in text


def _collect_value(name: str) -> int:
    return _count_samples(metrics_module.REGISTRY.render(), name)


def _count_samples(text: str, name: str) -> int:
    return sum(
        1
        for line in text.splitlines()
        if line.startswith(name + " ") or (name + "{" in line)
    )
