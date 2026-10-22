"""可观测性查询的共享格式化层（内置 ops 工具与 MCP 端点共用）。

规则：
- 只依赖 domain 读模型与 stdlib，不访问数据库、不 import 基础设施。
- 数据库查询由调用方经 ``uow.admin_queries`` 完成；本模块只做参数规范化
  与「面向模型 / 面向调试者」的紧凑文本渲染。
- 输出必须可直接塞进工具结果：无 ANSI、无富文本，长字段显式标注截断。

为什么单独一层：内置插件 ``com.chatmov.builtin.ops`` 与 MCP ``/v1/mcp``
暴露同一批只读查询，若各写一份格式化逻辑，两边的截断阈值、分页提示和
字段顺序会漂移，排障时同一个问题会得到两种口径的答案。
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from typing import Any, TypeVar

from agentos.domain.admin_view import (
    AdminEventSummary,
    AdminPageView,
    AdminRunSummary,
    AdminSessionSummary,
    AdminTaskSummary,
)
from agentos.domain.event import AgentEvent
from agentos.domain.usage import UsageSummary

# 列表默认与上限：MCP / 工具调用一次最多拖 50 行，避免把租户库整表塞进模型上下文。
DEFAULT_LIST_LIMIT = 20
MAX_LIST_LIMIT = 50
# 事件详情 payload 默认与上限：工具结果要能放下一份完整报错栈，但不能无界。
DEFAULT_EVENT_PAYLOAD_CHARS = 4000
MAX_EVENT_PAYLOAD_CHARS = 20000
# 任务错误信息保留上限：堆栈开头通常足以定位原因，尾部多为重复帧。
MAX_ERROR_CHARS = 400

_RELATIVE_WINDOW = re.compile(r"^(\d+)([mhd])$")
_TPage = TypeVar("_TPage")


def clamp_limit(value: Any, *, default: int = DEFAULT_LIST_LIMIT) -> int:
    """把模型给的数量收敛到 [1, MAX_LIST_LIMIT]；非法值回落默认。"""
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return max(1, min(parsed, MAX_LIST_LIMIT))


def clamp_offset(value: Any) -> int:
    """分页偏移只接受非负整数。"""
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return 0


def clamp_payload_chars(value: Any) -> int:
    """事件详情 payload 截断长度。"""
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return DEFAULT_EVENT_PAYLOAD_CHARS
    return max(200, min(parsed, MAX_EVENT_PAYLOAD_CHARS))


def clamp_model_limit(value: Any, *, default: int = 10) -> int:
    """按模型明细条数：默认 10，上限 20，避免把整张模型表塞进上下文。"""
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return max(1, min(parsed, 20))


def parse_time_bound(value: Any, *, now: datetime | None = None) -> datetime | None:
    """解析时间过滤参数。

    支持三种写法，都是模型排障时的高频表达：
    - ISO 8601：``2026-10-19T10:00:00Z`` / ``2026-10-19T18:00:00+08:00``
    - 纯日期：``2026-10-19``（当天 00:00 UTC）
    - 相对窗口：``15m`` / ``2h`` / ``3d``（当前时间往前推）

    无法解析时返回 None（视为不过滤），而不是抛错——工具调用因一个过滤
    参数写错而整体失败，会让模型丢掉已经查到的上下文。
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    text = str(value).strip()
    if not text:
        return None
    relative = _RELATIVE_WINDOW.match(text)
    if relative is not None:
        amount = int(relative.group(1))
        unit = relative.group(2)
        delta = {
            "m": timedelta(minutes=amount),
            "h": timedelta(hours=amount),
            "d": timedelta(days=amount),
        }[unit]
        return (now or datetime.now(UTC)) - delta
    normalized = text.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed


def format_time(value: datetime | None) -> str:
    """统一 UTC ISO 8601（秒精度），便于跨时区阅读与日志比对。"""
    if value is None:
        return "—"
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).isoformat(timespec="seconds")


def _truncate(text: str, limit: int) -> str:
    """超长文本截断并标注原长，避免模型误以为内容到此为止。"""
    if len(text) <= limit:
        return text
    return f"{text[:limit]}…（已截断，原长 {len(text)} 字符）"


def _page_footer(page: AdminPageView[_TPage], *, offset: int) -> str:
    """分页尾注：告诉模型还有没有下一页、从哪里继续。"""
    shown_end = offset + len(page.items)
    if page.total > shown_end:
        remaining = page.total - shown_end
        return (
            f"\n共 {page.total} 条，当前 offset={offset}，还有 {remaining} 条；"
            f"用 offset={shown_end} 继续。"
        )
    return f"\n共 {page.total} 条，已到末页。"


def _empty(kind: str) -> str:
    return f"未找到匹配的{kind}（共 0 条）。"


def format_events_page(
    page: AdminPageView[AdminEventSummary],
    *,
    offset: int,
    include_payload: bool = False,
) -> str:
    """事件列表：时间、类型、事件 ID、会话、序号；payload 仅给长度。

    默认不渲染 payload 预览。列表项塞预览是当前上下文膨胀的最大来源
    （每条最多 512 字符，25 条就超过 13K），而排障只需要知道「哪条值得看」；
    要正文的模型可以按 event_id 调 ops.get_event 精确取一次。
    """
    if not page.items:
        return _empty("事件") + _hint_events()
    lines = [f"事件 {len(page.items)} 条（共 {page.total} 条）："]
    for index, item in enumerate(page.items, start=1):
        size = item.payload_size or len(item.payload_preview)
        lines.append(
            f"[{index}] {format_time(item.occurred_at)} type={item.event_type} "
            f"event_id={item.id} session_id={item.session_id} seq={item.sequence} "
            f"payload_chars={size}"
        )
        if include_payload:
            preview = item.payload_preview.strip() or "{}"
            lines.append(f"    payload: {_truncate(preview, 512)}")
    footer = _page_footer(page, offset=offset)
    if not include_payload:
        footer += "\n需要某条事件的完整 payload 时用 ops.get_event（传 event_id）。"
    return "\n".join(lines) + footer


def format_event_detail(event: AgentEvent, *, max_chars: int) -> str:
    """单条事件的完整 payload（按 max_chars 截断）。"""
    payload_text = json.dumps(event.payload, ensure_ascii=False, sort_keys=False)
    return (
        f"事件详情：\n"
        f"event_id={event.id}\n"
        f"type={event.event_type.value}\n"
        f"session_id={event.session_id}\n"
        f"task_id={event.task_id or '—'}\n"
        f"sequence={event.sequence}\n"
        f"step_index={event.step_index if event.step_index is not None else '—'}\n"
        f"correlation_id={event.correlation_id or '—'}\n"
        f"occurred_at={format_time(event.occurred_at)}\n"
        f"payload:\n{_truncate(payload_text, max_chars)}"
    )


def format_tasks_page(
    page: AdminPageView[AdminTaskSummary],
    *,
    offset: int,
    include_preview: bool = False,
) -> str:
    """任务列表：状态与错误优先，便于直接判断失败原因。

    输入/输出预览默认不渲染：每条任务最多带 400 字符预览，翻两页就能把
    上下文预算吃光，而排障通常只需要状态与错误原因。错误信息始终保留并
    截断——它是「为什么失败」的唯一答案，砍掉就得让模型再查一次。
    """
    if not page.items:
        return _empty("任务") + _hint_tasks()
    lines = [f"任务 {len(page.items)} 条（共 {page.total} 条）："]
    for index, item in enumerate(page.items, start=1):
        lines.append(
            f"[{index}] task_id={item.id} status={item.status} session_id={item.session_id} "
            f"run_id={item.agent_run_id or '—'} created={format_time(item.created_at)} "
            f"finished={format_time(item.finished_at)}"
        )
        if item.error_message:
            lines.append(f"    error: {_truncate(item.error_message.strip(), MAX_ERROR_CHARS)}")
        if include_preview:
            if item.input_preview:
                lines.append(f"    input: {_truncate(item.input_preview.strip(), 200)}")
            if item.output_preview:
                lines.append(f"    output: {_truncate(item.output_preview.strip(), 200)}")
    return "\n".join(lines) + _page_footer(page, offset=offset)


def format_sessions_page(page: AdminPageView[AdminSessionSummary], *, offset: int) -> str:
    """会话列表。"""
    if not page.items:
        return _empty("会话") + _hint_sessions()
    lines = [f"会话 {len(page.items)} 个（共 {page.total} 个）："]
    for index, item in enumerate(page.items, start=1):
        lines.append(
            f"[{index}] session_id={item.id} status={item.status} user_id={item.user_id} "
            f"title={item.title or '—'} created={format_time(item.created_at)} "
            f"updated={format_time(item.updated_at)}"
        )
    return "\n".join(lines) + _page_footer(page, offset=offset)


def format_runs_page(page: AdminPageView[AdminRunSummary], *, offset: int) -> str:
    """运行记录列表。"""
    if not page.items:
        return _empty("运行记录") + _hint_runs()
    lines = [f"运行记录 {len(page.items)} 条（共 {page.total} 条）："]
    for index, item in enumerate(page.items, start=1):
        metadata = json.dumps(item.metadata, ensure_ascii=False, sort_keys=False)
        lines.append(
            f"[{index}] run_id={item.id} agent_id={item.agent_id} status={item.status} "
            f"created={format_time(item.created_at)} finished={format_time(item.finished_at)}"
        )
        if item.metadata:
            lines.append(f"    metadata: {_truncate(metadata, 512)}")
    return "\n".join(lines) + _page_footer(page, offset=offset)


def format_usage_summary(summary: UsageSummary) -> str:
    """用量总账：token / 工具调用 / 费用，并给出按模型的费用明细。

    费用口径写进结果：只累加已由成本对账确认的 ``llm_cost``；窗口内仍未
    取到费用的调用单独计数，提示金额可能偏低。
    """
    header = [
        f"用量汇总（租户 {summary.tenant_id}，自 {format_time(summary.since)}）：",
        f"  输入 token: {summary.input_tokens}",
        f"  输出 token: {summary.output_tokens}",
        f"  合计 token: {summary.total_tokens}",
        f"  工具调用: {summary.tool_calls}",
        f"  费用: {summary.cost_micro_usd} 微美元（≈ {summary.cost_usd:.6f} 美元，"
        f"已确认 {summary.cost_records} 笔）",
        f"  涉及模型: {summary.model_count} 个；明细记录 {summary.record_count} 条",
    ]
    if summary.unresolved_cost_records:
        header.append(
            f"  注意: {summary.unresolved_cost_records} 笔调用尚未取到权威费用，"
            "上述金额可能偏低（可在事件流中查看 usage_cost_unresolved）。"
        )
    if not summary.models:
        return "\n".join(header) + "\n\n无模型级明细（窗口内没有带 model_id 的用量）。"
    lines = list(header)
    lines.append("\n按模型（费用倒序）：")
    for index, item in enumerate(summary.models, start=1):
        lines.append(
            f"[{index}] model={item.model_id} input={item.input_tokens} "
            f"output={item.output_tokens} total={item.total_tokens} "
            f"cost_micro_usd={item.cost_micro_usd}"
        )
        if item.unresolved_cost_records:
            lines.append(f"    未确认费用: {item.unresolved_cost_records} 笔")
    return "\n".join(lines)


# 空结果提示：模型第一次查询没命中时，最常见的下一步是换个过滤条件，
# 把这些提示直接写进结果，比让它凭猜测重试更省一轮。
def _hint_events() -> str:
    return (
        "\n提示：可放宽时间范围（如 since=24h）、去掉 event_type/keyword，"
        "或先查 ops.list_failed_tasks。"
    )


def _hint_tasks() -> str:
    return "\n提示：可去掉 status 过滤，或先用 ops.list_sessions 确认 session_id。"


def _hint_sessions() -> str:
    return "\n提示：可去掉 status 过滤；会话按创建时间倒序返回。"


def _hint_runs() -> str:
    return "\n提示：可去掉 status 过滤，或按 session_id 缩小范围。"
