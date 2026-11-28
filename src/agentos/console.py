"""本地 AgentOS Console：提交问题并检查正式上下文。"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Protocol, cast

import asyncpg  # type: ignore[import-untyped]

from agentos.application.context_engine import ContextEngine
from agentos.application.context_inspection_service import (
    ContextInspection,
    ContextInspectionService,
)
from agentos.application.task_service import TaskApplicationService
from agentos.bootstrap.config import AppConfig, ConfigurationError
from agentos.domain.errors import AgentOSError
from agentos.domain.loop import LoopConfig, ModelMessage
from agentos.domain.ports import EventStore, UnitOfWork
from agentos.domain.runtime_policy import parse_runtime_policy
from agentos.domain.task import Task, TaskStatus
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

_TERMINAL_STATUSES = frozenset({TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED})


class _AsyncClose(Protocol):
    async def close(self) -> None: ...


class _AsyncCloseWithAclose(Protocol):
    async def aclose(self) -> None: ...


class ConsoleError(RuntimeError):
    """Console 调试参数或依赖不可用。"""


@dataclass(slots=True)
class _ConsoleRuntime:
    """Console 持有的长生命周期资源。"""

    pool: asyncpg.Pool
    uow_factory: Callable[[], UnitOfWork]
    context_engine_factory: Callable[[EventStore], ContextEngine]
    http_client: _AsyncCloseWithAclose | None
    es_client: _AsyncClose | None

    async def close(self) -> None:
        """按 API 组合根的顺序释放资源。"""
        await self.pool.close()
        if self.es_client is not None:
            await self.es_client.close()
        if self.http_client is not None:
            await self.http_client.aclose()


def _load_local_env() -> None:
    """加载仓库根目录 `.env`，但不覆盖调用方显式设置的变量。"""
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    env_file = Path(__file__).resolve().parents[2] / ".env"
    if env_file.exists():
        load_dotenv(env_file, override=False)


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("必须是正整数") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError("必须是正整数")
    return parsed


def _nonnegative_float(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("必须是非负数") from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError("必须是非负数")
    return parsed


def _context_window_tokens(value: str) -> int:
    parsed = _positive_int(value)
    if parsed < 4096:
        raise argparse.ArgumentTypeError("模型上下文窗口必须至少为 4096 token")
    return parsed


def _add_session_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--tenant-id", required=True, help="租户标识，仅用于本地/测试调试")
    parser.add_argument("--session-id", required=True, type=uuid.UUID, help="Session UUID")


def _add_context_args(parser: argparse.ArgumentParser) -> None:
    _add_session_args(parser)
    parser.add_argument("--query", required=True, help="用于历史上下文召回的查询文本")
    parser.add_argument("--top-k", type=_positive_int, help="覆盖历史召回数量")
    parser.add_argument("--recent-turns", type=_positive_int, help="覆盖最近对话轮数")
    parser.add_argument(
        "--context-window-tokens",
        type=_context_window_tokens,
        help="覆盖模型上下文窗口（token）",
    )
    parser.add_argument(
        "--output",
        choices=("text", "json"),
        default="text",
        help="输出格式，默认 text",
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="AgentOS 本地 Console：提交问题并查看正式 ContextEngine 上下文。"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    ask = subparsers.add_parser("ask", help="向已有 Session 提交一个正式 Task")
    _add_session_args(ask)
    ask.add_argument("question", help="用户问题")
    ask.add_argument(
        "--wait-seconds",
        type=_nonnegative_float,
        default=0.0,
        help="等待 Worker 执行的秒数；0 表示只提交不等待",
    )
    ask.add_argument(
        "--show-context",
        action="store_true",
        help="提交后使用正式 ContextEngine 输出当前上下文",
    )
    ask.add_argument("--top-k", type=_positive_int, help="覆盖历史召回数量")
    ask.add_argument("--recent-turns", type=_positive_int, help="覆盖最近对话轮数")
    ask.add_argument(
        "--context-window-tokens", type=_context_window_tokens, help="覆盖模型上下文窗口（token）"
    )
    ask.add_argument("--output", choices=("text", "json"), default="text")

    context = subparsers.add_parser("context", help="查看正式 ContextEngine 构造的上下文")
    _add_context_args(context)
    return parser


async def _open_runtime(config: AppConfig) -> _ConsoleRuntime:
    if config.environment not in {"local", "test"}:
        raise ConsoleError("Console 调试仅允许在 AGENTOS_ENVIRONMENT=local 或 test 下运行")
    if not config.database_url:
        raise ConsoleError("未配置 AGENTOS_DATABASE_URL，无法打开 Console 数据库连接")

    try:
        pool = await asyncpg.create_pool(
            config.database_url,
            min_size=config.database_pool_min,
            max_size=config.database_pool_max,
            command_timeout=30,
        )
    except Exception as exc:
        raise ConsoleError("PostgreSQL 连接失败，请检查本地数据库配置") from exc

    try:
        from agentos.bootstrap.api_factory import _build_production_context_adapters
        from agentos.bootstrap.tenant_routing import build_tenant_pool_manager

        tenant_pools = build_tenant_pool_manager(config, main_pool=pool, control_pool=pool)

        (
            retriever,
            compressor,
            usage_recorder,
            http_client,
            es_client,
            context_event_reader,
        ) = await _build_production_context_adapters(config, pool, tenant_pools.pool_for_current)

        def context_engine_factory(event_store: EventStore) -> ContextEngine:
            return ContextEngine(
                event_reader=context_event_reader,
                event_writer=event_store,
                retriever=retriever,
                compressor=compressor,
                usage_recorder=usage_recorder,
                compressor_model=config.compressor_model,
            )

        return _ConsoleRuntime(
            pool=pool,
            uow_factory=cast(
                Callable[[], UnitOfWork], lambda: PostgresUnitOfWork(tenant_pools.pool_for_current)
            ),
            context_engine_factory=context_engine_factory,
            http_client=cast(_AsyncCloseWithAclose, http_client),
            es_client=cast(_AsyncClose, es_client),
        )
    except Exception as exc:
        await pool.close()
        raise ConsoleError(
            "上下文适配器初始化失败，请检查本地 Elasticsearch、New API、Embedding 和 Rerank 配置"
        ) from exc


def _loop_config(
    config: AppConfig,
    session_config: dict[str, object],
    args: argparse.Namespace,
) -> LoopConfig:
    """按 Worker 的同一套规则解析 runtime_policy，再叠加 CLI 覆盖值。"""
    runtime_value = session_config.get("runtime_policy", {})
    base = LoopConfig(
        context_window_tokens=config.context_window_tokens,
        context_retrieval_top_k=config.context_retrieval_top_k,
        context_recent_window=config.context_recent_turns,
    )
    try:
        loop_config = parse_runtime_policy(runtime_value, base=base)
        overrides: dict[str, object] = {}
        if args.context_window_tokens:
            overrides["context_window_tokens"] = args.context_window_tokens
        if args.top_k:
            overrides["context_retrieval_top_k"] = args.top_k
        if args.recent_turns:
            overrides["context_recent_window"] = args.recent_turns
        return replace(loop_config, **overrides) if overrides else loop_config
    except (TypeError, ValueError) as exc:
        raise ConsoleError(f"Session runtime_policy 中的上下文配置无效：{exc}") from exc


async def _inspect_context(
    runtime: _ConsoleRuntime,
    config: AppConfig,
    *,
    tenant_id: str,
    session_id: uuid.UUID,
    query: str,
    args: argparse.Namespace,
) -> ContextInspection:
    service = ContextInspectionService(
        runtime.uow_factory,
        runtime.context_engine_factory,
    )
    # RLS 配合：上下文检查的数据库访问绑定到指定租户。
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    with tenant_scope(tenant_id):
        session = await service.get_session(tenant_id=tenant_id, session_id=session_id)
        loop_config = _loop_config(config, session.config, args)
        return await service.inspect(
            tenant_id=tenant_id,
            session_id=session_id,
            query=query,
            loop_config=loop_config,
        )


def _message_dict(index: int, message: ModelMessage) -> dict[str, object]:
    return {
        "index": index,
        "role": message.role.value,
        "content": message.content,
        "tool_call_id": message.tool_call_id,
    }


def _context_dict(context: ContextInspection) -> dict[str, object]:
    messages = [_message_dict(index, message) for index, message in enumerate(context.messages)]
    return {
        "session_id": str(context.session_id),
        "query": context.query,
        "message_count": len(messages),
        "messages": messages,
    }


def _task_dict(task: Task, *, timed_out: bool = False) -> dict[str, object]:
    result: dict[str, object] = {
        "task_id": str(task.id),
        "session_id": str(task.session_id),
        "status": task.status.value,
        "output_message": task.output_message,
        "error_message": task.error_message,
    }
    if timed_out:
        result["wait_timed_out"] = True
    return result


async def _wait_for_task(
    runtime: _ConsoleRuntime,
    *,
    tenant_id: str,
    task: Task,
    wait_seconds: float,
) -> tuple[Task, bool]:
    if wait_seconds <= 0 or task.is_terminal:
        return task, False
    deadline = asyncio.get_running_loop().time() + wait_seconds
    while True:
        current = await TaskApplicationService(runtime.uow_factory()).get_task(
            tenant_id=tenant_id,
            task_id=task.id,
        )
        if current.status in _TERMINAL_STATUSES:
            return current, False
        if asyncio.get_running_loop().time() >= deadline:
            return current, True
        await asyncio.sleep(0.25)


async def _run_context(
    runtime: _ConsoleRuntime,
    config: AppConfig,
    args: argparse.Namespace,
) -> dict[str, object]:
    return _context_dict(
        await _inspect_context(
            runtime,
            config,
            tenant_id=args.tenant_id,
            session_id=args.session_id,
            query=args.query,
            args=args,
        )
    )


async def _run_ask(
    runtime: _ConsoleRuntime,
    config: AppConfig,
    args: argparse.Namespace,
) -> tuple[dict[str, object], dict[str, object] | None]:
    # RLS 配合：console 的全部数据库访问绑定到指定租户（本地/测试调试工具）。
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    with tenant_scope(args.tenant_id):
        task = await TaskApplicationService(runtime.uow_factory()).submit_task(
            tenant_id=args.tenant_id,
            session_id=args.session_id,
            input_message=args.question,
        )
        task, timed_out = await _wait_for_task(
            runtime,
            tenant_id=args.tenant_id,
            task=task,
            wait_seconds=args.wait_seconds,
        )
    context = None
    if args.show_context:
        context = await _run_context(
            runtime,
            config,
            argparse.Namespace(
                tenant_id=args.tenant_id,
                session_id=args.session_id,
                query=args.question,
                top_k=args.top_k,
                recent_turns=args.recent_turns,
                context_window_tokens=args.context_window_tokens,
                output=args.output,
            ),
        )
    return _task_dict(task, timed_out=timed_out), context


def _print_result(result: object, *, output: str) -> None:
    if output == "json":
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return
    if isinstance(result, dict) and "messages" in result:
        print(f"Session: {result['session_id']}")
        print(f"Query: {result['query']}")
        print(f"Messages: {result['message_count']}")
        for message in result["messages"]:
            if isinstance(message, dict):
                print(f"\n[{message['index']}] {message['role']}")
                print(message["content"])
        return
    print(json.dumps(result, ensure_ascii=False, indent=2))


async def _run(args: argparse.Namespace) -> int:
    config = AppConfig.from_env()
    runtime = await _open_runtime(config)
    try:
        if args.command == "context":
            _print_result(await _run_context(runtime, config, args), output=args.output)
            return 0

        task_result, context = await _run_ask(runtime, config, args)
        if args.output == "json":
            result: dict[str, object] = {"task": task_result}
            if context is not None:
                result["context"] = context
            _print_result(result, output="json")
        else:
            _print_result(task_result, output="text")
            if context is not None:
                print("\n=== Context ===")
                _print_result(context, output="text")
        return 0
    finally:
        await runtime.close()


def main(argv: list[str] | None = None) -> int:
    """运行本地 Console 调试入口。"""
    _load_local_env()
    args = _parser().parse_args(argv)
    try:
        return asyncio.run(_run(args))
    except (ConsoleError, ConfigurationError, AgentOSError) as exc:
        print(f"Console 调试失败：{exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
