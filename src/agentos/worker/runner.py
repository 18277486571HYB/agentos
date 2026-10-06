"""Worker 进程主入口：组装并启动所有 Worker 组件。

组件：
- OutboxRelay：轮询 outbox 表并投递消息到 RabbitMQ
- RecoveryScanner：扫描超时租约和 UNKNOWN Operation

Queue 适配器：
- 必须配置 AGENTOS_RABBITMQ_URL，使用真实 RabbitMQProducer

Model Gateway 适配器：
- 配置为 host:port 时使用 gRPC AIPlatformProviderAdapter；
- 配置为 http(s)://... 时使用 AIPlatformHttpProviderAdapter。

优雅停止：捕获 SIGTERM/SIGINT，停止所有组件，等待活跃 Task 完成或超时后退出。
"""

from __future__ import annotations

import asyncio
import logging
import signal
import socket
import uuid

import asyncpg  # type: ignore[import-untyped]

from agentos.bootstrap.config import AppConfig
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork
from agentos.worker.handlers import TaskHandler
from agentos.worker.lease import LeaseRepository
from agentos.worker.outbox_relay import OutboxRelay, QueueProducer
from agentos.worker.recovery import RecoveryScanner

LOGGER = logging.getLogger(__name__)

_SHUTDOWN_TIMEOUT_SECONDS = 30


async def run_worker(config: AppConfig) -> None:
    """启动 Worker 进程的所有后台组件并等待停止信号。"""
    if not config.database_url:
        raise RuntimeError("Worker 进程需要配置 AGENTOS_DATABASE_URL")

    pool = await asyncpg.create_pool(
        config.database_url,
        min_size=config.database_pool_min,
        max_size=config.database_pool_max,
        command_timeout=30,
    )
    LOGGER.info("Worker 数据库连接池已就绪")

    def _uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(pool)

    worker_id = f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"
    LOGGER.info("Worker 启动，worker_id=%s", worker_id)

    queue_producer = _build_queue_producer(config)
    model_gateway = _build_model_gateway(config)
    context_engine_factory, event_indexer = _build_context_adapters(config)
    tool_executor = _build_tool_executor(config)

    loop_runner = _build_task_loop_runner(
        uow_factory=_uow_factory,
        model_gateway=model_gateway,
        tool_executor=tool_executor,
        worker_id=worker_id,
        context_engine_factory=context_engine_factory,
        event_indexer=event_indexer,
    )

    lease_repo = LeaseRepository(pool)
    outbox_relay = OutboxRelay(pool, queue_producer, poll_interval_seconds=1.0)
    recovery_scanner = RecoveryScanner(pool, _uow_factory, scan_interval_seconds=30.0)
    handler = TaskHandler(
        worker_id=worker_id,
        lease_repo=lease_repo,
        uow_factory=_uow_factory,
        loop_runner_factory=lambda: loop_runner,
    )

    background_tasks = [
        asyncio.create_task(outbox_relay.run_forever(), name="outbox-relay"),
        asyncio.create_task(recovery_scanner.run_forever(), name="recovery-scanner"),
    ]
    from agentos.infrastructure.queue.rabbitmq_consumer import RabbitMQConsumer

    consumer = RabbitMQConsumer(
        url=config.rabbitmq_url,
        handler=handler,
        exchange_name=config.rabbitmq_exchange,
        queue_name=f"agentos.tasks.{worker_id}",
        routing_key="agentos.tasks",
    )
    background_tasks.append(asyncio.create_task(consumer.run_forever(), name="task-consumer"))

    stop_event = asyncio.Event()

    def _handle_signal() -> None:
        LOGGER.info("收到停止信号，开始优雅停止")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _handle_signal)
        except NotImplementedError:
            LOGGER.debug(
                "asyncio signal handlers are not supported on this platform; skipping %s",
                sig,
            )

    try:
        await stop_event.wait()
    finally:
        LOGGER.info("正在停止 Worker 组件")
        outbox_relay.stop()
        recovery_scanner.stop()
        consumer.stop()

        try:
            await asyncio.wait_for(
                asyncio.gather(*background_tasks, return_exceptions=True),
                timeout=_SHUTDOWN_TIMEOUT_SECONDS,
            )
        except TimeoutError:
            LOGGER.warning(
                "Worker 组件未在 %ds 内停止，强制取消",
                _SHUTDOWN_TIMEOUT_SECONDS,
            )
            for t in background_tasks:
                t.cancel()

        if hasattr(queue_producer, "shutdown"):
            await queue_producer.shutdown()

        await pool.close()
        LOGGER.info("Worker 进程已停止")


def _build_queue_producer(config: AppConfig) -> QueueProducer:
    """构建真实 RabbitMQ 发布器；未配置时直接拒绝启动。"""
    if not config.rabbitmq_url:
        raise RuntimeError("Worker 需要配置 AGENTOS_RABBITMQ_URL")
    LOGGER.info("使用 RabbitMQProducer，exchange=%s", config.rabbitmq_exchange)
    from agentos.infrastructure.queue.rabbitmq_producer import RabbitMQProducer

    return RabbitMQProducer(
        url=config.rabbitmq_url,
        exchange_name=config.rabbitmq_exchange,
    )  # type: ignore[return-value]


def _build_task_loop_runner(
    *,
    uow_factory: object,
    model_gateway: object,
    tool_executor: object,
    worker_id: str,
    context_engine_factory: object,
    event_indexer: object,
) -> object:
    from agentos.runtime.task_loop_runner import TaskLoopRunner

    runner = TaskLoopRunner(
        uow_factory=uow_factory,  # type: ignore[arg-type]
        model_gateway=model_gateway,  # type: ignore[arg-type]
        tool_executor=tool_executor,  # type: ignore[arg-type]
        worker_id=worker_id,
    )
    runner.set_context_adapters(
        context_engine_factory,  # type: ignore[arg-type]
        event_indexer,  # type: ignore[arg-type]
    )
    return runner


def _build_tool_executor(config: AppConfig) -> object:
    from agentos.bootstrap.builtin_plugins import register_all_builtin_tools
    from agentos.infrastructure.tools.inprocess_executor import InProcessToolExecutor

    register_all_builtin_tools()
    return InProcessToolExecutor()


def _build_context_adapters(config: AppConfig) -> tuple[object, object]:
    """根据配置构建 MemoryContextEngine 工厂和 EventIndexer。

    返回 (context_engine_factory, event_indexer)。ES 未配置时直接拒绝启动，
    未配置生产依赖时直接失败，避免以不完整的运行时继续处理任务。
    """
    from agentos.runtime.event_indexer import ESEventIndexer
    from agentos.runtime.memory_context_engine import MemoryContextEngine

    if not config.es_url:
        raise RuntimeError("Worker 需要配置 AGENTOS_ES_URL")

    LOGGER.info("使用 ES 混合检索，index=%s", config.es_index_name)
    from agentos.infrastructure.search.es_retriever import ProductionESRetriever

    retriever = ProductionESRetriever(
        es_url=config.es_url,
        index_name=config.es_index_name,
        api_key=config.es_api_key,
    )
    indexer = ESEventIndexer(
        es_url=config.es_url,
        index_name=config.es_index_name,
        api_key=config.es_api_key,
    )

    def context_engine_factory(event_store: object) -> MemoryContextEngine:
        return MemoryContextEngine(
            retriever=retriever,
            recent_turns=config.context_recent_turns,
            max_context_tokens=config.context_max_tokens,
        )

    return context_engine_factory, indexer


def _build_model_gateway(config: AppConfig) -> object:
    """构建 AI 中台模型网关；根据 endpoint 形式选择 gRPC 或 HTTP。"""
    from agentos.runtime.model_gateway import ModelGateway

    if config.ai_platform_grpc_endpoint:
        from agentos.domain.secret import CredentialBroker, SecretProvider, SecretRef

        broker = CredentialBroker()
        secret_ref = SecretRef(
            ref_id="ai_platform_token",
            tenant_id="__platform__",
            provider=SecretProvider.ENV,
            path=config.ai_platform_token_secret_ref,
            description="AI 中台内部服务 Token",
            scope="ai_platform:call",
        )
        platform_token = broker.resolve(secret_ref)

        if config.ai_platform_grpc_endpoint.startswith(("http://", "https://")):
            LOGGER.info(
                "使用 AIPlatformHttpProviderAdapter，base_url=%s",
                config.ai_platform_grpc_endpoint,
            )
            from agentos.infrastructure.http.ai_platform_adapter import (
                AIPlatformHttpProviderAdapter,
            )

            return ModelGateway(
                adapter=AIPlatformHttpProviderAdapter(
                    base_url=config.ai_platform_grpc_endpoint,
                    platform_token=platform_token,
                )
            )

        LOGGER.info(
            "使用 AIPlatformProviderAdapter，endpoint=%s",
            config.ai_platform_grpc_endpoint,
        )
        from agentos.infrastructure.grpc.ai_platform_adapter import AIPlatformProviderAdapter
        from agentos.infrastructure.grpc.channel_manager import ChannelConfig, GrpcChannelManager

        channel_manager = GrpcChannelManager()
        channel_manager.register(
            ChannelConfig(
                endpoint=config.ai_platform_grpc_endpoint,
                use_tls=config.ai_platform_use_tls,
            )
        )
        adapter = AIPlatformProviderAdapter(
            channel_manager=channel_manager,
            endpoint=config.ai_platform_grpc_endpoint,
            platform_token=platform_token,
        )
        return ModelGateway(adapter=adapter)

    raise RuntimeError("Worker 需要配置 AGENTOS_AI_PLATFORM_GRPC_ENDPOINT")
