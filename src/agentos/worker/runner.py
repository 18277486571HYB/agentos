"""Worker 进程主入口：组装并启动所有 Worker 组件。

组件：
- OutboxRelay：轮询 outbox 表并投递消息到 Queue（RabbitMQ 或 Stub）
- RecoveryScanner：扫描超时租约和 UNKNOWN Operation

Queue 适配器选择：
- AGENTOS_RABBITMQ_URL 已配置时使用真实 RabbitMQProducer
- 未配置时（local/test）使用 QueueProducer stub（只打日志，不真正发消息）

Model Gateway 适配器选择：
- AGENTOS_AI_PLATFORM_GRPC_ENDPOINT 已配置时使用 AIPlatformProviderAdapter（gRPC 调用 AI 中台）
- 未配置时（local/test）使用 LocalEchoModelProvider stub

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
from agentos.worker.lease import LeaseRepository
from agentos.worker.handlers import TaskHandler
from agentos.worker.message import TaskMessage
from agentos.worker.outbox_relay import LocalQueueProducer, OutboxRelay, QueueProducer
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
    consumer_stop = asyncio.Event()
    if config.rabbitmq_url:
        from agentos.infrastructure.queue.rabbitmq_consumer import RabbitMQConsumer

        consumer = RabbitMQConsumer(
            url=config.rabbitmq_url,
            handler=handler,
            exchange_name=config.rabbitmq_exchange,
            queue_name=f"agentos.tasks.{worker_id}",
            routing_key="agentos.tasks",
        )
        background_tasks.append(asyncio.create_task(consumer.run_forever(), name="task-consumer"))
    else:
        local_queue = queue_producer

        async def consume_local() -> None:
            assert isinstance(local_queue, LocalQueueProducer)
            while not consumer_stop.is_set():
                try:
                    payload = await asyncio.wait_for(local_queue.receive(), timeout=1.0)
                except asyncio.TimeoutError:
                    continue
                try:
                    await handler.handle(TaskMessage.from_bytes(payload))
                except asyncio.CancelledError:
                    raise
                except Exception:
                    LOGGER.exception("本地 Task 消费失败")

        background_tasks.append(asyncio.create_task(consume_local(), name="local-task-consumer"))

    stop_event = asyncio.Event()

    def _handle_signal() -> None:
        LOGGER.info("收到停止信号，开始优雅停止")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _handle_signal)

    try:
        await stop_event.wait()
    finally:
        LOGGER.info("正在停止 Worker 组件")
        outbox_relay.stop()
        recovery_scanner.stop()
        consumer_stop.set()
        if config.rabbitmq_url:
            consumer.stop()  # type: ignore[union-attr]

        try:
            await asyncio.wait_for(
                asyncio.gather(*background_tasks, return_exceptions=True),
                timeout=_SHUTDOWN_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError:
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
    """根据配置选择 Queue 适配器：真实 RabbitMQ 或 Stub。"""
    if config.rabbitmq_url:
        LOGGER.info("使用 RabbitMQProducer，exchange=%s", config.rabbitmq_exchange)
        from agentos.infrastructure.queue.rabbitmq_producer import RabbitMQProducer

        return RabbitMQProducer(  # type: ignore[return-value]
            url=config.rabbitmq_url,
            exchange_name=config.rabbitmq_exchange,
        )

    LOGGER.warning(
        "AGENTOS_RABBITMQ_URL 未配置，使用 QueueProducer stub。仅限 local/test 环境。"
    )
    return LocalQueueProducer()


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
    if config.environment not in {"local", "test"}:
        raise RuntimeError(
            "生产 Worker 需要注入 GrpcToolWorkerExecutor；请配置工具注册与 capability 依赖"
        )
    from agentos.infrastructure.stubs.tool_executor import LocalEchoToolExecutor

    LOGGER.warning("使用 LocalEchoToolExecutor，仅限 local/test 环境")
    return LocalEchoToolExecutor(environment=config.environment)


def _build_context_adapters(config: AppConfig) -> tuple[object, object]:
    """根据配置构建 MemoryContextEngine 工厂和 EventIndexer。

    返回 (context_engine_factory, event_indexer)：
    - AGENTOS_ES_URL 已配置时使用 ProductionESRetriever + ESEventIndexer
    - 未配置时降级为 MemoryContextEngine（纯滑动窗口）+ NoopEventIndexer
    """
    from agentos.runtime.event_indexer import ESEventIndexer, NoopEventIndexer
    from agentos.runtime.memory_context_engine import ESRetriever, MemoryContextEngine

    if config.es_url:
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
    else:
        LOGGER.warning(
            "AGENTOS_ES_URL 未配置，使用纯滑动窗口上下文，无历史语义检索。仅限 local/test 环境。"
        )
        retriever = ESRetriever()  # Stub，返回空列表
        indexer = NoopEventIndexer()

    def context_engine_factory(event_store: object) -> MemoryContextEngine:
        return MemoryContextEngine(
            retriever=retriever,
            recent_turns=config.context_recent_turns,
            max_context_tokens=config.context_max_tokens,
        )

    return context_engine_factory, indexer


def _build_model_gateway(config: AppConfig) -> object:
    """根据配置选择 Model Gateway 适配器：AI 中台 gRPC 或本地 Stub。"""
    from agentos.runtime.model_gateway import ModelGateway

    if config.ai_platform_grpc_endpoint:
        LOGGER.info(
            "使用 AIPlatformProviderAdapter，endpoint=%s",
            config.ai_platform_grpc_endpoint,
        )
        from agentos.domain.secret import CredentialBroker, SecretProvider, SecretRef
        from agentos.infrastructure.grpc.ai_platform_adapter import AIPlatformProviderAdapter
        from agentos.infrastructure.grpc.channel_manager import ChannelConfig, GrpcChannelManager

        channel_manager = GrpcChannelManager()
        channel_manager.register(
            ChannelConfig(
                endpoint=config.ai_platform_grpc_endpoint,
                use_tls=config.ai_platform_use_tls,
            )
        )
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
        adapter = AIPlatformProviderAdapter(
            channel_manager=channel_manager,
            endpoint=config.ai_platform_grpc_endpoint,
            platform_token=platform_token,
        )
        return ModelGateway(adapter=adapter)

    LOGGER.warning(
        "AGENTOS_AI_PLATFORM_GRPC_ENDPOINT 未配置，使用 LocalEchoModelProvider stub。仅限 local/test 环境。"
    )
    from agentos.infrastructure.stubs.model_provider import LocalEchoModelProvider
    from agentos.runtime.model_gateway import ProviderAdapter

    class _EchoAdapter(ProviderAdapter):
        def __init__(self, provider: LocalEchoModelProvider) -> None:
            self._provider = provider

        async def complete(self, *, messages: object, model_config: object) -> object:
            from agentos.domain.loop import LoopConfig
            return await self._provider.complete(messages, LoopConfig())  # type: ignore[arg-type]

        async def stream_complete(  # type: ignore[override]
            self, *, messages: object, model_config: object
        ):
            response = await self.complete(messages=messages, model_config=model_config)
            if response.content:  # type: ignore[union-attr]
                yield response.content  # type: ignore[union-attr]

    echo_provider = LocalEchoModelProvider(environment=config.environment)
    return ModelGateway(adapter=_EchoAdapter(echo_provider))
