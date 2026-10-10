"""Worker 进程主入口：组装可靠任务执行与事件索引链路。"""

from __future__ import annotations

import asyncio
import logging
import signal
import socket
import uuid
from collections.abc import Callable
from typing import Any, cast

import asyncpg  # type: ignore[import-untyped]

from agentos.application.context_engine import ContextEngine
from agentos.application.ports.context_retriever import ContextRetrieverPort
from agentos.application.ports.event_indexer import EventIndexerUnavailableError
from agentos.application.ports.reranker import RankedCandidate, RerankerPort
from agentos.bootstrap.config import AppConfig
from agentos.domain.event import AgentEvent
from agentos.domain.ports import UnitOfWork
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork
from agentos.worker.event_index_consumer import (
    INDEX_QUEUE_NAME,
    INDEX_ROUTING_KEY,
    EventIndexConsumer,
)
from agentos.worker.event_index_handler import EventIndexHandler
from agentos.worker.handlers import TaskHandler
from agentos.worker.lease import LeaseRepository
from agentos.worker.outbox_relay import OutboxRelay, QueueProducer
from agentos.worker.recovery import RecoveryScanner

LOGGER = logging.getLogger(__name__)

_SHUTDOWN_TIMEOUT_SECONDS = 30


class _PoolEventReader:
    """使用独立连接从 PG hydrate ES 召回的事件。"""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def load_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        from agentos.infrastructure.postgres.event_store import PostgresEventStore

        async with self._pool.acquire() as conn:
            store = PostgresEventStore(conn)
            return await store.load_session_events(
                session_id,
                tenant_id,
                after_sequence=after_sequence,
            )


class _NoopReranker:
    """未配置独立 Reranker 时保留 RRF 顺序，不禁用向量检索。"""

    async def rerank(
        self,
        query: str,
        candidates: list[str],
        *,
        top_k: int,
    ) -> list[RankedCandidate]:
        return [
            RankedCandidate(index=index, score=float(len(candidates) - index))
            for index in range(min(top_k, len(candidates)))
        ]


async def _validate_embedding_for_worker(event_indexer: Any) -> bool:
    """Embedding 依赖不可用时保留任务链路，暂停派生索引消费者。"""
    try:
        await event_indexer.validate_embedding_dimensions()
    except EventIndexerUnavailableError as exc:
        LOGGER.warning(
            "Embedding 服务不可用，降级为 PostgreSQL 最近窗口上下文；事件索引消费者暂不启动：%s",
            exc,
        )
        return False
    return True


async def run_worker(config: AppConfig) -> None:
    """启动 Worker，并在退出时按依赖逆序释放全部资源。"""
    if not config.database_url:
        raise RuntimeError("Worker 进程需要配置 AGENTOS_DATABASE_URL")

    pool: asyncpg.Pool | None = None
    queue_producer: QueueProducer | None = None
    grpc_manager: Any = None
    http_client: Any = None
    es_client: Any = None
    task_consumer: Any = None
    index_consumer: EventIndexConsumer | None = None
    outbox_relay: OutboxRelay | None = None
    recovery_scanner: RecoveryScanner | None = None
    background_tasks: list[asyncio.Task[Any]] = []

    try:
        pool = await asyncpg.create_pool(
            config.database_url,
            min_size=config.database_pool_min,
            max_size=config.database_pool_max,
            command_timeout=30,
        )
        LOGGER.info("Worker 数据库连接池已就绪")

        def _uow_factory() -> PostgresUnitOfWork:
            if pool is None:  # pragma: no cover - 仅防止错误装配
                raise RuntimeError("数据库连接池尚未初始化")
            return PostgresUnitOfWork(pool)

        typed_uow_factory = cast(Callable[[], UnitOfWork], _uow_factory)

        worker_id = f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"
        LOGGER.info("Worker 启动，worker_id=%s", worker_id)

        queue_producer = _build_queue_producer(config)
        grpc_manager = _build_grpc_channel_manager(config)
        platform_token = _resolve_platform_token(config)

        import httpx

        http_client = httpx.AsyncClient()
        model_gateway = _build_model_gateway(
            config,
            channel_manager=grpc_manager,
            http_client=http_client,
            platform_token=platform_token,
        )
        context_engine_factory, event_indexer, es_client = _build_context_adapters(
            config,
            pool=pool,
            channel_manager=grpc_manager,
            http_client=http_client,
            platform_token=platform_token,
        )

        # 启动前校验真实 Embedding 维度与 ES mapping；不一致直接拒绝接收任务。
        await event_indexer.ensure_index(
            read_alias=config.es_index_name,
            write_index=config.es_write_index_name,
        )
        embedding_available = await _validate_embedding_for_worker(event_indexer)

        tool_executor = _build_tool_executor(config)
        loop_runner = _build_task_loop_runner(
            uow_factory=typed_uow_factory,
            model_gateway=model_gateway,
            tool_executor=tool_executor,
            worker_id=worker_id,
            context_engine_factory=context_engine_factory,
            context_recent_turns=config.context_recent_turns,
            context_retrieval_top_k=config.context_retrieval_top_k,
            context_max_tokens=config.context_max_tokens,
        )

        lease_repo = LeaseRepository(pool)
        outbox_relay = OutboxRelay(
            pool,
            queue_producer,
            worker_id=worker_id,
            poll_interval_seconds=config.worker_poll_interval_seconds,
        )
        recovery_scanner = RecoveryScanner(
            pool,
            typed_uow_factory,
            scan_interval_seconds=30.0,
        )
        task_handler = TaskHandler(
            worker_id=worker_id,
            lease_repo=lease_repo,
            uow_factory=typed_uow_factory,
            loop_runner_factory=lambda: loop_runner,
        )
        index_handler = EventIndexHandler(
            uow_factory=typed_uow_factory,
            indexer=event_indexer,
        )

        from agentos.infrastructure.queue.rabbitmq_consumer import RabbitMQConsumer

        task_consumer = RabbitMQConsumer(
            url=config.rabbitmq_url,
            handler=task_handler,
            exchange_name=config.rabbitmq_exchange,
            queue_name="agentos.tasks.v1",
            routing_key="agentos.tasks",
        )
        if embedding_available:
            index_consumer = EventIndexConsumer(
                url=config.rabbitmq_url,
                handler=index_handler,
                exchange_name=config.rabbitmq_exchange,
                queue_name=INDEX_QUEUE_NAME,
                routing_key=INDEX_ROUTING_KEY,
            )
        else:
            LOGGER.warning("Embedding 不可用，事件索引消息保留在队列中等待后续恢复")

        background_tasks.extend(
            [
                asyncio.create_task(outbox_relay.run_forever(), name="outbox-relay"),
                asyncio.create_task(recovery_scanner.run_forever(), name="recovery-scanner"),
                asyncio.create_task(task_consumer.run_forever(), name="task-consumer"),
            ]
        )
        if index_consumer is not None:
            background_tasks.append(
                asyncio.create_task(index_consumer.run_forever(), name="event-index-consumer")
            )

        stop_event = asyncio.Event()

        def _handle_signal() -> None:
            LOGGER.info("收到停止信号，开始优雅停止")
            stop_event.set()

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, _handle_signal)
            except NotImplementedError:
                LOGGER.debug("当前平台不支持 asyncio signal handler，跳过 %s", sig)

        await stop_event.wait()
    finally:
        LOGGER.info("正在停止 Worker 组件")
        if outbox_relay is not None:
            outbox_relay.stop()
        if recovery_scanner is not None:
            recovery_scanner.stop()
        if task_consumer is not None:
            task_consumer.stop()
        if index_consumer is not None:
            index_consumer.stop()

        if background_tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*background_tasks, return_exceptions=True),
                    timeout=_SHUTDOWN_TIMEOUT_SECONDS,
                )
            except TimeoutError:
                LOGGER.warning(
                    "Worker 组件未在 %d 秒内停止，取消剩余任务",
                    _SHUTDOWN_TIMEOUT_SECONDS,
                )
                for task in background_tasks:
                    task.cancel()
                await asyncio.gather(*background_tasks, return_exceptions=True)

        # 外部客户端关闭顺序：ES → HTTP → gRPC → RabbitMQ → PostgreSQL。
        if es_client is not None:
            try:
                await es_client.close()
            except Exception:
                LOGGER.exception("关闭 Elasticsearch 客户端失败")
        if http_client is not None:
            try:
                await http_client.aclose()
            except Exception:
                LOGGER.exception("关闭 HTTP 客户端失败")
        if grpc_manager is not None:
            try:
                await grpc_manager.shutdown()
            except Exception:
                LOGGER.exception("关闭 gRPC ChannelManager 失败")
        if queue_producer is not None:
            try:
                await queue_producer.shutdown()
            except Exception:
                LOGGER.exception("关闭 RabbitMQ 发布器失败")
        if pool is not None:
            await pool.close()
        LOGGER.info("Worker 进程已停止")


def _build_queue_producer(config: AppConfig) -> QueueProducer:
    """构建真实 RabbitMQ 发布器。"""
    if not config.rabbitmq_url:
        raise RuntimeError("Worker 需要配置 AGENTOS_RABBITMQ_URL")
    from agentos.infrastructure.queue.rabbitmq_producer import RabbitMQProducer

    return RabbitMQProducer(
        url=config.rabbitmq_url,
        exchange_name=config.rabbitmq_exchange,
    )  # type: ignore[return-value]


def _build_grpc_channel_manager(config: AppConfig) -> Any:
    """创建并注册 Worker 全局复用的 gRPC ChannelManager。"""
    if not config.ai_platform_grpc_endpoint:
        raise RuntimeError("Worker 需要配置 AGENTOS_AI_PLATFORM_GRPC_ENDPOINT")
    if config.ai_platform_grpc_endpoint.startswith(("http://", "https://")):
        raise RuntimeError("Worker 的 Embedding 适配器需要 host:port 格式的 gRPC endpoint")

    from agentos.infrastructure.grpc.channel_manager import ChannelConfig, GrpcChannelManager

    manager = GrpcChannelManager()
    manager.register(
        ChannelConfig(
            endpoint=config.ai_platform_grpc_endpoint,
            use_tls=config.ai_platform_use_tls,
        )
    )
    return manager


def _resolve_platform_token(config: AppConfig) -> str:
    """从配置指定的 Secret 引用解析 AI 中台凭证，不把凭证写入日志。"""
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
    return broker.resolve(secret_ref)


def _build_task_loop_runner(
    *,
    uow_factory: Callable[[], UnitOfWork],
    model_gateway: Any,
    tool_executor: Any,
    worker_id: str,
    context_engine_factory: Callable[[Any], ContextEngine],
    context_recent_turns: int,
    context_retrieval_top_k: int,
    context_max_tokens: int,
) -> Any:
    from agentos.runtime.task_loop_runner import TaskLoopRunner

    runner = TaskLoopRunner(
        uow_factory=uow_factory,
        model_gateway=model_gateway,
        tool_executor=tool_executor,
        worker_id=worker_id,
        context_recent_turns=context_recent_turns,
        context_retrieval_top_k=context_retrieval_top_k,
        context_max_tokens=context_max_tokens,
    )
    runner.set_context_engine_factory(context_engine_factory)
    return runner


def _build_tool_executor(config: AppConfig) -> object:
    from agentos.infrastructure.tools.builtin_tools import register_all_builtin_tools
    from agentos.infrastructure.tools.inprocess_executor import InProcessToolExecutor

    register_all_builtin_tools()
    return InProcessToolExecutor()


def _build_context_adapters(
    config: AppConfig,
    *,
    pool: asyncpg.Pool,
    channel_manager: Any,
    http_client: Any,
    platform_token: str,
) -> tuple[Callable[[Any], ContextEngine], Any, Any]:
    """构建正式 Application ContextEngine、ES Indexer 和 Retriever。"""
    if not config.es_url:
        raise RuntimeError("Worker 需要配置 AGENTOS_ES_URL")

    try:
        from elasticsearch import AsyncElasticsearch
    except ImportError as exc:
        raise RuntimeError("Worker 需要安装 elasticsearch[async]") from exc

    from agentos.infrastructure.elasticsearch.context_retriever import (
        ElasticsearchContextRetriever,
    )
    from agentos.infrastructure.elasticsearch.event_indexer import ElasticsearchEventIndexer
    from agentos.infrastructure.grpc.context_compressor import AIPlatformContextCompressor
    from agentos.infrastructure.grpc.embedding_adapter import AIPlatformEmbeddingAdapter
    from agentos.infrastructure.http.reranker_adapter import HttpRerankerAdapter

    embedding = AIPlatformEmbeddingAdapter(
        channel_manager=channel_manager,
        endpoint=config.ai_platform_grpc_endpoint,
        platform_token=platform_token,
        model=config.embedding_model,
    )
    compressor = AIPlatformContextCompressor(
        channel_manager=channel_manager,
        endpoint=config.ai_platform_grpc_endpoint,
        platform_token=platform_token,
        model=config.compressor_model,
    )
    if config.reranker_url:
        reranker: RerankerPort = HttpRerankerAdapter(
            base_url=config.reranker_url,
            http_client=http_client,
            timeout_seconds=config.reranker_timeout_seconds,
        )
    else:
        reranker = _NoopReranker()

    es_client = AsyncElasticsearch(
        hosts=[config.es_url],
        api_key=config.es_api_key or None,
    )
    pg_reader = _PoolEventReader(pool)
    retriever: ContextRetrieverPort = ElasticsearchContextRetriever(
        es_client=es_client,
        embedding_port=embedding,
        reranker_port=reranker,
        pg_event_store=pg_reader,
        index_name=config.es_index_name,
    )
    indexer = ElasticsearchEventIndexer(
        es_client=es_client,
        embedding_port=embedding,
        index_name=config.es_write_index_name,
        embedding_dims=config.embedding_dims,
    )

    def context_engine_factory(event_store: Any) -> ContextEngine:
        return ContextEngine(
            event_store=event_store,
            retriever=retriever,
            compressor=compressor,
        )

    LOGGER.info(
        "Worker 正式上下文适配器已就绪",
        extra={
            "es_index": config.es_index_name,
            "es_write_index": config.es_write_index_name,
            "embedding_model": config.embedding_model,
            "embedding_dims": config.embedding_dims,
            "reranker_enabled": bool(config.reranker_url),
        },
    )
    return context_engine_factory, indexer, es_client


def _build_model_gateway(
    config: AppConfig,
    *,
    channel_manager: Any,
    http_client: Any,
    platform_token: str,
) -> object:
    """构建复用共享 ChannelManager/HTTP 客户端的模型网关。"""
    from agentos.runtime.model_gateway import ModelGateway

    if config.ai_platform_grpc_endpoint.startswith(("http://", "https://")):
        from agentos.infrastructure.http.ai_platform_adapter import (
            AIPlatformHttpProviderAdapter,
        )

        return ModelGateway(
            adapter=AIPlatformHttpProviderAdapter(
                base_url=config.ai_platform_grpc_endpoint,
                platform_token=platform_token,
                http_client=http_client,
            )
        )

    from agentos.infrastructure.grpc.ai_platform_adapter import AIPlatformProviderAdapter

    adapter = AIPlatformProviderAdapter(
        channel_manager=channel_manager,
        endpoint=config.ai_platform_grpc_endpoint,
        platform_token=platform_token,
    )
    return ModelGateway(adapter=adapter)
