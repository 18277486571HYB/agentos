"""Worker 进程主入口：组装可靠任务执行与事件索引链路。"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import socket
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any, cast

import asyncpg  # type: ignore[import-untyped]

from agentos.application.agent_event_store import (
    ElasticsearchAgentEventStoreReader,
    FallbackAgentEventStoreReader,
)
from agentos.application.authorized_tool_executor import AuthorizedToolExecutor
from agentos.application.context_engine import ContextEngine
from agentos.application.ports.context_retriever import ContextRetrieverPort
from agentos.application.ports.event_indexer import EventIndexerUnavailableError
from agentos.application.ports.reranker import RerankerPort
from agentos.application.ports.token_stream import TokenStreamPublisher
from agentos.application.settings_registry import SettingsDefaults
from agentos.bootstrap.config import AppConfig
from agentos.domain.chunking import ChunkingConfig
from agentos.domain.event import AgentEvent
from agentos.domain.ports import UnitOfWork
from agentos.infrastructure.mcp.pool import McpConnectionPool
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork
from agentos.worker.cost_reconciler import CostReconciler
from agentos.worker.event_index_consumer import (
    INDEX_QUEUE_NAME,
    INDEX_ROUTING_KEY,
    EventIndexConsumer,
)
from agentos.worker.event_index_handler import EventIndexHandler
from agentos.worker.handlers import TaskHandler
from agentos.worker.lease import LeaseRepository
from agentos.worker.outbox_relay import OutboxRelay, QueueProducer
from agentos.worker.partition_maintenance import PartitionMaintenance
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
        from agentos.infrastructure.postgres.event_store import PostgresAgentEventStore

        async with self._pool.acquire() as conn:
            from agentos.infrastructure.postgres.tenant_session import tenant_transaction

            async with tenant_transaction(conn):
                store = PostgresAgentEventStore(conn)
                return await store.load_session_events(
                    session_id,
                    tenant_id,
                    after_sequence=after_sequence,
                )

    async def latest_sequence(self, session_id: uuid.UUID, tenant_id: str) -> int | None:
        from agentos.infrastructure.postgres.event_store import PostgresAgentEventStore

        async with self._pool.acquire() as conn:
            from agentos.infrastructure.postgres.tenant_session import tenant_transaction

            async with tenant_transaction(conn):
                store = PostgresAgentEventStore(conn)
                return await store.latest_sequence(session_id, tenant_id)


async def _validate_embedding_for_worker(event_indexer: Any) -> bool:
    """探测 Embedding；不可用时记录降级状态，但不阻止关键词索引消费者。"""
    try:
        await event_indexer.validate_embedding_dimensions()
    except EventIndexerUnavailableError as exc:
        LOGGER.warning(
            "Embedding 服务不可用，事件索引将写入 content-only 文档并使用 BM25：%s",
            exc,
        )
        return False
    return True


async def run_worker(config: AppConfig) -> None:
    """启动 Worker，并在退出时按依赖逆序释放全部资源。"""
    if not config.database_url:
        raise RuntimeError("Worker 进程需要配置 AGENTOS_DATABASE_URL")

    pool: asyncpg.Pool | None = None
    control_pool: asyncpg.Pool | None = None
    queue_producer: QueueProducer | None = None
    stream_bus: Any = None
    settings_bus: Any = None
    settings_listen_task: asyncio.Task[Any] | None = None
    authorization_bus: Any = None
    authorization_listen_task: asyncio.Task[Any] | None = None
    http_client: Any = None
    es_client: Any = None
    s3_client: Any = None
    task_consumer: Any = None
    index_consumer: EventIndexConsumer | None = None
    outbox_relay: OutboxRelay | None = None
    recovery_scanner: RecoveryScanner | None = None
    approval_sweeper: Any | None = None
    cost_reconciler: CostReconciler | None = None
    partition_maintenance: PartitionMaintenance | None = None
    mcp_pool: McpConnectionPool | None = None
    completion_consumer: Any = None
    execution_recovery_scanner: Any = None
    waiting_execution_sweeper: Any = None
    background_tasks: list[asyncio.Task[Any]] = []

    try:
        pool = await asyncpg.create_pool(
            config.database_url,
            min_size=config.database_pool_min,
            max_size=config.database_pool_max,
            command_timeout=30,
        )
        LOGGER.info("Worker 数据库连接池已就绪")

        # 控制通道：跨租户全局扫描（Outbox 领取 / Lease / Recovery / 成本对账）。
        # 生产环境必须指向 BYPASSRLS 角色；本地缺省回落主 DSN（超级用户不受 RLS 约束）。
        if config.control_database_url.strip():
            control_pool = await asyncpg.create_pool(
                config.control_database_url,
                min_size=1,
                max_size=max(2, config.database_pool_min),
                command_timeout=30,
            )
            LOGGER.info("Worker 控制通道连接池已就绪（BYPASSRLS）")
        else:
            control_pool = pool
            LOGGER.info("Worker 未配置控制通道，控制面复用主连接池（仅限本地/测试）")

        # 租户分库路由:模板非空时 UoW 按租户上下文路由到独立库;
        # 单库兼容模式下 pool_for 恒返回主池,行为不变。
        from agentos.bootstrap.tenant_routing import (
            build_tenant_pool_manager,
            known_tenant_uow_factories,
        )

        tenant_pools = build_tenant_pool_manager(config, main_pool=pool, control_pool=control_pool)

        def _uow_factory() -> PostgresUnitOfWork:
            if pool is None:  # pragma: no cover - 仅防止错误装配
                raise RuntimeError("数据库连接池尚未初始化")
            return PostgresUnitOfWork(tenant_pools.pool_for_current)

        typed_uow_factory = cast(Callable[[], UnitOfWork], _uow_factory)

        def _control_uow_factory() -> PostgresUnitOfWork:
            if control_pool is None:  # pragma: no cover - 仅防止错误装配
                raise RuntimeError("控制通道连接池尚未初始化")
            return PostgresUnitOfWork(control_pool)

        typed_control_uow_factory = cast(Callable[[], UnitOfWork], _control_uow_factory)

        # 控制面扇出:多库模式下枚举租户库,逐库执行领取/扫描/对账;
        # 单库兼容模式下返回空列表,调用方按主池单元素处理(行为不变)。
        async def _scan_pools() -> list[asyncpg.Pool]:
            entries = await tenant_pools.known_tenant_pools()
            return [pool for _, pool in entries]

        async def _scan_uow_factories() -> list[Callable[[], UnitOfWork]]:
            return await known_tenant_uow_factories(tenant_pools)

        worker_id = f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"
        LOGGER.info("Worker 启动，worker_id=%s", worker_id)

        # 多库模式：把内置插件/工具预装进每个租户库（幂等）。
        # 平台内置行落在 __platform__ 租户作用域，RLS 让所有租户可读；但拆库后
        # 平台行只存在于控制库，租户库的 tool_registry 为空会导致会话工具全部
        # 无法注入（worker 日志「部分工具不存在」），因此每个租户库都要引导。
        if tenant_pools.multi_db_enabled:
            from agentos.bootstrap.builtin_plugins import bootstrap_builtin_plugins

            async def _bootstrap_tenant_dbs() -> None:
                for factory in await known_tenant_uow_factories(tenant_pools):
                    try:
                        await bootstrap_builtin_plugins(factory)
                    except Exception:
                        LOGGER.exception("租户库内置插件引导失败（跳过，下轮启动重试）")
                LOGGER.info("租户库内置插件引导完成")

            await _bootstrap_tenant_dbs()

        queue_producer = _build_queue_producer(config)
        import httpx

        http_client = httpx.AsyncClient()
        from agentos.infrastructure.ai.factory import build_ai_adapter

        ai_adapter = build_ai_adapter(config, http_client=http_client)
        model_gateway = _build_model_gateway(ai_adapter)
        if config.enable_token_streaming and config.rabbitmq_url:
            from agentos.infrastructure.queue.rabbitmq_stream_bus import (
                RabbitMQTokenStreamBus,
            )

            stream_bus = RabbitMQTokenStreamBus(config.rabbitmq_url)
            await stream_bus.start()
        context_engine_factory, event_indexer, es_client, history_indexer = _build_context_adapters(
            config,
            pool=pool,
            ai_adapter=ai_adapter,
            uow_factory=typed_uow_factory,
        )

        # 启动前校验真实 Embedding 维度与 ES mapping；不一致直接拒绝接收任务。
        await event_indexer.ensure_index(
            read_alias=config.es_index_name,
            write_index=config.es_write_index_name,
        )
        if history_indexer is not None:
            await history_indexer.ensure_index(
                read_alias=config.history_es_index_name,
                write_index=config.history_es_write_index_name,
            )
        # Embedding 探测仅用于记录能力状态；事件索引器可在不可用时写入 content-only 文档。
        await _validate_embedding_for_worker(event_indexer)

        from agentos.capability.attachment_catalog import DEFAULT_CATALOG

        settings_defaults = SettingsDefaults.from_config(config)
        settings_resolver = _build_settings_resolver(typed_uow_factory, settings_defaults)

        # 进程内授权缓存：工具执行器与快照同步服务共享同一实例。
        # 先于 tool_executor 创建，保证执行期读到的是同步服务写入的那份。
        from agentos.application.authorization_cache import AuthorizationSnapshotCache

        authorization_cache = AuthorizationSnapshotCache()

        from agentos.application.sandbox_credential_service import SandboxCredentialService
        from agentos.application.sandbox_service import SandboxService
        from agentos.infrastructure.sandbox.engine import SandboxExecutionEngine
        from agentos.infrastructure.sandbox.envelope_crypto import build_sandbox_cipher
        from agentos.infrastructure.sandbox.runner import build_sandbox_runner
        from agentos.infrastructure.tools.sandbox_tools import set_sandbox_service

        sandbox_cipher = build_sandbox_cipher(
            raw_master_key=config.sandbox_master_key,
            environment=config.environment,
        )
        sandbox_credential_service = SandboxCredentialService(
            uow_factory=typed_uow_factory,
            cipher=sandbox_cipher,
        )
        sandbox_runner = build_sandbox_runner(
            runtime_kind=config.sandbox_runtime,
            docker_image=config.sandbox_docker_image,
        )
        sandbox_engine = SandboxExecutionEngine(
            runner=sandbox_runner,
            workspace_base_dir=config.sandbox_workspace_dir or None,
        )
        sandbox_service = SandboxService(
            uow_factory=typed_uow_factory,
            credential_service=sandbox_credential_service,
            engine=sandbox_engine,
        )
        set_sandbox_service(sandbox_service)

        custom_sink_factory = None
        if config.artifact_storage_backend == "s3":
            from agentos.infrastructure.storage.s3_artifact_store import (
                S3ArtifactSinkFactory,
                S3ObjectClient,
                S3StorageConfig,
            )

            s3_client = S3ObjectClient(
                S3StorageConfig(
                    endpoint_url=config.s3_endpoint_url,
                    public_endpoint_url=config.s3_public_endpoint_url,
                    bucket=config.s3_bucket,
                    region=config.s3_region,
                    access_key_id=config.s3_access_key_id,
                    secret_access_key=config.s3_secret_access_key,
                    key_prefix=config.s3_key_prefix,
                    use_path_style=config.s3_use_path_style,
                    timeout_seconds=config.s3_timeout_seconds,
                    presign_expires_seconds=config.s3_presign_expires_seconds,
                )
            )
            custom_sink_factory = S3ArtifactSinkFactory(
                client=s3_client,
                uow_factory=typed_uow_factory,
            )
            LOGGER.info("产物写入已启用 S3 对象存储模式（bucket=%s）", config.s3_bucket)

        tool_executor, mcp_pool = _build_tool_executor(
            uow_factory=typed_uow_factory,
            artifact_storage_dir=config.artifact_storage_dir,
            artifact_sink_factory=custom_sink_factory,
            quota_limits_resolver=_quota_limits_resolver(settings_resolver),
            permission_cache=authorization_cache,
            settings_defaults=settings_defaults,
        )
        # Worker 与 API 是不同进程，各自持有设置解析器缓存：必须同样订阅 Redis 失效广播，
        # 否则 PUT /v1/settings 后本进程最长要等 TTL（默认 60s）才收敛。Redis 不可用时静默
        # 降级，仍由 TTL 兜底。
        if config.redis_url:
            from agentos.infrastructure.redis_settings_invalidation import (
                RedisSettingsInvalidationBus,
            )

            settings_bus = RedisSettingsInvalidationBus(config.redis_url, settings_resolver)
        # Skill 内容读取器：skills.load / skills.read_resource 经它访问正文与
        # 资源。与 Loop 共用按租户路由的 UoW 工厂，读取发生在 tenant_scope 内。
        # Skill 检索 ES 层（读别名 + 写索引）：未配置索引名时整体不装配，
        # skills.search 回落内存关键词匹配。
        from agentos.infrastructure.elasticsearch.skill_search_index import (
            ElasticsearchSkillSearcher,
            SkillSearchIndexer,
        )
        from agentos.infrastructure.skills.skill_content_store import DbSkillContentStore

        skill_searcher: ElasticsearchSkillSearcher | None = None
        skill_indexer: SkillSearchIndexer | None = None
        if config.skill_es_index_name and config.skill_es_write_index_name and config.es_url:
            skill_indexer = SkillSearchIndexer(
                es_client=es_client,
                index_name=config.skill_es_write_index_name,
                content_analyzer=config.es_content_analyzer,
            )
            await skill_indexer.ensure_index(
                read_alias=config.skill_es_index_name,
                write_index=config.skill_es_write_index_name,
            )
            skill_searcher = ElasticsearchSkillSearcher(
                es_client=es_client,
                indexer=skill_indexer,
                index_name=config.skill_es_index_name,
            )
            # 启动全量重建：兜住 ES 停机期间管理操作直写丢失的更新（幂等 doc_id）。
            # 控制面扇出逐租户库收集，全部收集齐后一次重建（reindex_all 内部
            # 先清空再写入）；单个租户库失败只记日志，索引层不是事实源。
            try:
                all_skills: list[Any] = []
                resource_paths_by_skill: dict[Any, list[str]] = {}
                for scan_tenant_id, scan_pool in await tenant_pools.known_tenant_pools():
                    try:
                        from agentos.infrastructure.postgres.unit_of_work import (
                            PostgresUnitOfWork as _ScanUow,
                        )

                        async with _ScanUow(scan_pool) as scan_uow:
                            tenant_skills = await scan_uow.skills.list_by_tenant(scan_tenant_id)
                            all_skills.extend(tenant_skills)
                            for skill_item in tenant_skills:
                                metas = await scan_uow.skills.list_resource_meta(
                                    skill_id=skill_item.id, tenant_id=scan_tenant_id
                                )
                                if metas:
                                    resource_paths_by_skill[skill_item.id] = [m.path for m in metas]
                    except Exception:
                        LOGGER.exception(
                            "租户库 Skill 索引重建收集失败（跳过该库）",
                            extra={"tenant_id": scan_tenant_id},
                        )
                await skill_indexer.reindex_all(
                    all_skills, resource_paths_by_skill=resource_paths_by_skill
                )
            except Exception:
                LOGGER.exception("Skill 检索索引启动重建失败（检索回落内存匹配）")

        from agentos.application.execution_service import ExecutionServiceClient
        from agentos.application.ports.execution import ExecutionArtifactStore
        from agentos.infrastructure.storage.local_artifact_store import (
            LocalExecutionArtifactStore,
        )

        # durable 附件与大结果走受管 Artifact 存储（优先 S3 对象存储，回落本地目录）。
        execution_artifact_store: ExecutionArtifactStore | None = None
        if s3_client is not None:
            from agentos.infrastructure.storage.s3_artifact_store import (
                S3ExecutionArtifactStore,
            )

            execution_artifact_store = S3ExecutionArtifactStore(
                client=s3_client,
                uow_factory=typed_uow_factory,
                local_fallback_root=config.artifact_storage_dir.strip() or None,
            )
        elif config.artifact_storage_dir.strip():
            execution_artifact_store = LocalExecutionArtifactStore(
                root=config.artifact_storage_dir,
                uow_factory=typed_uow_factory,
            )

        # durable 工具的执行客户端：Loop 提交 Execution 后挂起，完成通知再恢复。
        # 始终装配——是否走该路径由 tool_registry.execution_policy 决定，
        # 默认 inline 的工具行为不变。
        execution_client = ExecutionServiceClient(
            typed_uow_factory,
            artifact_store=execution_artifact_store,
        )
        loop_runner = _build_persistent_agent_loop(
            uow_factory=typed_uow_factory,
            model_gateway=model_gateway,
            tool_executor=tool_executor,
            worker_id=worker_id,
            context_engine_factory=context_engine_factory,
            context_defaults=_context_defaults(config),
            token_stream_publisher=stream_bus,
            settings_resolver=settings_resolver,
            default_settings=settings_defaults.snapshot(DEFAULT_CATALOG),
            authorization_cache=authorization_cache,
            skill_content_store=DbSkillContentStore(uow_factory=typed_uow_factory),
            skill_searcher=skill_searcher,
            execution_client=execution_client,
        )

        cost_reconciler = _build_cost_reconciler(
            config,
            typed_uow_factory=typed_uow_factory,
            http_client=http_client,
            control_uow_factory=typed_control_uow_factory,
            scan_uow_factories_provider=_scan_uow_factories,
        )

        # 分区预建与幂等键保留:多库模式下逐租户库维护。
        partition_maintenance = PartitionMaintenance(
            pool=control_pool,
            create_ahead_months=config.partition_create_ahead_months,
            event_retention_days=config.event_retention_days,
            usage_retention_days=config.usage_retention_days,
            idempotency_retention_days=config.usage_idempotency_retention_days,
            pools_provider=_scan_pools,
        )

        lease_repo = LeaseRepository(tenant_pools.pool_for_current)
        outbox_relay = OutboxRelay(
            control_pool,
            queue_producer,
            worker_id=worker_id,
            poll_interval_seconds=config.worker_poll_interval_seconds,
            scan_pools_provider=_scan_pools,
        )
        recovery_scanner = RecoveryScanner(
            control_pool,
            typed_uow_factory,
            scan_interval_seconds=30.0,
            control_uow_factory=typed_control_uow_factory,
            scan_pools_provider=_scan_pools,
        )
        # 审批过期与 WAITING 兜底扫描：waiting 已排除出 RecoveryScanner 候选，
        # 等待审批任务的 liveness 全靠决策接口与本扫描器。
        from agentos.worker.approval_expiry_sweeper import ApprovalExpirySweeper

        approval_sweeper = ApprovalExpirySweeper(
            uow_factory=typed_control_uow_factory,
            pool=control_pool,
            scan_pools_provider=_scan_pools,
            scan_interval_seconds=60.0,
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
            chunking=ChunkingConfig(
                threshold_tokens=config.chunk_threshold_tokens,
                size_tokens=config.chunk_size_tokens,
                overlap_tokens=config.chunk_overlap_tokens,
                max_tokens=config.chunk_max_tokens,
            ),
            history_indexer=history_indexer,
            legacy_index_enabled=config.legacy_event_index_enabled,
        )

        from agentos.infrastructure.queue.rabbitmq_consumer import RabbitMQConsumer

        task_consumer = RabbitMQConsumer(
            url=config.rabbitmq_url,
            handler=task_handler,
            exchange_name=config.rabbitmq_exchange,
            queue_name="agentos.tasks.v1",
            routing_key="agentos.tasks",
            concurrency=config.rabbitmq_concurrency,
        )
        index_consumer = EventIndexConsumer(
            url=config.rabbitmq_url,
            handler=index_handler,
            exchange_name=config.rabbitmq_exchange,
            queue_name=INDEX_QUEUE_NAME,
            routing_key=INDEX_ROUTING_KEY,
            concurrency=config.event_index_concurrency,
            batch_size=config.event_index_batch_size,
            batch_flush_ms=config.event_index_batch_flush_ms,
        )

        # 平台 Skill 同步消费者：API 把平台作用域写操作写进 Outbox（topic
        # agentos.skills.sync），这里逐租户库复制。单库模式 handler 直接跳过。
        from agentos.bootstrap.platform_skill_sync import PlatformSkillSync
        from agentos.worker.skill_sync_consumer import SkillSyncConsumer
        from agentos.worker.skill_sync_handler import SkillSyncHandler

        skill_sync = PlatformSkillSync(
            source_uow_factory=typed_control_uow_factory,
            pool_manager=tenant_pools,
        )
        skill_sync_handler = SkillSyncHandler(
            sync=skill_sync,
            multi_db_enabled=tenant_pools.multi_db_enabled,
        )
        skill_sync_consumer = SkillSyncConsumer(
            url=config.rabbitmq_url,
            handler=skill_sync_handler,
            exchange_name=config.rabbitmq_exchange,
        )

        # Execution Worker 装配：独立队列消费 Execution 调度消息（阶段二最小闭环）。
        # all/execution 角色启动；其余角色跳过（进程只承担自己角色的职责）。
        execution_consumer: RabbitMQConsumer | None = None
        if config.worker_role in ("all", "execution"):
            from agentos.application.execution_backends.inline import (
                InlineExecutionBackend,
                ThreadExecutionBackend,
            )
            from agentos.infrastructure.tools.offload import run_blocking
            from agentos.worker.execution_handler import ExecutionHandler
            from agentos.worker.execution_lease import ExecutionLeaseRepository
            from agentos.worker.message import ExecutionMessage

            execution_lease_repo = ExecutionLeaseRepository(tenant_pools.pool_for_current)

            def _tool_call_provider(execution: Any) -> Any:
                # 工具参数随 Execution 持久化在 progress.tool_args（提交方写入），
                # Worker 侧必须原样重建——否则 durable 工具会以空参执行。
                from agentos.application.execution_backends.inline import (
                    tool_call_from_execution,
                )

                raw_args = execution.progress.get("tool_args")
                args = dict(raw_args) if isinstance(raw_args, dict) else {}
                return tool_call_from_execution(execution, args=args)

            inline_backend = InlineExecutionBackend(
                endpoint_executor=tool_executor,
                tool_call_provider=_tool_call_provider,
                timeout_seconds=30.0,
                artifact_store=execution_artifact_store,
            )

            def _blocking_fn_provider(execution: Any) -> Any:
                raise RuntimeError(
                    f"工具 {execution.tool_name} 声明 thread 执行模式，"
                    "但第一阶段尚未实现同步工具的执行器对接"
                )

            thread_backend = ThreadExecutionBackend(
                blocking_fn_provider=_blocking_fn_provider,
                runner=run_blocking,
                timeout_seconds=30.0,
            )
            from agentos.application.execution_backends.sandbox import SandboxExecutionBackend

            process_backend = SandboxExecutionBackend(
                sandbox_service=sandbox_service,
                artifact_store=execution_artifact_store,
                default_timeout_seconds=config.sandbox_default_timeout_seconds,
                default_memory_mb=config.sandbox_default_memory_mb,
            )
            execution_handler = ExecutionHandler(
                worker_id=worker_id,
                uow_factory=typed_uow_factory,
                lease_repo=execution_lease_repo,
                inline_backend=inline_backend,
                thread_backend=thread_backend,
                process_backend=process_backend,
                artifact_store=execution_artifact_store,
            )
            execution_consumer = RabbitMQConsumer(
                url=config.rabbitmq_url,
                handler=execution_handler,
                exchange_name=config.rabbitmq_exchange,
                queue_name="agentos.executions.v1",
                routing_key="agentos.executions",
                concurrency=config.execution_concurrency,
                message_decoder=ExecutionMessage.from_bytes,
            )

        # Execution 完成恢复（阶段四）：completion consumer 消费
        # agentos.execution.completed，把完成事实转成 Task 恢复重投。
        if config.worker_role in ("all", "execution"):
            from agentos.worker.execution_completion_handler import ExecutionCompletionHandler

            completion_handler = ExecutionCompletionHandler(typed_uow_factory)
            completion_consumer = RabbitMQConsumer(
                url=config.rabbitmq_url,
                handler=completion_handler,
                exchange_name=config.rabbitmq_exchange,
                queue_name="agentos.execution.completed.v1",
                routing_key="agentos.execution.completed",
                concurrency=1,
                message_decoder=ExecutionMessage.from_bytes,
            )
        if config.worker_role in ("all", "control"):
            from agentos.worker.execution_recovery import ExecutionRecoveryScanner

            execution_recovery_scanner = ExecutionRecoveryScanner(
                control_pool,
                typed_uow_factory,
                scan_interval_seconds=30.0,
                heartbeat_stale_seconds=max(config.execution_lease_ttl_seconds * 2, 120),
                control_uow_factory=typed_control_uow_factory,
                scan_pools_provider=_scan_pools,
            )
            # WAITING_EXECUTION 的 liveness 兜底：完成通知链路中断时恢复任务，
            # 长期 QUEUED 的执行重发调度，UNKNOWN 明确失败。
            from agentos.worker.waiting_execution_sweeper import WaitingExecutionSweeper

            waiting_execution_sweeper = WaitingExecutionSweeper(
                uow_factory=typed_control_uow_factory,
                pool=control_pool,
                scan_pools_provider=_scan_pools,
                scan_interval_seconds=60.0,
            )

        background_tasks.extend(
            [
                asyncio.create_task(outbox_relay.run_forever(), name="outbox-relay"),
                asyncio.create_task(recovery_scanner.run_forever(), name="recovery-scanner"),
                asyncio.create_task(approval_sweeper.run_forever(), name="approval-sweeper"),
                asyncio.create_task(task_consumer.run_forever(), name="task-consumer"),
            ]
        )
        if execution_consumer is not None:
            background_tasks.append(
                asyncio.create_task(execution_consumer.run_forever(), name="execution-consumer")
            )
        if completion_consumer is not None:
            background_tasks.append(
                asyncio.create_task(
                    completion_consumer.run_forever(), name="execution-completion-consumer"
                )
            )
        if execution_recovery_scanner is not None:
            background_tasks.append(
                asyncio.create_task(
                    execution_recovery_scanner.run_forever(), name="execution-recovery-scanner"
                )
            )
        if waiting_execution_sweeper is not None:
            background_tasks.append(
                asyncio.create_task(
                    waiting_execution_sweeper.run_forever(), name="waiting-execution-sweeper"
                )
            )
        if cost_reconciler is not None:
            background_tasks.append(
                asyncio.create_task(cost_reconciler.run_forever(), name="cost-reconciler")
            )
        background_tasks.append(
            asyncio.create_task(partition_maintenance.run_forever(), name="partition-maintenance")
        )
        # 永真判断已移除：index_consumer 无条件构造，这里必然非空。
        background_tasks.append(
            asyncio.create_task(index_consumer.run_forever(), name="event-index-consumer")
        )
        background_tasks.append(
            asyncio.create_task(skill_sync_consumer.run_forever(), name="skill-sync-consumer")
        )
        if settings_bus is not None:
            settings_listen_task = asyncio.create_task(
                settings_bus.listen(), name="settings-invalidation-listen"
            )
            background_tasks.append(settings_listen_task)

        # 授权快照同步：与 API 进程同一份本地副本（都在租户库/主池），Worker
        # 只读不同步也能读到 API 写入的结果；这里主动同步 + 监听是为了 Worker
        # 单独部署（API 未起）时授权仍能收敛。
        if config.chat_auth_url and config.chat_auth_client_id and config.redis_url:
            if control_pool is None:  # pragma: no cover - 仅防止错误装配
                raise RuntimeError("控制通道连接池尚未初始化")
            from agentos.application.authorization_snapshot_service import (
                AuthorizationSnapshotSyncService,
            )
            from agentos.bootstrap.tenant_routing import list_authorization_tenant_ids
            from agentos.infrastructure.http.chat_auth_authorization_client import (
                ChatAuthAuthorizationClient,
            )
            from agentos.infrastructure.redis_authorization_change import (
                RedisAuthorizationChangeBus,
            )

            auth_client = ChatAuthAuthorizationClient(
                base_url=config.chat_auth_url,
                client_id=config.chat_auth_client_id,
                client_secret=config.chat_auth_client_secret,
                timeout_seconds=config.auth_http_timeout_seconds,
            )

            @asynccontextmanager
            async def _authorization_uow(
                tenant_id: str,
            ) -> AsyncIterator[Any]:
                """按租户取 UoW：分库路由 + RLS 作用域必须在事务期间保持。"""
                from agentos.infrastructure.postgres.tenant_context import tenant_scope

                with tenant_scope(tenant_id):
                    async with PostgresUnitOfWork(tenant_pools.pool_for_current) as active:
                        yield active

            snapshot_sync = AuthorizationSnapshotSyncService(
                uow_factory=_authorization_uow,
                client=auth_client,
                cache=authorization_cache,
            )

            async def _authorization_tenants() -> list[str]:
                return await list_authorization_tenant_ids(tenant_pools, control_pool=control_pool)

            for tenant_id in await _authorization_tenants():
                try:
                    await snapshot_sync.sync_tenant(tenant_id)
                except Exception:
                    LOGGER.exception("授权快照初次同步失败", extra={"tenant_id": tenant_id})
            authorization_bus = RedisAuthorizationChangeBus(
                config.redis_url,
                lambda payload: snapshot_sync.sync_tenant(str(payload.get("tenant_id", ""))),
                tenants_provider=_authorization_tenants,
            )
            authorization_listen_task = asyncio.create_task(
                authorization_bus.listen(), name="authorization-snapshot-listen"
            )
            background_tasks.append(authorization_listen_task)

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
        if approval_sweeper is not None:
            approval_sweeper.stop()
        if waiting_execution_sweeper is not None:
            waiting_execution_sweeper.stop()
        if execution_recovery_scanner is not None:
            execution_recovery_scanner.stop()
        if task_consumer is not None:
            task_consumer.stop()
        if index_consumer is not None:
            index_consumer.stop()
        if cost_reconciler is not None:
            cost_reconciler.stop()
        if partition_maintenance is not None:
            partition_maintenance.stop()
        # 失效订阅是无限循环，必须先取消再 gather，否则会占满整个关闭超时。
        if settings_listen_task is not None:
            settings_listen_task.cancel()
        if authorization_listen_task is not None:
            authorization_listen_task.cancel()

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

        # 外部客户端关闭顺序：ES → HTTP → MCP 连接池 → RabbitMQ → PostgreSQL。
        if authorization_bus is not None:
            try:
                await authorization_bus.aclose()
            except Exception:
                LOGGER.exception("关闭授权变更订阅失败")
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
        if s3_client is not None:
            try:
                await s3_client.aclose()
            except Exception:
                LOGGER.exception("关闭 S3 对象存储客户端失败")
        if mcp_pool is not None:
            try:
                await mcp_pool.close()
            except Exception:
                LOGGER.exception("关闭 MCP 连接池失败")
        if queue_producer is not None:
            try:
                await queue_producer.shutdown()
            except Exception:
                LOGGER.exception("关闭 RabbitMQ 发布器失败")
        if stream_bus is not None:
            await stream_bus.aclose()
        if settings_bus is not None:
            with contextlib.suppress(Exception):
                await settings_bus.aclose()
        if pool is not None:
            await pool.close()
        if control_pool is not None and control_pool is not pool:
            await control_pool.close()
        try:
            await tenant_pools.aclose_all()
        except Exception:
            LOGGER.exception("关闭租户连接池失败")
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


def _build_persistent_agent_loop(
    *,
    uow_factory: Callable[[], UnitOfWork],
    model_gateway: Any,
    tool_executor: Any,
    worker_id: str,
    context_engine_factory: Callable[[Any], ContextEngine],
    context_defaults: Any,
    token_stream_publisher: TokenStreamPublisher | None = None,
    settings_resolver: Any = None,
    default_settings: Any = None,
    authorization_cache: Any = None,
    skill_content_store: Any = None,
    skill_searcher: Any = None,
    execution_client: Any = None,
) -> Any:
    """组装 PersistentAgentLoop；publisher 为 None 时走非流式路径。"""
    from agentos.runtime.persistent_agent_loop import PersistentAgentLoop

    return PersistentAgentLoop(
        uow_factory=uow_factory,
        model_gateway=model_gateway,
        tool_executor=tool_executor,
        worker_id=worker_id,
        context_defaults=context_defaults,
        token_stream_publisher=token_stream_publisher,
        settings_resolver=settings_resolver,
        default_settings=default_settings,
        authorization_cache=authorization_cache,
        skill_content_store=skill_content_store,
        skill_searcher=skill_searcher,
        execution_client=execution_client,
        context_engine_factory=context_engine_factory,
    )


def _context_defaults(config: AppConfig) -> Any:
    """把进程级配置折成 LoopConfig 默认值，供 runtime_policy 解析使用。"""
    from agentos.domain.loop import LoopConfig

    return LoopConfig(
        context_window_tokens=config.context_window_tokens,
        context_retrieval_top_k=config.context_retrieval_top_k,
        context_recent_window=config.context_recent_turns,
    )


def _build_cost_reconciler(
    config: AppConfig,
    *,
    typed_uow_factory: Callable[[], UnitOfWork],
    http_client: Any,
    control_uow_factory: Callable[[], UnitOfWork],
    scan_uow_factories_provider: Callable[[], Awaitable[list[Callable[[], UnitOfWork]]]]
    | None = None,
) -> CostReconciler | None:
    """按配置装配成本对账任务；未配置 PAT 时返回 None（关闭对账）。"""
    if not config.new_api_pat.strip():
        LOGGER.info("未配置 AGENTOS_NEW_API_PAT，成本对账已关闭")
        return None
    from agentos.infrastructure.http.new_api_client import NewApiClient
    from agentos.infrastructure.http.new_api_log_cost_lookup import NewApiLogCostLookup

    client = NewApiClient(
        base_url=config.new_api_site_base_url,
        api_key=config.new_api_pat,
        http_client=http_client,
        timeout_seconds=config.new_api_timeout_seconds,
    )
    lookup = NewApiLogCostLookup(client, quota_per_unit=config.new_api_quota_per_unit)
    return CostReconciler(
        uow_factory=typed_uow_factory,
        cost_lookup=lookup,
        interval_seconds=config.cost_reconciliation_interval_seconds,
        window_seconds=config.cost_reconciliation_window_seconds,
        control_uow_factory=control_uow_factory,
        scan_uow_factories_provider=scan_uow_factories_provider,
    )


def _build_settings_resolver(
    uow_factory: Callable[[], UnitOfWork], defaults: SettingsDefaults
) -> Any:
    """构建 Worker 进程的设置解析器（带进程内缓存，TTL 兜底）。

    默认值来自 .env（`defaults`），使数据库数据丢失时仍由文件层兜底。

    必须传按租户路由的 UoW 工厂（``typed_uow_factory``），不能传主连接池：
    多库模式下租户覆盖写在租户库，绑定主池会永远读到平台默认，审批策略、
    配额等租户设置全部失效。调用发生在 handler 的 tenant_scope 内，路由
    能解析到正确库。
    """
    from agentos.application.settings_resolver import CachedSettingsResolver
    from agentos.capability.attachment_catalog import DEFAULT_CATALOG

    return CachedSettingsResolver(
        uow_factory=uow_factory,
        catalog=DEFAULT_CATALOG,
        descriptors=defaults.descriptors(),
    )


def _quota_limits_resolver(
    settings_resolver: Any,
) -> Callable[[str], Awaitable[Any]] | None:
    """把租户设置解析成 QuotaLimits；设置系统不可用时由 QuotaService 回落默认。"""
    if settings_resolver is None:
        return None

    from agentos.application.quota_service import QuotaLimits

    async def resolve(tenant_id: str) -> QuotaLimits:
        snapshot = await settings_resolver.resolve(tenant_id)
        return QuotaLimits(
            token_limit_per_hour=snapshot.quota_token_limit_per_hour,
            tool_calls_limit_per_hour=snapshot.quota_tool_calls_limit_per_hour,
            max_inflight_tasks=snapshot.quota_max_inflight_tasks,
        )

    return resolve


def _build_tool_executor(
    *,
    uow_factory: Callable[[], UnitOfWork],
    artifact_storage_dir: str,
    artifact_sink_factory: Any | None = None,
    quota_limits_resolver: Callable[[str], Awaitable[Any]] | None = None,
    permission_cache: Any | None = None,
    settings_defaults: Any | None = None,
) -> tuple[AuthorizedToolExecutor, McpConnectionPool]:
    """装配工具执行链路：注册表路由 → inprocess:// 或 MCP 插件。

    统一走 AuthorizedToolExecutor：
      - 内置工具（inprocess://）→ InProcessToolExecutor（进程内）
      - 外部插件（http:// / https://）→ McpToolExecutor（MCP Streamable HTTP）
    外部插件的会话由 ``McpConnectionPool`` 复用，返回值携带该池，
    由 run_worker 在进程退出时统一关闭；
    mcp 依赖缺失时不阻断启动，仅在真正调用外部插件时由执行器报出明确错误。
    """
    from agentos.application.authorized_tool_executor import AuthorizedToolExecutor
    from agentos.infrastructure.mcp.tool_executor import McpToolExecutor
    from agentos.infrastructure.tools.admin_tools import (
        set_uow_factory as set_admin_uow_factory,
    )
    from agentos.infrastructure.tools.builtin_tools import register_all_builtin_tools
    from agentos.infrastructure.tools.inline_attachment_resolver import (
        InlineAttachmentResolverFactory,
    )
    from agentos.infrastructure.tools.inprocess_executor import InProcessToolExecutor
    from agentos.infrastructure.tools.memory_tools import (
        set_uow_factory as set_memory_uow_factory,
    )
    from agentos.infrastructure.tools.ops_tools import set_uow_factory

    register_all_builtin_tools()
    # 可观测性工具需要读租户库：注入与任务执行同款的按租户路由工厂，
    # 工具内部再显式进 tenant_scope(ctx.tenant_id)，模型无法指定租户。
    set_uow_factory(uow_factory)
    # 管理域只读工具（插件/工具清单）同样按租户库查询，独立注入。
    set_admin_uow_factory(uow_factory)
    # 跨会话长期记忆工具同样按租户库查询与写入。
    set_memory_uow_factory(uow_factory)
    sink_factory = artifact_sink_factory
    if sink_factory is None and artifact_storage_dir.strip():
        from agentos.infrastructure.storage.local_artifact_store import (
            LocalArtifactSinkFactory,
        )

        sink_factory = LocalArtifactSinkFactory(
            root=artifact_storage_dir,
            uow_factory=uow_factory,
        )
        LOGGER.info("产物写入已启用，存储目录=%s", artifact_storage_dir)
    elif sink_factory is None:
        LOGGER.info("未配置产物存储后端，文档写入工具不启用")

    inprocess_executor = InProcessToolExecutor(
        InlineAttachmentResolverFactory(),
        artifact_sink_factory=sink_factory,
    )
    mcp_pool = McpConnectionPool()
    endpoint_executor = McpToolExecutor(inprocess_executor=inprocess_executor, pool=mcp_pool)
    # 策略检查与配额：策略引擎判定工具可用性 / 配额；配额限额来自租户设置，
    # 未配置时为 0（不限制）。配置后才真正阻断超额调用。
    from agentos.application.policy_engine import PolicyEngine
    from agentos.application.quota_service import QuotaService

    approval_gate = None
    if settings_defaults is not None:
        from agentos.application.tool_approval_gate import ToolApprovalGate

        approval_gate = ToolApprovalGate(uow_factory=uow_factory, defaults=settings_defaults)
    executor = AuthorizedToolExecutor(
        uow_factory=uow_factory,
        endpoint_executor=endpoint_executor,
        policy_engine=PolicyEngine(),
        quota_service=QuotaService(
            uow_factory,
            limits_resolver=quota_limits_resolver,
        ),
        permission_cache=permission_cache,
        approval_gate=approval_gate,
    )
    return executor, mcp_pool


def _build_context_adapters(
    config: AppConfig,
    *,
    pool: asyncpg.Pool,
    ai_adapter: Any,
    uow_factory: Callable[[], UnitOfWork],
) -> tuple[Callable[[Any], ContextEngine], Any, Any, Any]:
    """构建正式 Application ContextEngine、ES Indexer/Retriever 与历史 Chunk 索引器。"""
    if not config.es_url:
        raise RuntimeError("Worker 需要配置 AGENTOS_ES_URL")

    try:
        from elasticsearch import AsyncElasticsearch
    except ImportError as exc:
        raise RuntimeError("Worker 需要安装 elasticsearch[async]") from exc

    from agentos.application.usage_ledger import UoWFactory, UsageLedger
    from agentos.infrastructure.elasticsearch.context_retriever import (
        ElasticsearchContextRetriever,
    )
    from agentos.infrastructure.elasticsearch.event_indexer import ElasticsearchEventIndexer

    embedding = ai_adapter.embedding
    compressor = ai_adapter.compressor
    reranker: RerankerPort = ai_adapter.reranker

    es_client = AsyncElasticsearch(
        hosts=[config.es_url],
        api_key=config.es_api_key or None,
    )
    pg_reader = _PoolEventReader(pool)
    es_event_store = ElasticsearchAgentEventStoreReader(es_client, index_name=config.es_index_name)
    context_event_reader = FallbackAgentEventStoreReader(es_event_store, pg_reader)
    usage_recorder = UsageLedger(cast(UoWFactory, lambda: PostgresUnitOfWork(pool)))
    retriever: ContextRetrieverPort = ElasticsearchContextRetriever(
        es_client=es_client,
        embedding_port=embedding,
        reranker_port=reranker,
        pg_event_store=pg_reader,
        index_name=config.es_index_name,
        usage_recorder=usage_recorder,
        embedding_model=config.embedding_model,
        reranker_model=config.reranker_model or None,
    )
    # 内置工具是模块级函数，没有依赖容器：按 ops_tools.set_uow_factory 的既有
    # 方式注入这个进程共享的历史检索器，工具本体仍走普通 inprocess 调用链。
    from agentos.infrastructure.tools.history_tools import set_retriever

    set_retriever(retriever)
    indexer = ElasticsearchEventIndexer(
        es_client=es_client,
        embedding_port=embedding,
        index_name=config.es_write_index_name,
        embedding_dims=config.embedding_dims,
        usage_recorder=usage_recorder,
        embedding_model=config.embedding_model,
        content_analyzer=config.es_content_analyzer,
    )
    # 历史 Chunk 索引（ES 主检索路径）；索引名为空时整体不装配。
    history_indexer: Any = None
    if config.history_es_index_name and config.history_es_write_index_name:
        from agentos.infrastructure.elasticsearch.history_chunk_index import (
            HistoryChunkIndexer,
        )

        history_indexer = HistoryChunkIndexer(
            es_client=es_client,
            embedding_port=embedding,
            write_index=config.history_es_write_index_name,
            embedding_dims=config.embedding_dims,
            content_analyzer=config.es_content_analyzer,
            usage_recorder=usage_recorder,
            embedding_model=config.embedding_model,
        )

        # Chunk 级历史检索与链式读取：history.search / history.get_chain 的共享依赖。
        from agentos.infrastructure.elasticsearch.history_chain_reader import (
            HistoryChainReader,
        )
        from agentos.infrastructure.elasticsearch.history_chunk_searcher import (
            ElasticsearchHistoryChunkSearcher,
        )
        from agentos.infrastructure.tools.history_tools import (
            set_history_chain_reader,
            set_history_searcher,
        )

        history_searcher = ElasticsearchHistoryChunkSearcher(
            es_client=es_client,
            embedding_port=embedding,
            index_name=config.history_es_index_name,
            reranker_port=reranker,
            max_tokens=config.history_search_max_tokens,
            usage_recorder=usage_recorder,
            embedding_model=config.embedding_model,
            reranker_model=config.reranker_model or None,
            uow_factory=uow_factory,
        )
        set_history_searcher(history_searcher)
        set_history_chain_reader(
            HistoryChainReader(
                es_client=es_client,
                index_name=config.history_es_index_name,
                uow_factory=uow_factory,
                max_tokens=config.history_search_max_tokens,
            )
        )

    def context_engine_factory(event_store: Any) -> ContextEngine:
        return ContextEngine(
            event_reader=context_event_reader,
            event_writer=event_store,
            retriever=retriever,
            compressor=compressor,
            usage_recorder=usage_recorder,
            compressor_model=config.compressor_model,
        )

    LOGGER.info(
        "Worker 正式上下文适配器已就绪",
        extra={
            "es_index": config.es_index_name,
            "es_write_index": config.es_write_index_name,
            "embedding_model": config.embedding_model,
            "embedding_dims": config.embedding_dims,
            "reranker_enabled": bool(config.reranker_model),
            "history_index": config.history_es_index_name,
        },
    )
    return context_engine_factory, indexer, es_client, history_indexer


def _build_model_gateway(ai_adapter: Any) -> object:
    """Build the ModelGateway from the configured unified AI adapter."""
    from agentos.runtime.model_gateway import ModelGateway

    return ModelGateway(adapter=ai_adapter.model)
