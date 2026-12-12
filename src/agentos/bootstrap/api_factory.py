"""FastAPI 应用工厂与 lifespan 生命周期管理。

位于 bootstrap 层（组合根），是唯一允许同时引用 interface 和 infrastructure 的模块。

规则：
- create_app() 是唯一组装 FastAPI 实例的入口。
- asyncpg 连接池在 lifespan 中创建和关闭，禁止在路由或应用层直接持有连接。
- RunApplicationService 在连接池就绪后注入容器，路由层通过容器访问服务，禁止直接持有 Repository。
- TokenVerifier 由外部注入测试实现或根据配置创建生产级 JWT 验证器。
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast

import asyncpg  # type: ignore[import-untyped]
from fastapi import FastAPI

from agentos.application.agent_event_store import (
    ElasticsearchAgentEventStoreReader,
    FallbackAgentEventStoreReader,
)
from agentos.application.context_engine import ContextEngine
from agentos.application.run_repository import RunNotFoundError, RunRepository
from agentos.application.run_service import RunApplicationService
from agentos.application.use_cases.create_step import RunNotActiveError
from agentos.application.use_cases.update_run_status import RunAlreadyTerminalError
from agentos.bootstrap.config import AppConfig
from agentos.bootstrap.container import build_container
from agentos.capability.attachment_catalog import DEFAULT_CATALOG
from agentos.domain.event import AgentEvent
from agentos.domain.ports import UnitOfWork
from agentos.infrastructure.postgres.run_repository import PostgresRunRepository
from agentos.interface.errors import (
    handle_agent_os_error,
    handle_authentication_error,
    handle_authorization_error,
    handle_run_already_terminal,
    handle_run_not_active,
    handle_run_not_found,
    handle_unhandled_exception,
)
from agentos.interface.middleware import RequestIdMiddleware
from agentos.interface.routes import artifacts as artifacts_router
from agentos.interface.routes import health as health_router
from agentos.interface.routes import metrics as metrics_router
from agentos.interface.routes import plugins as plugins_router
from agentos.interface.routes import runs as runs_router
from agentos.interface.routes import sessions as sessions_router
from agentos.interface.routes import settings as settings_router
from agentos.interface.routes import skills as skills_router
from agentos.security.ports import (
    AuthenticationError,
    AuthorizationError,
    TokenVerifier,
)
from agentos.security.request_security import (
    DefaultTenantScopeResolver,
    observability_authorization_service,
)

if TYPE_CHECKING:
    from agentos.domain.ports import EventStore

LOGGER = logging.getLogger(__name__)

# 对外声明的 API 版本，与 docs/api/README.md 的变更记录保持一致。
_API_VERSION = "0.27.0"


class _PoolEventReader:
    """Pool-level read-only wrapper for PostgresAgentEventStore.

    PostgresAgentEventStore is connection-scoped (bound to a UoW transaction connection)
    and cannot accept a pool directly.  This wrapper acquires and releases a
    connection per call; it is used only by ElasticsearchContextRetriever to
    hydrate PG payloads for ES-matched events, never inside a transaction.
    """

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
                    session_id, tenant_id, after_sequence=after_sequence
                )

    async def latest_sequence(self, session_id: uuid.UUID, tenant_id: str) -> int | None:
        from agentos.infrastructure.postgres.event_store import PostgresAgentEventStore

        async with self._pool.acquire() as conn:
            from agentos.infrastructure.postgres.tenant_session import tenant_transaction

            async with tenant_transaction(conn):
                store = PostgresAgentEventStore(conn)
                return await store.latest_sequence(session_id, tenant_id)


async def _build_production_context_adapters(
    config: AppConfig,
    pool: asyncpg.Pool,
    uow_pool_provider: Callable[[], asyncpg.Pool],
) -> tuple[Any, Any, Any, Any, Any, Any]:
    """Assemble production context adapters backed by New API.

    The caller owns the lifecycle of the shared HTTP and Elasticsearch clients.
    uow_pool_provider 用于 UsageLedger 的 UoW 工厂(多库模式下按租户路由)。
    """
    try:
        from elasticsearch import AsyncElasticsearch
    except ImportError as exc:
        raise RuntimeError(
            "生产环境需要 elasticsearch-py[async]，请执行 pip install 'elasticsearch[async]'"
        ) from exc

    import httpx

    from agentos.application.usage_ledger import UoWFactory, UsageLedger
    from agentos.infrastructure.ai.factory import build_ai_adapter
    from agentos.infrastructure.elasticsearch.context_retriever import ElasticsearchContextRetriever
    from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

    httpx_client = httpx.AsyncClient()
    es_client: Any | None = None
    try:
        ai_adapter = build_ai_adapter(config, http_client=httpx_client)
        es_client = AsyncElasticsearch(
            hosts=[config.es_url],
            api_key=config.es_api_key or None,
        )
        pg_event_store = _PoolEventReader(pool)
        es_event_store = ElasticsearchAgentEventStoreReader(
            es_client, index_name=config.es_index_name
        )
        context_event_reader = FallbackAgentEventStoreReader(es_event_store, pg_event_store)
        usage_recorder = UsageLedger(
            cast(UoWFactory, lambda: PostgresUnitOfWork(uow_pool_provider))
        )
        retriever = ElasticsearchContextRetriever(
            es_client=es_client,
            embedding_port=ai_adapter.embedding,
            reranker_port=ai_adapter.reranker,
            pg_event_store=pg_event_store,
            index_name=config.es_index_name,
            usage_recorder=usage_recorder,
            embedding_model=config.embedding_model,
            reranker_model=config.reranker_model or None,
        )
        return (
            retriever,
            ai_adapter.compressor,
            usage_recorder,
            httpx_client,
            es_client,
            context_event_reader,
        )
    except Exception:
        if es_client is not None:
            await es_client.close()
        await httpx_client.aclose()
        raise


def _build_quota_service(
    *,
    uow_factory: Any,
    settings_resolver: Any,
    settings_defaults: Any,
) -> Any:
    """API 进程的配额服务：限额来自租户设置，缺省回落 .env 文件默认。

    只有配额查询与进程内并发准入；计费、余额、套餐定价不在这里。
    """
    from agentos.application.quota_service import QuotaLimits, QuotaService

    defaults = settings_defaults.snapshot(DEFAULT_CATALOG)

    async def resolve(tenant_id: str) -> QuotaLimits:
        snapshot = await settings_resolver.resolve(tenant_id)
        return QuotaLimits(
            token_limit_per_hour=snapshot.quota_token_limit_per_hour,
            tool_calls_limit_per_hour=snapshot.quota_tool_calls_limit_per_hour,
            max_inflight_tasks=snapshot.quota_max_inflight_tasks,
        )

    return QuotaService(
        uow_factory,
        limits=QuotaLimits(
            token_limit_per_hour=defaults.quota_token_limit_per_hour,
            tool_calls_limit_per_hour=defaults.quota_tool_calls_limit_per_hour,
            max_inflight_tasks=defaults.quota_max_inflight_tasks,
        ),
        limits_resolver=resolve,
    )


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Manage the full lifecycle of asyncpg pool and external adapter clients.

    On startup: create the pool, build adapters, inject everything into the container.
    On shutdown: close pool, ES client and httpx client in order.
    """
    config: AppConfig = app.state.config
    pool: asyncpg.Pool | None = None
    # 未配置数据库时不会创建，但关停路径必须能安全跳过（否则 UnboundLocalError）。
    tenant_pools = None
    _httpx_client = None
    _es_client = None
    stream_bus = None
    settings_bus = None
    settings_listen_task = None
    authorization_bus = None
    authorization_listen_task = None
    s3_client: Any = None

    LOGGER.info(
        "AgentOS 启动",
        extra={"environment": config.environment},
    )

    # 实时增量中继挂在 RabbitMQ 上：它是任务执行的硬依赖，不会像可选组件
    # （如 Redis）那样一宕机就把流式打回 15 秒轮询。
    if config.enable_token_streaming and config.rabbitmq_url:
        from agentos.infrastructure.queue.rabbitmq_stream_bus import (
            RabbitMQTokenStreamBus,
        )

        stream_bus = RabbitMQTokenStreamBus(config.rabbitmq_url)
        app.state.container = replace(
            app.state.container,
            token_stream_subscriber=stream_bus,
        )
        LOGGER.info("RabbitMQ 实时增量订阅器已就绪")

    if config.database_url:
        LOGGER.info("正在初始化数据库连接池", extra={"environment": config.environment})
        pool = await asyncpg.create_pool(
            config.database_url,
            min_size=config.database_pool_min,
            max_size=config.database_pool_max,
            command_timeout=30,
        )
        # /metrics 业务投影：优先控制通道（跨租户全局视角），回落主池。
        from agentos.bootstrap.metrics_runtime import set_metrics_pool

        control_dsn = config.control_database_url.strip()
        metrics_pool: asyncpg.Pool | None = None
        if control_dsn:
            metrics_pool = await asyncpg.create_pool(control_dsn, min_size=1, max_size=2)
            set_metrics_pool(metrics_pool)
        else:
            set_metrics_pool(pool)

        # 租户分库路由(模板为空时单库兼容,pool_for 恒返回主池)。
        from agentos.bootstrap.tenant_routing import build_tenant_pool_manager

        tenant_pools = build_tenant_pool_manager(
            config, main_pool=pool, control_pool=metrics_pool or pool
        )
        # /metrics 业务投影跨库聚合:多库模式枚举租户库求和;单库模式 provider
        # 返回空列表,由路由回落单池(行为不变)。
        from agentos.bootstrap.metrics_runtime import set_metrics_pools_provider

        if tenant_pools.multi_db_enabled:

            async def _metrics_tenant_pools() -> list[asyncpg.Pool]:
                entries = await tenant_pools.known_tenant_pools()
                return [tenant_pool for _, tenant_pool in entries]

            set_metrics_pools_provider(_metrics_tenant_pools)
        else:
            set_metrics_pools_provider(None)
        repo: RunRepository = PostgresRunRepository(pool=pool)
        service = RunApplicationService(repo)

        from agentos.application.usage_query_service import UsageQueryService
        from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

        def _uow_factory() -> PostgresUnitOfWork:
            return PostgresUnitOfWork(tenant_pools.pool_for_current)

        typed_uow_factory = cast(Callable[[], UnitOfWork], _uow_factory)

        # 平台插件向租户库传播：可见性 SQL 只在单库内成立，控制库里的
        # 管理员插件必须复制进租户库，否则模型看不到这些工具。
        from agentos.bootstrap.platform_plugin_sync import PlatformPluginSync

        platform_plugin_sync = PlatformPluginSync(
            source_uow_factory=typed_uow_factory,
            pool_manager=tenant_pools,
        )

        # 平台 Skill 向租户库传播：与插件同一问题（可见性 SQL 只在单库内成立）。
        from agentos.bootstrap.platform_skill_sync import PlatformSkillSync

        platform_skill_sync = PlatformSkillSync(
            source_uow_factory=typed_uow_factory,
            pool_manager=tenant_pools,
        )

        (
            context_retriever,
            context_compressor,
            usage_recorder,
            _httpx_client,
            _es_client,
            context_event_reader,
        ) = await _build_production_context_adapters(config, pool, tenant_pools.pool_for_current)

        def _context_engine_factory(event_store: EventStore) -> ContextEngine:
            return ContextEngine(
                event_reader=context_event_reader,
                event_writer=event_store,
                retriever=context_retriever,
                compressor=context_compressor,
                usage_recorder=usage_recorder,
                compressor_model=config.compressor_model,
            )

        # 平台 Skill 同步消息的目标租户枚举器：分库模式枚举租户库（目录），
        # 单库模式空列表（SkillService 不产出同步消息）。
        async def _skill_sync_targets() -> list[str]:
            if not tenant_pools.multi_db_enabled:
                return []
            from agentos.bootstrap.tenant_routing import list_authorization_tenant_ids

            return await list_authorization_tenant_ids(
                tenant_pools, control_pool=metrics_pool or pool
            )

        app.state.container = replace(
            app.state.container,
            run_repository=repo,
            run_service=service,
            uow_factory=typed_uow_factory,
            context_retriever=context_retriever,
            context_compressor=context_compressor,
            context_engine_factory=_context_engine_factory,
            plugin_sync=platform_plugin_sync,
            skill_sync=platform_skill_sync,
            skill_sync_targets=_skill_sync_targets,
            usage_service=UsageQueryService(uow_factory=typed_uow_factory),
        )
        LOGGER.info(
            "数据库连接池初始化完成，RunApplicationService、UnitOfWork 工厂和 "
            "ContextEngine 工厂已就绪"
        )

        # 可变设置：解析器（带缓存）+ 失效总线 + 应用服务
        from agentos.application.settings_registry import SettingsDefaults
        from agentos.application.settings_resolver import CachedSettingsResolver
        from agentos.application.settings_service import SettingsApplicationService
        from agentos.capability.attachment_catalog import DEFAULT_CATALOG
        from agentos.infrastructure.redis_settings_invalidation import (
            RedisSettingsInvalidationBus,
        )

        # 文件层默认值由 .env 决定：数据库无对应行时作为有效默认，DB 丢失也可兜底。
        settings_defaults = SettingsDefaults.from_config(config)
        descriptors = settings_defaults.descriptors()
        settings_resolver = CachedSettingsResolver(
            uow_factory=typed_uow_factory,
            catalog=DEFAULT_CATALOG,
            descriptors=descriptors,
        )
        settings_bus = None
        if config.redis_url:
            settings_bus = RedisSettingsInvalidationBus(config.redis_url, settings_resolver)
        settings_service = SettingsApplicationService(
            uow_factory=typed_uow_factory,
            resolver=settings_resolver,
            catalog=DEFAULT_CATALOG,
            invalidation_bus=settings_bus,
            descriptors=descriptors,
        )
        app.state.container = replace(
            app.state.container,
            settings_resolver=settings_resolver,
            settings_invalidation_bus=settings_bus,
            settings_service=settings_service,
            settings_defaults=settings_defaults.snapshot(DEFAULT_CATALOG),
            quota_service=_build_quota_service(
                uow_factory=typed_uow_factory,
                settings_resolver=settings_resolver,
                settings_defaults=settings_defaults,
            ),
        )

        # 订阅其他进程的设置失效广播（Redis 不可用时静默降级，由 TTL 兜底收敛）
        settings_listen_task = None
        if settings_bus is not None:
            settings_listen_task = asyncio.create_task(
                settings_bus.listen(), name="settings-invalidation-listen"
            )
        LOGGER.info("平台设置系统已就绪")

        # 授权快照同步：控制面启动时主动拉取，Redis 通知后由同步服务刷新本地副本。
        if config.chat_auth_url and config.chat_auth_client_id and config.redis_url:
            from agentos.application.authorization_snapshot_service import (
                AuthorizationSnapshotSyncService,
            )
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
                from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

                with tenant_scope(tenant_id):
                    async with PostgresUnitOfWork(tenant_pools.pool_for_current) as active:
                        yield active

            from agentos.application.authorization_cache import AuthorizationSnapshotCache

            authorization_cache = AuthorizationSnapshotCache()
            snapshot_sync = AuthorizationSnapshotSyncService(
                uow_factory=_authorization_uow,
                client=auth_client,
                cache=authorization_cache,
            )
            # 多库模式枚举目录里的租户库；单库模式从控制库 tenants 表枚举 slug
            # （都落主池）。不枚举的话启动后本地快照为空，所有工具调用默认拒绝。
            from agentos.bootstrap.tenant_routing import list_authorization_tenant_ids

            async def _authorization_tenants() -> list[str]:
                return await list_authorization_tenant_ids(
                    tenant_pools, control_pool=metrics_pool or pool
                )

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
            app.state.container = replace(
                app.state.container,
                authorization_snapshot_sync=snapshot_sync,
                authorization_snapshot_bus=authorization_bus,
                authorization_cache=authorization_cache,
            )

            # 权限目录注册：接口权限（扫描路由注解得到）+ 内置工具权限，幂等对账。
            # 失败不阻断启动——chat-auth 不可用时 AgentOS 仍能以本地快照运行。
            from agentos.application.permission_registrar import (
                PermissionRegistrar,
                unknown_api_permissions,
            )
            from agentos.interface.permission_guard import collect_permission_codes

            api_codes = collect_permission_codes(app.routes)
            unknown = unknown_api_permissions(api_codes)
            if unknown:
                # 路由声明了目录里没有的权限码：注册时会缺父级定义，必须先修代码。
                LOGGER.error("接口权限码未在权限目录中定义", extra={"codes": unknown})
            try:
                registrar = PermissionRegistrar(uow_factory=typed_uow_factory, client=auth_client)
                registered = await registrar.register_builtin_permissions(api_codes)
                LOGGER.info(
                    "权限目录注册完成",
                    extra={"count": registered, "api_permissions": len(api_codes)},
                )
            except Exception:
                LOGGER.exception("权限目录注册失败（chat-auth 不可用或权限码被拒）")

        from agentos.bootstrap.builtin_plugins import bootstrap_builtin_plugins

        await bootstrap_builtin_plugins(typed_uow_factory)

        # 多库模式：控制库之外，每个租户库也要预装（幂等）。原先只有 worker
        # 启动时扫租户库，API 进程单独启动时租户库里仍是旧的插件声明，
        # 按插件下钻查工具就会漏数据。
        if tenant_pools.multi_db_enabled:
            from agentos.bootstrap.tenant_routing import known_tenant_uow_factories

            for factory in await known_tenant_uow_factories(tenant_pools):
                try:
                    await bootstrap_builtin_plugins(factory)
                except Exception:
                    LOGGER.exception("租户库内置插件引导失败（跳过，下轮启动重试）")
            # 内置插件之后，把管理员上传的平台插件也补进各租户库。
            await platform_plugin_sync.sync_all()
            # 平台 Skill 同样要在启动时补进各租户库（Session 校验与
            # skills.search 都在租户库内查）。
            await platform_skill_sync.sync_all()

        # 租户管理（控制面）：tenants 注册表在控制库（未单独配置控制 DSN 时
        # 即主库），UoW 必须固定控制池，不能用按租户头路由的默认
        # uow_factory——否则分库模式下会路由到租户库，查不到注册表。
        # 配置了分库模板时注入 TenantProvisioner，创建租户即建库。
        from agentos.application.tenant_manager import TenantManager
        from agentos.bootstrap.tenant_bootstrap import TenantBuiltinBootstrap

        control_pool = metrics_pool or pool
        provisioner = None
        if config.tenant_database_url_template.strip():
            from agentos.infrastructure.postgres.provisioner import TenantProvisioner

            # 管理连接用控制通道 DSN（BYPASSRLS，建库需要）；未单独配置时
            # 回落主库 DSN（本地超级用户天然可建库）。
            admin_dsn = config.control_database_url.strip() or config.database_url
            provisioner = TenantProvisioner(
                template=config.tenant_database_url_template,
                admin_dsn=admin_dsn,
            )
        # 与默认 uow_factory 同款的 cast：PostgresUnitOfWork 的 __aexit__ 签名
        # 与 UnitOfWork Port 存在既有的协变差异，组装点统一 cast 收口。
        tenant_uow_factory = cast(
            Callable[[], UnitOfWork],
            lambda: PostgresUnitOfWork(control_pool),
        )
        # 租户状态守卫：被暂停/删除的租户不得继续调用业务接口。查询必须走
        # 控制池（tenants 注册表在控制库），不能复用按租户头路由的 UoW。
        from agentos.application.tenant_status_guard import TenantStatusGuard

        tenant_status_guard = TenantStatusGuard(uow_factory=tenant_uow_factory)
        # 数据导出读租户库（单库部署下回落到主池），只读，不参与事务边界。
        from agentos.infrastructure.postgres.tenant_export_reader import (
            TenantDataExportReader,
        )

        tenant_manager = TenantManager(
            uow_factory=tenant_uow_factory,
            provisioner=provisioner,
            # 分库模式：新建租户即向该租户库预装内置插件/工具，无需重启 worker。
            bootstrapper=(
                TenantBuiltinBootstrap(
                    tenant_pools,
                    platform_plugin_sync=platform_plugin_sync,
                    platform_skill_sync=platform_skill_sync,
                )
                if provisioner is not None
                else None
            ),
            # 暂停/恢复/删除后立即失效入口守卫的缓存。
            status_guard=tenant_status_guard,
            exporter=TenantDataExportReader(pool_manager=tenant_pools),
        )
        from agentos.application.sandbox_credential_service import SandboxCredentialService
        from agentos.infrastructure.sandbox.envelope_crypto import build_sandbox_cipher

        sandbox_cipher = build_sandbox_cipher(
            raw_master_key=config.sandbox_master_key,
            environment=config.environment,
        )
        sandbox_credential_service = SandboxCredentialService(
            uow_factory=cast(Callable[[], UnitOfWork], app.state.container.uow_factory),
            cipher=sandbox_cipher,
        )
        from agentos.infrastructure.storage.s3_artifact_store import (
            CompositeArtifactBlobReader,
            S3ObjectClient,
            S3StorageConfig,
        )

        if config.artifact_storage_backend == "s3":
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
            LOGGER.info("产物读取器已启用 S3 对象存储模式（bucket=%s）", config.s3_bucket)
        artifact_blob_reader = (
            CompositeArtifactBlobReader(
                s3_client=s3_client,
                local_root=config.artifact_storage_dir.strip() or None,
            )
            if (s3_client is not None or config.artifact_storage_dir.strip())
            else None
        )
        app.state.container = replace(
            app.state.container,
            tenant_manager=tenant_manager,
            tenant_status_guard=tenant_status_guard,
            sandbox_credential_service=sandbox_credential_service,
            artifact_blob_reader=artifact_blob_reader,
        )
        LOGGER.info(
            "租户管理服务已就绪（provisioner=%s）",
            "已配置" if provisioner is not None else "未配置（单库模式）",
        )
    else:
        LOGGER.warning("未配置 AGENTOS_DATABASE_URL，数据库功能不可用（仅本地开发模式）")

    # MCP 会话任务组必须在连接池关闭前退出，否则在途工具调用会拿到已关闭的池。
    mcp_manager = getattr(app.state, "mcp_session_manager", None)
    mcp_stack = contextlib.AsyncExitStack()
    if mcp_manager is not None:
        await mcp_stack.enter_async_context(mcp_manager.run())

    try:
        yield
    finally:
        await mcp_stack.aclose()
        from agentos.bootstrap.metrics_runtime import (
            get_metrics_pool,
            set_metrics_pool,
            set_metrics_pools_provider,
        )

        set_metrics_pools_provider(None)
        metrics_pool = get_metrics_pool()
        if metrics_pool is not None and metrics_pool is not pool:
            await metrics_pool.close()
        set_metrics_pool(None)
        try:
            if tenant_pools is not None:
                await tenant_pools.aclose_all()
        except Exception:
            LOGGER.exception("关闭租户连接池失败")
        if authorization_listen_task is not None:
            authorization_listen_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await authorization_listen_task
        if authorization_bus is not None:
            await authorization_bus.aclose()
        if settings_listen_task is not None:
            settings_listen_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await settings_listen_task
        if settings_bus is not None:
            await settings_bus.aclose()
        if stream_bus is not None:
            await stream_bus.aclose()
        if pool is not None:
            LOGGER.info("正在关闭数据库连接池")
            await pool.close()
            LOGGER.info("数据库连接池已关闭")
        if _es_client is not None:
            await _es_client.close()
            LOGGER.info("Elasticsearch 客户端已关闭")
        if _httpx_client is not None:
            await _httpx_client.aclose()
            LOGGER.info("httpx 客户端已关闭")
        if s3_client is not None:
            await s3_client.aclose()
            LOGGER.info("S3 对象存储客户端已关闭")


def create_app(
    config: AppConfig | None = None,
    token_verifier: TokenVerifier | None = None,
) -> FastAPI:
    """创建并配置 FastAPI 应用实例。

    config: 不传则从环境变量自动加载。
    token_verifier: 可注入测试或部署环境的真实 TokenVerifier；未注入时根据
        JWKS 配置创建生产级 JwtVerifier。
    """
    cfg = config or AppConfig.from_env()
    verifier = token_verifier or _build_default_verifier(cfg)

    container = build_container(cfg)
    container_with_verifier = replace(
        container,
        token_verifier=verifier,
        tenant_scope_resolver=DefaultTenantScopeResolver(),
        authorization_service=observability_authorization_service(),
    )

    app = FastAPI(
        title="AgentOS API",
        description=(
            "通用 Agent Runtime HTTP 接口：单一通用 Agent 能力，"
            "提供 Session、Task、AgentRun 和 AgentStep 的完整生命周期管理，"
            "以及插件与工具管理、OS 基座权限和 SSE 事件流订阅能力。"
        ),
        version=_API_VERSION,
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=_lifespan,
    )

    app.state.config = cfg
    app.state.container = container_with_verifier

    app.add_middleware(RequestIdMiddleware)
    # HTTP 指标中间件（纯 ASGI，统计请求计数/延迟/进行中，路径用路由模板防基数爆炸）。
    from agentos.infrastructure.observability.metrics import HttpMetricsMiddleware

    app.add_middleware(HttpMetricsMiddleware)

    # 每租户入口限流（认证依赖内按 principal.tenant_id 取令牌）；
    # 未配置（per_minute=0）时保持 None，各依赖零开销放行。
    from agentos.bootstrap.rate_limit_runtime import set_rate_limiter
    from agentos.infrastructure.throttling.token_bucket import TokenBucketRateLimiter

    if cfg.rate_limit_per_minute > 0:
        set_rate_limiter(
            TokenBucketRateLimiter(
                per_minute=cfg.rate_limit_per_minute,
                burst=cfg.rate_limit_burst or None,
            )
        )
        LOGGER.info(
            "入口限流已启用，每租户 %d 请求/分钟（进程内令牌桶）",
            cfg.rate_limit_per_minute,
        )
    else:
        set_rate_limiter(None)

    app.include_router(health_router.router)
    app.include_router(metrics_router.router)
    app.include_router(runs_router.router)
    app.include_router(sessions_router.router)
    app.include_router(artifacts_router.router)
    app.include_router(plugins_router.router)
    app.include_router(skills_router.router)
    from agentos.interface.routes import memories as memories_router
    from agentos.interface.routes import sandbox as sandbox_router

    app.include_router(memories_router.router)
    app.include_router(sandbox_router.router)
    from agentos.interface.routes import tools as tools_router

    app.include_router(tools_router.router)
    app.include_router(settings_router.router)
    from agentos.interface.routes import admin as admin_router
    from agentos.interface.routes import os_permissions as os_permissions_router
    from agentos.interface.routes import tenants as tenants_router

    app.include_router(tenants_router.router)
    app.include_router(admin_router.router)
    app.include_router(os_permissions_router.router)
    from agentos.interface.routes import approvals as approvals_router

    app.include_router(approvals_router.router)

    from agentos.interface.routes import usage as usage_router

    app.include_router(usage_router.router)

    app.add_exception_handler(AuthenticationError, handle_authentication_error)  # type: ignore[arg-type]
    app.add_exception_handler(AuthorizationError, handle_authorization_error)  # type: ignore[arg-type]
    app.add_exception_handler(RunNotFoundError, handle_run_not_found)  # type: ignore[arg-type]
    app.add_exception_handler(RunAlreadyTerminalError, handle_run_already_terminal)  # type: ignore[arg-type]
    app.add_exception_handler(RunNotActiveError, handle_run_not_active)  # type: ignore[arg-type]
    # 平台管理域：X-AgentOS-Tenant 头缺失/非法 → 400 VALIDATION_ERROR；
    # 领域错误（AgentOSError 子类）→ 统一 ErrorResponse 映射。
    from agentos.domain.errors import AgentOSError
    from agentos.interface.platform_auth import (
        InvalidTenantHeaderError,
        handle_invalid_tenant_header,
    )

    app.add_exception_handler(InvalidTenantHeaderError, handle_invalid_tenant_header)  # type: ignore[arg-type]
    app.add_exception_handler(AgentOSError, handle_agent_os_error)  # type: ignore[arg-type]

    # 统一错误格式：路由层的 HTTPException 与 DTO 校验失败也必须走
    # {code, message, request_id}，否则调用方要同时处理两种错误结构。
    from fastapi.exceptions import RequestValidationError
    from starlette.exceptions import HTTPException as StarletteHTTPException

    from agentos.interface.errors import handle_http_exception, handle_validation_error

    app.add_exception_handler(StarletteHTTPException, handle_http_exception)  # type: ignore[arg-type]
    app.add_exception_handler(RequestValidationError, handle_validation_error)  # type: ignore[arg-type]
    from agentos.infrastructure.throttling.dependency import (
        RateLimitExceededError,
        rate_limit_response,
    )

    app.add_exception_handler(RateLimitExceededError, rate_limit_response)  # type: ignore[arg-type]
    app.add_exception_handler(Exception, handle_unhandled_exception)

    _mount_mcp(app, verifier)

    return app


def _mount_mcp(app: FastAPI, verifier: TokenVerifier) -> None:
    """挂载 MCP 可观测性端点；未安装 ``mcp`` 依赖时静默跳过。

    UoW 工厂在请求时从容器读取：容器的 uow_factory 由 lifespan 在连接池
    就绪后替换，挂载阶段还不能取。
    """
    try:
        from agentos.interface.mcp_server import MCP_PATH, build_asgi_app
    except ImportError:
        LOGGER.info("未安装 mcp 依赖，跳过 /v1/mcp 端点")
        return

    async def _verify(token: str) -> Any:
        return await verifier.verify(token)

    def _uow_factory() -> UnitOfWork:
        factory = app.state.container.uow_factory
        if factory is None:
            raise RuntimeError("UoW 工厂尚未就绪：数据库连接池初始化未完成")
        return cast(Callable[[], UnitOfWork], factory)()

    mcp_app = build_asgi_app(uow_factory=_uow_factory, token_verifier=_verify)
    # 用 Route 而非 Mount 注册精确路径：Mount 对 ``/v1/mcp``（无尾斜杠）会
    # 307 到 ``/v1/mcp/``，而 MCP 客户端默认不跟随重定向。两条路径都注册，
    # 客户端把端点写成哪个都能直接命中。
    from starlette.routing import Route

    for path in (MCP_PATH, MCP_PATH + "/"):
        app.router.routes.append(
            Route(
                path,
                endpoint=mcp_app,
                methods=["POST", "GET", "DELETE"],
                include_in_schema=False,
            )
        )
    app.state.mcp_session_manager = mcp_app.session_manager
    LOGGER.info("MCP 可观测性端点已挂载", extra={"path": MCP_PATH})


def _build_default_verifier(config: AppConfig) -> TokenVerifier:
    """根据 JWKS 配置创建生产级 TokenVerifier；缺少配置时拒绝启动。"""
    if not config.effective_jwks_url or not config.jwt_issuer:
        raise RuntimeError(
            "AgentOS 需要配置 AGENTOS_JWKS_URL（或 AGENTOS_CHAT_AUTH_URL）和 "
            "AGENTOS_JWT_ISSUER，不能使用本地认证替身"
        )

    from agentos.security.jwt_verifier import JwtVerifier

    return JwtVerifier(
        jwks_url=config.effective_jwks_url,
        issuer=config.jwt_issuer,
        audience=config.jwt_audience,
        cache_ttl_seconds=config.jwks_cache_ttl_seconds,
        http_timeout_seconds=config.auth_http_timeout_seconds,
    )
