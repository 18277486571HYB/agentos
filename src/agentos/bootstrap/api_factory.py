"""FastAPI 应用工厂与 lifespan 生命周期管理。

位于 bootstrap 层（组合根），是唯一允许同时引用 interface 和 infrastructure 的模块。

规则：
- create_app() 是唯一组装 FastAPI 实例的入口。
- asyncpg 连接池在 lifespan 中创建和关闭，禁止在路由或应用层直接持有连接。
- RunApplicationService 在连接池就绪后注入容器，路由层通过容器访问服务，禁止直接持有 Repository。
- TokenVerifier 由外部注入（本地用 Stub，生产用 chat-auth gRPC 实现）。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace

import asyncpg  # type: ignore[import-untyped]
from fastapi import FastAPI

from agentos.application.run_repository import RunNotFoundError, RunRepository
from agentos.application.run_service import RunApplicationService
from agentos.application.use_cases.create_step import RunNotActiveError
from agentos.application.use_cases.update_run_status import RunAlreadyTerminalError
from agentos.bootstrap.config import AppConfig
from agentos.bootstrap.container import build_container
from agentos.infrastructure.postgres.run_repository import PostgresRunRepository
from agentos.application.context_engine import ContextEngine
from agentos.interface.errors import (
    handle_authentication_error,
    handle_authorization_error,
    handle_run_already_terminal,
    handle_run_not_active,
    handle_run_not_found,
    handle_unhandled_exception,
)
from agentos.interface.middleware import RequestIdMiddleware
from agentos.interface.routes import agents as agents_router
from agentos.interface.routes import health as health_router
from agentos.interface.routes import plugins as plugins_router
from agentos.interface.routes import runs as runs_router
from agentos.interface.routes import sessions as sessions_router
from agentos.security.ports import (
    AuthenticationError,
    AuthorizationError,
    TokenVerifier,
)

LOGGER = logging.getLogger(__name__)

_LOCAL_ENVS = {"local", "test"}


class _PoolEventReader:
    """Pool-level read-only wrapper for PostgresEventStore.

    PostgresEventStore is connection-scoped (bound to a UoW transaction connection)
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
    ) -> list:
        from agentos.infrastructure.postgres.event_store import PostgresEventStore

        async with self._pool.acquire() as conn:
            store = PostgresEventStore(conn)
            return await store.load_session_events(
                session_id, tenant_id, after_sequence=after_sequence
            )


async def _build_production_context_adapters(
    config: AppConfig,
    pool: asyncpg.Pool,
) -> tuple:
    """Assemble production ES retriever and gRPC compressor.

    Returns (retriever, compressor, grpc_manager, httpx_client, es_client).
    The caller owns the lifecycle of the last three and must close them on shutdown.
    """
    import os

    try:
        from elasticsearch import AsyncElasticsearch  # type: ignore[import-untyped]
    except ImportError as exc:
        raise RuntimeError(
            "生产环境需要 elasticsearch-py[async]，请执行 pip install 'elasticsearch[async]'"
        ) from exc

    import httpx

    from agentos.infrastructure.grpc.channel_manager import ChannelConfig, GrpcChannelManager
    from agentos.infrastructure.grpc.embedding_adapter import AIPlatformEmbeddingAdapter
    from agentos.infrastructure.grpc.context_compressor import AIPlatformContextCompressor
    from agentos.infrastructure.http.reranker_adapter import HttpRerankerAdapter
    from agentos.infrastructure.elasticsearch.context_retriever import ElasticsearchContextRetriever

    # Read the AI platform token from env; never store it in AppConfig to avoid log leakage.
    platform_token = os.environ.get(config.ai_platform_token_secret_ref, "")
    if not platform_token:
        raise RuntimeError(
            f"生产环境缺少 AI 中台 Token，请设置环境变量 {config.ai_platform_token_secret_ref}"
        )

    # One GrpcChannelManager shared by both embedding and compressor adapters.
    grpc_manager = GrpcChannelManager()
    grpc_manager.register(
        ChannelConfig(
            endpoint=config.ai_platform_grpc_endpoint,
            use_tls=config.ai_platform_use_tls,
        )
    )

    embedding_adapter = AIPlatformEmbeddingAdapter(
        channel_manager=grpc_manager,
        endpoint=config.ai_platform_grpc_endpoint,
        platform_token=platform_token,
        model=config.embedding_model,
    )

    compressor_adapter = AIPlatformContextCompressor(
        channel_manager=grpc_manager,
        endpoint=config.ai_platform_grpc_endpoint,
        platform_token=platform_token,
        model=config.compressor_model,
    )

    # httpx client is reranker-exclusive; lifecycle managed by lifespan.
    httpx_client = httpx.AsyncClient()
    reranker_adapter = HttpRerankerAdapter(
        base_url=config.reranker_url,
        http_client=httpx_client,
        timeout_seconds=config.reranker_timeout_seconds,
    )

    # ES client: pass basic_auth / api_key via env if needed; hosts only here.
    es_client = AsyncElasticsearch(hosts=[config.es_url])

    pg_event_store = _PoolEventReader(pool)

    retriever = ElasticsearchContextRetriever(
        es_client=es_client,
        embedding_port=embedding_adapter,
        reranker_port=reranker_adapter,
        pg_event_store=pg_event_store,
        index_name=config.es_index_name,
    )

    LOGGER.info(
        "生产环境 Context 适配器已就绪",
        extra={
            "es_url": config.es_url,
            "reranker_url": config.reranker_url,
            "grpc_endpoint": config.ai_platform_grpc_endpoint,
        },
    )
    return retriever, compressor_adapter, grpc_manager, httpx_client, es_client


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Manage the full lifecycle of asyncpg pool and external adapter clients.

    On startup: create the pool, build adapters, inject everything into the container.
    On shutdown: close pool, ES client, httpx client, and gRPC channels in order.
    """
    config: AppConfig = app.state.config
    pool: asyncpg.Pool | None = None
    _grpc_manager = None
    _httpx_client = None
    _es_client = None

    try:
        import importlib.metadata as _meta
        _sdk_version = _meta.version("chat-platform-grpc-python")
    except Exception:
        _sdk_version = "unknown"
    LOGGER.info(
        "AgentOS 启动，chat-platform-grpc-python SDK 版本：%s",
        _sdk_version,
        extra={"sdk_version": _sdk_version, "environment": config.environment},
    )

    if config.database_url:
        LOGGER.info("正在初始化数据库连接池", extra={"environment": config.environment})
        pool = await asyncpg.create_pool(
            config.database_url,
            min_size=config.database_pool_min,
            max_size=config.database_pool_max,
            command_timeout=30,
        )
        repo: RunRepository = PostgresRunRepository(pool=pool)
        service = RunApplicationService(repo)

        from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

        def _uow_factory() -> PostgresUnitOfWork:
            return PostgresUnitOfWork(pool)

        if config.environment in _LOCAL_ENVS:
            from agentos.infrastructure.stubs.context_retriever import NoopContextRetriever
            from agentos.infrastructure.stubs.context_compressor import NoopContextCompressor
            context_retriever = NoopContextRetriever()
            context_compressor = NoopContextCompressor(config.environment)
            LOGGER.warning(
                "使用 Noop 上下文检索/压缩器（仅 local/test 环境）",
                extra={"environment": config.environment},
            )
        else:
            context_retriever, context_compressor, _grpc_manager, _httpx_client, _es_client = (
                await _build_production_context_adapters(config, pool)
            )

        def _context_engine_factory(event_store: object) -> ContextEngine:
            return ContextEngine(
                event_store=event_store,  # type: ignore[arg-type]
                retriever=context_retriever,
                compressor=context_compressor,
            )

        app.state.container = replace(
            app.state.container,
            run_repository=repo,
            run_service=service,
            uow_factory=_uow_factory,
            context_retriever=context_retriever,
            context_compressor=context_compressor,
            context_engine_factory=_context_engine_factory,
        )
        LOGGER.info("数据库连接池初始化完成，RunApplicationService、UnitOfWork 工厂和 ContextEngine 工厂已就绪")

        # 预装内置插件（幂等，已安装时跳过）
        from agentos.bootstrap.builtin_plugins import bootstrap_builtin_plugins
        await bootstrap_builtin_plugins(_uow_factory)
    else:
        LOGGER.warning("未配置 AGENTOS_DATABASE_URL，数据库功能不可用（仅本地开发模式）")

    try:
        yield
    finally:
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
        if _grpc_manager is not None:
            await _grpc_manager.shutdown()
            LOGGER.info("gRPC ChannelManager 已关闭")


def create_app(
    config: AppConfig | None = None,
    token_verifier: TokenVerifier | None = None,
) -> FastAPI:
    """创建并配置 FastAPI 应用实例。

    config: 不传则从环境变量自动加载。
    token_verifier: 不传则根据 environment 自动选择：
        - local/test 使用 LocalDevTokenVerifier（Stub）
        - 其他环境要求外部注入，否则启动时报错。
    """
    cfg = config or AppConfig.from_env()
    verifier = token_verifier or _build_default_verifier(cfg)

    container = build_container(cfg)
    container_with_verifier = replace(container, token_verifier=verifier)

    app = FastAPI(
        title="AgentOS API",
        description=(
            "商业化 Agent 运行平台 HTTP 接口，"
            "提供 Agent 管理、Session、Task、AgentRun 和 AgentStep 的完整生命周期管理，"
            "以及 SSE 事件流订阅能力。"
        ),
        version="0.3.0",
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=_lifespan,
    )

    app.state.config = cfg
    app.state.container = container_with_verifier

    app.add_middleware(RequestIdMiddleware)

    app.include_router(health_router.router)
    app.include_router(runs_router.router)
    app.include_router(agents_router.router)
    app.include_router(sessions_router.router)
    app.include_router(plugins_router.router)

    app.add_exception_handler(AuthenticationError, handle_authentication_error)  # type: ignore[arg-type]
    app.add_exception_handler(AuthorizationError, handle_authorization_error)  # type: ignore[arg-type]
    app.add_exception_handler(RunNotFoundError, handle_run_not_found)  # type: ignore[arg-type]
    app.add_exception_handler(RunAlreadyTerminalError, handle_run_already_terminal)  # type: ignore[arg-type]
    app.add_exception_handler(RunNotActiveError, handle_run_not_active)  # type: ignore[arg-type]
    app.add_exception_handler(Exception, handle_unhandled_exception)

    return app


def _build_default_verifier(config: AppConfig) -> TokenVerifier:
    """根据运行环境选择默认 TokenVerifier。

    生产环境（非 local/test）必须显式注入 verifier，此处防御性报错。
    """
    from agentos.security.stub import LocalDevTokenVerifier

    if config.environment in {"local", "test"}:
        LOGGER.warning(
            "使用 LocalDevTokenVerifier（仅开发/测试用），请勿部署到生产环境",
            extra={"environment": config.environment},
        )
        return LocalDevTokenVerifier(config.environment)

    raise RuntimeError(
        f"环境 {config.environment!r} 不允许使用 Stub 认证器，"
        "请通过 create_app(token_verifier=...) 注入生产级 TokenVerifier"
    )
