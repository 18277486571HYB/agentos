"""从环境变量加载并完成校验的进程配置。"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

from agentos.capability.attachment_catalog import DEFAULT_CATALOG

_DEFAULT_ENVIRONMENT = "local"
_DEFAULT_SERVICE_NAME = "agentos"
_DEFAULT_HOST = "127.0.0.1"
_DEFAULT_API_PORT = 8080
_DEFAULT_WORKER_POLL_INTERVAL_SECONDS = 1.0
_DEFAULT_LOG_LEVEL = "INFO"
_DEFAULT_DATABASE_POOL_MIN = 2
_DEFAULT_DATABASE_POOL_MAX = 10
_DEFAULT_ES_INDEX_NAME = "agentos_events"
_DEFAULT_ES_WRITE_INDEX_NAME = "agentos_events_v1"
# 事件正文的建索引分析器。默认 ik_max_word 以正确切分中文；
# 'simple'/'standard' 会把中文按单字切，BM25 几乎失去区分度。
# 未安装 analysis-ik 的环境建索引时会明确失败，这比静默退回单字切分安全。
_DEFAULT_ES_CONTENT_ANALYZER = "ik_max_word"
_DEFAULT_EMBEDDING_MODEL = "text-embedding-v1"
_DEFAULT_EMBEDDING_DIMS = 1536
_DEFAULT_CONTEXT_RETRIEVAL_TOP_K = 10
_DEFAULT_CONTEXT_RECENT_TURNS = 10
# Chunk Chain：超过阈值的事件在内部按 Token 预算切分；参数进入 chunker_version。
_DEFAULT_CHUNK_THRESHOLD_TOKENS = 800
_DEFAULT_CHUNK_SIZE_TOKENS = 500
_DEFAULT_CHUNK_OVERLAP_TOKENS = 60
_DEFAULT_CHUNK_MAX_TOKENS = 700
# 历史 Chunk 检索：ES 是日常检索主路径，读别名指向版本化写索引。
_DEFAULT_HISTORY_ES_INDEX_NAME = "agentos_history_chunks"
_DEFAULT_HISTORY_ES_WRITE_INDEX_NAME = "agentos_history_chunks_v1"
# 单次 history.search 返回正文的 Token 上限（超出截断，不一味堆满上下文）。
_DEFAULT_HISTORY_SEARCH_MAX_TOKENS = 3000
# 模型总窗口的进程级默认。Session 通过 runtime_policy.context_window_tokens
# 显式声明时优先；这里只作为未声明时的起点，不再固定成 6000 这种小值。
_DEFAULT_CONTEXT_WINDOW_TOKENS = 128_000
_DEFAULT_COMPRESSOR_MODEL = "codex/deepseek-flash"
_DEFAULT_NEW_API_BASE_URL = "http://127.0.0.1:3000/v1"
_DEFAULT_NEW_API_TIMEOUT_SECONDS = 120.0
# New API 计费单位：QuotaPerUnit=500000 表示 500000 quota == 1 USD。
_DEFAULT_NEW_API_QUOTA_PER_UNIT = 500_000
# 成本对账任务：模型调用完成后异步回查 New API 日志，补齐权威费用。
_DEFAULT_COST_RECONCILIATION_INTERVAL_SECONDS = 5.0
# 对账窗口：超过该秒数仍未取到权威费用的调用标记为费用未知（终态收敛）。
_DEFAULT_COST_RECONCILIATION_WINDOW_SECONDS = 1800.0
_DEFAULT_REDIS_URL = ""
_DEFAULT_ATTACHMENT_MAX_BYTES = 20 * 1024 * 1024
# 入口限流：每租户每分钟允许的请求数；0 表示关闭限流（缺省）。
_DEFAULT_RATE_LIMIT_PER_MINUTE = 0
# 分区维护：预建未来月数；0=不预建（仅当月分区由迁移/维护任务保证）。
_DEFAULT_PARTITION_CREATE_AHEAD_MONTHS = 2
# 数据保留：0=永久保留（事件/用量是计费事实源，默认不自动删）。
_DEFAULT_EVENT_RETENTION_DAYS = 0
_DEFAULT_USAGE_RETENTION_DAYS = 0
_DEFAULT_USAGE_IDEMPOTENCY_RETENTION_DAYS = 90
# 产物存储：模型通过内置工具写出的文件落在本机受控目录（storage_uri 为
# file:// 绝对路径，绝不暴露给客户端）。留空 = 关闭产物写入工具。
_DEFAULT_ARTIFACT_STORAGE_DIR = ""
# 插件端点白名单：逗号分隔的主机名 / *.domain / *。留空时只允许公网主机，
# 本机与私网地址一律拒绝（防 SSRF / 内网横向）。
_DEFAULT_PLUGIN_ENDPOINT_ALLOWLIST = ""
# 插件上传是否必须经过显式审批（PENDING_REVIEW → ACTIVE）。默认关闭，
# 保持平台管理员上传即用的行为；对外部来源开放的部署应开启。
_DEFAULT_PLUGIN_REQUIRE_REVIEW = False
_DEFAULT_SKILL_REQUIRE_REVIEW = False
# Skill 检索 ES 索引（读别名 / 版本化写索引）。两者都为空时整个 Skill
# ES 检索层不装配，skills.search 回落内存关键词匹配——检索是加速层。
_DEFAULT_SKILL_ES_INDEX_NAME = ""
_DEFAULT_SKILL_ES_WRITE_INDEX_NAME = ""

# 租户配额：每小时 token / 工具调用上限，0 表示不限制。可被租户级设置覆盖。
_DEFAULT_QUOTA_TOKEN_LIMIT_PER_HOUR = 0
_DEFAULT_QUOTA_TOOL_CALLS_LIMIT_PER_HOUR = 0
# 每租户并发上限（进程内准入；0 表示不限制）。
_DEFAULT_QUOTA_MAX_INFLIGHT_TASKS = 0
# 工具执行审批：默认关闭（none）。启用后高危工具执行前等人批准。
_DEFAULT_APPROVAL_POLICY = "none"
_DEFAULT_APPROVAL_TIMEOUT_SECONDS = 900
# 单个 Worker 进程内同时执行的 RabbitMQ 业务 Task 数量。
_DEFAULT_RABBITMQ_CONCURRENCY = 4


class ConfigurationError(ValueError):
    """AgentOS 配置无效时抛出。"""


@dataclass(frozen=True, slots=True)
class AppConfig:
    """API 进程与 Worker 进程共享的配置。"""

    environment: str = "local"
    service_name: str = "agentos"
    host: str = "127.0.0.1"
    api_port: int = 8080
    worker_poll_interval_seconds: float = 1.0
    enable_token_streaming: bool = True
    # 针对需要显式 cache_control 断点的渠道（如 Claude）自动注入前缀缓存标记；
    # 其余自动前缀缓存模型（OpenAI/DeepSeek/Qwen/Gemini 等）保持标准请求形态。
    enable_explicit_cache_control: bool = True
    log_level: str = "INFO"
    # Worker 进程角色：all=完整单进程（默认，兼容旧部署）；agent=只跑任务
    # 消费与恢复；execution=只跑 Execution 消费与恢复；control=只跑调度
    # 扫描（Execution Recovery、审批 sweeper、成本对账等）。
    worker_role: str = "all"
    # Execution Worker 并发（独立于任务消费并发）。
    execution_concurrency: int = _DEFAULT_RABBITMQ_CONCURRENCY
    # Execution 租约 TTL 与续租间隔（秒）；与 Task Lease 相同的三分之一余量。
    execution_lease_ttl_seconds: int = 60
    execution_renew_interval_seconds: int = 20
    database_url: str = ""
    # 控制通道 DSN：跨租户全局扫描（Outbox/Lease/Recovery/成本对账）使用，
    # 该角色应为 BYPASSRLS（或本地超级用户）。缺省回落 database_url：
    # 本地 postgres 超级用户天然不受 RLS 约束，单 DSN 即可运行。
    control_database_url: str = ""
    # 租户分库模板：{tenant_id} 占位，如 postgresql://u:p@h:5432/agentos_{tenant_id}。
    # 空 = 单库兼容模式（全部走主库）；非空 = 每租户独立库（yicall 模式）。
    tenant_database_url_template: str = ""
    tenant_pool_cache_size: int = 64
    tenant_pool_idle_seconds: int = 600
    database_pool_min: int = _DEFAULT_DATABASE_POOL_MIN
    database_pool_max: int = _DEFAULT_DATABASE_POOL_MAX
    # chat-auth / JWT 认证（仅保护 AgentOS 对外 API）
    chat_auth_url: str = ""
    jwks_url: str = ""
    jwt_issuer: str = ""
    jwt_audience: str = "chatmov-platform"
    jwks_cache_ttl_seconds: int = 300
    auth_http_timeout_seconds: float = 3.0
    # chat-auth 机器调用：只用于权限目录注册与授权快照同步。
    chat_auth_client_id: str = ""
    chat_auth_client_secret: str = ""
    authorization_sync_interval_seconds: float = 60.0
    # New API
    ai_adapter: str = "new_api"
    new_api_base_url: str = _DEFAULT_NEW_API_BASE_URL
    new_api_api_key: str = ""
    new_api_timeout_seconds: float = _DEFAULT_NEW_API_TIMEOUT_SECONDS
    # 用于回查单请求权威费用的 New API Personal Access Token（nap_ 前缀）。
    # 经典 sk- key 属「token 级」凭据，无法访问用户级日志 /api/log/self；留空则关闭成本对账。
    new_api_pat: str = ""
    # quota→USD 换算：micro_usd = quota / quota_per_unit * 1_000_000。
    new_api_quota_per_unit: int = _DEFAULT_NEW_API_QUOTA_PER_UNIT
    # 成本对账轮询间隔（秒）。
    cost_reconciliation_interval_seconds: float = _DEFAULT_COST_RECONCILIATION_INTERVAL_SECONDS
    # 成本对账窗口（秒）：窗口外仍无费用的调用标记为 llm_cost_unresolved。
    cost_reconciliation_window_seconds: float = _DEFAULT_COST_RECONCILIATION_WINDOW_SECONDS
    # RabbitMQ
    rabbitmq_url: str = ""
    rabbitmq_exchange: str = "agentos.tasks"
    rabbitmq_concurrency: int = _DEFAULT_RABBITMQ_CONCURRENCY
    redis_url: str = _DEFAULT_REDIS_URL
    # Elasticsearch：读别名与版本化写索引分开配置
    es_url: str = ""
    es_api_key: str = ""
    es_index_name: str = _DEFAULT_ES_INDEX_NAME
    es_write_index_name: str = _DEFAULT_ES_WRITE_INDEX_NAME
    es_content_analyzer: str = _DEFAULT_ES_CONTENT_ANALYZER
    # 检索和重排
    embedding_model: str = _DEFAULT_EMBEDDING_MODEL
    embedding_dims: int = _DEFAULT_EMBEDDING_DIMS
    reranker_model: str = ""
    reranker_timeout_seconds: float = 5.0
    context_retrieval_top_k: int = _DEFAULT_CONTEXT_RETRIEVAL_TOP_K
    context_recent_turns: int = _DEFAULT_CONTEXT_RECENT_TURNS
    context_window_tokens: int = _DEFAULT_CONTEXT_WINDOW_TOKENS
    # Chunk Chain 切分参数（见 domain/chunking.py；跨字段校验在构造 ChunkingConfig 时完成）。
    chunk_threshold_tokens: int = _DEFAULT_CHUNK_THRESHOLD_TOKENS
    chunk_size_tokens: int = _DEFAULT_CHUNK_SIZE_TOKENS
    chunk_overlap_tokens: int = _DEFAULT_CHUNK_OVERLAP_TOKENS
    chunk_max_tokens: int = _DEFAULT_CHUNK_MAX_TOKENS
    # 历史 Chunk 检索索引（读别名 / 版本化写索引）。
    history_es_index_name: str = _DEFAULT_HISTORY_ES_INDEX_NAME
    history_es_write_index_name: str = _DEFAULT_HISTORY_ES_WRITE_INDEX_NAME
    history_search_max_tokens: int = _DEFAULT_HISTORY_SEARCH_MAX_TOKENS
    # 事件索引管线吞吐控制：并发消费 + 微批聚合 Embedding / ES Bulk；
    # legacy_event_index_enabled 默认关闭，避免与历史 Chunk 索引重复调 Embedding。
    event_index_concurrency: int = 16
    event_index_batch_size: int = 16
    event_index_batch_flush_ms: int = 100
    legacy_event_index_enabled: bool = False
    compressor_model: str = _DEFAULT_COMPRESSOR_MODEL
    # 附件随任务消息内联传递：以下三项是可变设置（attachment.*）的「文件层默认值」，
    # 数据库中没有对应行时作为有效默认；Catalog 仍是不可越过的上界。
    # 上限用于校验 multipart 单文件大小，不做存储。
    attachment_max_bytes: int = _DEFAULT_ATTACHMENT_MAX_BYTES
    # 允许的扩展名集合；空元组表示「未配置」，回落到 Catalog 全集。
    attachment_allowed_extensions: tuple[str, ...] = ()
    # 是否允许图片走原生多模态通道。
    attachment_native_images_enabled: bool = True
    # 每租户每分钟最大请求数（突发额度默认等于 per_minute）；0=关闭限流。
    rate_limit_per_minute: int = _DEFAULT_RATE_LIMIT_PER_MINUTE
    rate_limit_burst: int = 0
    # 分区与保留策略（agent_events / usage_records 按月分区）。
    partition_create_ahead_months: int = _DEFAULT_PARTITION_CREATE_AHEAD_MONTHS
    event_retention_days: int = _DEFAULT_EVENT_RETENTION_DAYS
    usage_retention_days: int = _DEFAULT_USAGE_RETENTION_DAYS
    usage_idempotency_retention_days: int = _DEFAULT_USAGE_IDEMPOTENCY_RETENTION_DAYS
    # 产物存储：支持 local（受控本地目录）与 s3（兼容 S3/MinIO/OSS 对象存储）。
    # local 模式下 artifact_storage_dir 留空表示不启用产物写入；
    # s3 模式下需配置 s3_endpoint_url / s3_bucket / s3_access_key_id / s3_secret_access_key。
    artifact_storage_backend: str = "local"
    artifact_storage_dir: str = _DEFAULT_ARTIFACT_STORAGE_DIR
    s3_endpoint_url: str = ""
    s3_public_endpoint_url: str = ""
    s3_bucket: str = ""
    s3_region: str = "us-east-1"
    s3_access_key_id: str = ""
    s3_secret_access_key: str = ""
    s3_key_prefix: str = "artifacts"
    s3_use_path_style: bool = True
    s3_timeout_seconds: float = 30.0
    s3_presign_expires_seconds: int = 300
    # 插件端点白名单（逗号分隔的主机名 / *.domain / *）；空表示只允许公网主机。
    plugin_endpoint_allowlist: tuple[str, ...] = ()
    # 插件上传后是否需要显式审批才能安装。
    plugin_require_review: bool = _DEFAULT_PLUGIN_REQUIRE_REVIEW
    # Skill 上传后是否需要显式审批才能被 Session 引用；独立于插件审核开关。
    skill_require_review: bool = _DEFAULT_SKILL_REQUIRE_REVIEW
    # Skill 检索 ES 索引（读别名 / 版本化写索引）：为空时 skills.search 回落内存匹配。
    skill_es_index_name: str = _DEFAULT_SKILL_ES_INDEX_NAME
    skill_es_write_index_name: str = _DEFAULT_SKILL_ES_WRITE_INDEX_NAME
    # 租户配额（每小时）；0 表示不限制，可被租户级设置覆盖。
    quota_token_limit_per_hour: int = _DEFAULT_QUOTA_TOKEN_LIMIT_PER_HOUR
    quota_tool_calls_limit_per_hour: int = _DEFAULT_QUOTA_TOOL_CALLS_LIMIT_PER_HOUR
    quota_max_inflight_tasks: int = _DEFAULT_QUOTA_MAX_INFLIGHT_TASKS
    approval_policy: str = _DEFAULT_APPROVAL_POLICY
    approval_timeout_seconds: int = _DEFAULT_APPROVAL_TIMEOUT_SECONDS
    # 企业级加密执行沙箱（第一阶段）：运行时类型、信封主密钥、镜像、临时目录与配额。
    sandbox_runtime: str = "subprocess"
    sandbox_master_key: str = ""
    sandbox_docker_image: str = "python:3.11-slim"
    sandbox_workspace_dir: str = ""
    sandbox_default_timeout_seconds: int = 30
    sandbox_default_memory_mb: int = 512

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> AppConfig:
        """构建经过校验的配置，不访问网络；密钥仅从传入配置源读取。"""
        source = os.environ if environ is None else environ
        config = cls(
            environment=source.get("AGENTOS_ENVIRONMENT", _DEFAULT_ENVIRONMENT),
            service_name=source.get("AGENTOS_SERVICE_NAME", _DEFAULT_SERVICE_NAME),
            host=source.get("AGENTOS_HOST", _DEFAULT_HOST),
            api_port=_read_int(
                source, "AGENTOS_API_PORT", _DEFAULT_API_PORT, minimum=1, maximum=65535
            ),
            worker_poll_interval_seconds=_read_float(
                source,
                "AGENTOS_WORKER_POLL_INTERVAL_SECONDS",
                _DEFAULT_WORKER_POLL_INTERVAL_SECONDS,
                minimum=0.01,
            ),
            enable_token_streaming=_read_bool(source, "AGENTOS_ENABLE_TOKEN_STREAMING", True),
            enable_explicit_cache_control=_read_bool(
                source, "AGENTOS_ENABLE_EXPLICIT_CACHE_CONTROL", True
            ),
            log_level=source.get("AGENTOS_LOG_LEVEL", _DEFAULT_LOG_LEVEL).upper(),
            worker_role=source.get("AGENTOS_WORKER_ROLE", "all").lower(),
            execution_concurrency=_read_int(
                source,
                "AGENTOS_EXECUTION_CONCURRENCY",
                _DEFAULT_RABBITMQ_CONCURRENCY,
                minimum=1,
                maximum=100,
            ),
            execution_lease_ttl_seconds=_read_int(
                source, "AGENTOS_EXECUTION_LEASE_TTL_SECONDS", 60, minimum=10, maximum=3600
            ),
            execution_renew_interval_seconds=_read_int(
                source, "AGENTOS_EXECUTION_RENEW_INTERVAL_SECONDS", 20, minimum=5, maximum=600
            ),
            database_url=source.get("AGENTOS_DATABASE_URL", ""),
            control_database_url=source.get("AGENTOS_CONTROL_DATABASE_URL", ""),
            tenant_database_url_template=source.get("AGENTOS_TENANT_DATABASE_URL_TEMPLATE", ""),
            tenant_pool_cache_size=_read_int(
                source, "AGENTOS_TENANT_POOL_CACHE_SIZE", 64, minimum=1, maximum=1024
            ),
            tenant_pool_idle_seconds=_read_int(
                source, "AGENTOS_TENANT_POOL_IDLE_SECONDS", 600, minimum=10, maximum=86400
            ),
            database_pool_min=_read_int(
                source,
                "AGENTOS_DATABASE_POOL_MIN",
                _DEFAULT_DATABASE_POOL_MIN,
                minimum=1,
                maximum=100,
            ),
            database_pool_max=_read_int(
                source,
                "AGENTOS_DATABASE_POOL_MAX",
                _DEFAULT_DATABASE_POOL_MAX,
                minimum=1,
                maximum=200,
            ),
            chat_auth_url=source.get("AGENTOS_CHAT_AUTH_URL", ""),
            jwks_url=source.get("AGENTOS_JWKS_URL", ""),
            jwt_issuer=source.get("AGENTOS_JWT_ISSUER", ""),
            jwt_audience=source.get("AGENTOS_JWT_AUDIENCE", "chatmov-platform"),
            jwks_cache_ttl_seconds=_read_int(
                source, "AGENTOS_JWKS_CACHE_TTL_SECONDS", 300, minimum=10, maximum=3600
            ),
            auth_http_timeout_seconds=_read_float(
                source, "AGENTOS_AUTH_HTTP_TIMEOUT_SECONDS", 3.0, minimum=0.1
            ),
            chat_auth_client_id=source.get("AGENTOS_CHAT_AUTH_CLIENT_ID", ""),
            chat_auth_client_secret=source.get("AGENTOS_CHAT_AUTH_CLIENT_SECRET", ""),
            authorization_sync_interval_seconds=_read_float(
                source, "AGENTOS_AUTHORIZATION_SYNC_INTERVAL_SECONDS", 60.0, minimum=5.0
            ),
            ai_adapter=source.get("AGENTOS_AI_ADAPTER", "new_api"),
            new_api_base_url=source.get("AGENTOS_NEW_API_BASE_URL", _DEFAULT_NEW_API_BASE_URL),
            new_api_api_key=source.get("AGENTOS_NEW_API_API_KEY", ""),
            new_api_timeout_seconds=_read_float(
                source,
                "AGENTOS_NEW_API_TIMEOUT_SECONDS",
                _DEFAULT_NEW_API_TIMEOUT_SECONDS,
                minimum=0.1,
            ),
            new_api_pat=source.get("AGENTOS_NEW_API_PAT", ""),
            new_api_quota_per_unit=_read_int(
                source,
                "AGENTOS_NEW_API_QUOTA_PER_UNIT",
                _DEFAULT_NEW_API_QUOTA_PER_UNIT,
                minimum=1,
                maximum=10**12,
            ),
            cost_reconciliation_interval_seconds=_read_float(
                source,
                "AGENTOS_COST_RECONCILIATION_INTERVAL_SECONDS",
                _DEFAULT_COST_RECONCILIATION_INTERVAL_SECONDS,
                minimum=0.5,
            ),
            cost_reconciliation_window_seconds=_read_float(
                source,
                "AGENTOS_COST_RECONCILIATION_WINDOW_SECONDS",
                _DEFAULT_COST_RECONCILIATION_WINDOW_SECONDS,
                minimum=60.0,
            ),
            rabbitmq_url=source.get("AGENTOS_RABBITMQ_URL", ""),
            rabbitmq_exchange=source.get("AGENTOS_RABBITMQ_EXCHANGE", "agentos.tasks"),
            rabbitmq_concurrency=_read_int(
                source,
                "AGENTOS_RABBITMQ_CONCURRENCY",
                _DEFAULT_RABBITMQ_CONCURRENCY,
                minimum=1,
                maximum=1024,
            ),
            redis_url=source.get("AGENTOS_REDIS_URL", _DEFAULT_REDIS_URL),
            es_url=source.get("AGENTOS_ES_URL", ""),
            es_api_key=source.get("AGENTOS_ES_API_KEY", ""),
            es_index_name=source.get("AGENTOS_ES_INDEX_NAME", _DEFAULT_ES_INDEX_NAME),
            es_write_index_name=source.get(
                "AGENTOS_ES_WRITE_INDEX_NAME", _DEFAULT_ES_WRITE_INDEX_NAME
            ),
            es_content_analyzer=source.get(
                "AGENTOS_ES_CONTENT_ANALYZER", _DEFAULT_ES_CONTENT_ANALYZER
            ),
            embedding_model=source.get("AGENTOS_EMBEDDING_MODEL", _DEFAULT_EMBEDDING_MODEL),
            embedding_dims=_read_int(
                source,
                "AGENTOS_EMBEDDING_DIMS",
                _DEFAULT_EMBEDDING_DIMS,
                minimum=1,
                maximum=65536,
            ),
            reranker_model=source.get("AGENTOS_RERANKER_MODEL", ""),
            reranker_timeout_seconds=_read_float(
                source, "AGENTOS_RERANKER_TIMEOUT_SECONDS", 5.0, minimum=0.1
            ),
            context_retrieval_top_k=_read_int(
                source,
                "AGENTOS_CONTEXT_RETRIEVAL_TOP_K",
                _DEFAULT_CONTEXT_RETRIEVAL_TOP_K,
                minimum=1,
                maximum=100,
            ),
            context_recent_turns=_read_int(
                source,
                "AGENTOS_CONTEXT_RECENT_TURNS",
                _DEFAULT_CONTEXT_RECENT_TURNS,
                minimum=1,
                maximum=100,
            ),
            context_window_tokens=_read_int(
                source,
                "AGENTOS_CONTEXT_WINDOW_TOKENS",
                _DEFAULT_CONTEXT_WINDOW_TOKENS,
                minimum=4096,
                maximum=2_000_000,
            ),
            chunk_threshold_tokens=_read_int(
                source,
                "AGENTOS_CHUNK_THRESHOLD_TOKENS",
                _DEFAULT_CHUNK_THRESHOLD_TOKENS,
                minimum=1,
                maximum=1_000_000,
            ),
            chunk_size_tokens=_read_int(
                source,
                "AGENTOS_CHUNK_SIZE_TOKENS",
                _DEFAULT_CHUNK_SIZE_TOKENS,
                minimum=1,
                maximum=1_000_000,
            ),
            chunk_overlap_tokens=_read_int(
                source,
                "AGENTOS_CHUNK_OVERLAP_TOKENS",
                _DEFAULT_CHUNK_OVERLAP_TOKENS,
                minimum=0,
                maximum=1_000_000,
            ),
            chunk_max_tokens=_read_int(
                source,
                "AGENTOS_CHUNK_MAX_TOKENS",
                _DEFAULT_CHUNK_MAX_TOKENS,
                minimum=1,
                maximum=1_000_000,
            ),
            event_index_concurrency=_read_int(
                source,
                "AGENTOS_EVENT_INDEX_CONCURRENCY",
                16,
                minimum=1,
                maximum=256,
            ),
            event_index_batch_size=_read_int(
                source,
                "AGENTOS_EVENT_INDEX_BATCH_SIZE",
                16,
                minimum=1,
                maximum=128,
            ),
            event_index_batch_flush_ms=_read_int(
                source,
                "AGENTOS_EVENT_INDEX_BATCH_FLUSH_MS",
                100,
                minimum=10,
                maximum=5000,
            ),
            legacy_event_index_enabled=_read_bool(
                source, "AGENTOS_LEGACY_EVENT_INDEX_ENABLED", False
            ),
            compressor_model=source.get("AGENTOS_COMPRESSOR_MODEL", _DEFAULT_COMPRESSOR_MODEL),
            attachment_max_bytes=_read_int(
                source,
                "AGENTOS_ATTACHMENT_MAX_BYTES",
                _DEFAULT_ATTACHMENT_MAX_BYTES,
                minimum=1024,
                maximum=512 * 1024 * 1024,
            ),
            attachment_allowed_extensions=_read_string_set(
                source, "AGENTOS_ATTACHMENT_ALLOWED_EXTENSIONS"
            ),
            attachment_native_images_enabled=_read_bool(
                source, "AGENTOS_ATTACHMENT_NATIVE_IMAGES_ENABLED", True
            ),
            rate_limit_per_minute=_read_int(
                source,
                "AGENTOS_RATE_LIMIT_PER_MINUTE",
                _DEFAULT_RATE_LIMIT_PER_MINUTE,
                minimum=0,
                maximum=1_000_000,
            ),
            rate_limit_burst=_read_int(
                source, "AGENTOS_RATE_LIMIT_BURST", 0, minimum=0, maximum=1_000_000
            ),
            partition_create_ahead_months=_read_int(
                source,
                "AGENTOS_PARTITION_CREATE_AHEAD_MONTHS",
                _DEFAULT_PARTITION_CREATE_AHEAD_MONTHS,
                minimum=0,
                maximum=120,
            ),
            event_retention_days=_read_int(
                source,
                "AGENTOS_EVENT_RETENTION_DAYS",
                _DEFAULT_EVENT_RETENTION_DAYS,
                minimum=0,
                maximum=36500,
            ),
            usage_retention_days=_read_int(
                source,
                "AGENTOS_USAGE_RETENTION_DAYS",
                _DEFAULT_USAGE_RETENTION_DAYS,
                minimum=0,
                maximum=36500,
            ),
            usage_idempotency_retention_days=_read_int(
                source,
                "AGENTOS_USAGE_IDEMPOTENCY_RETENTION_DAYS",
                _DEFAULT_USAGE_IDEMPOTENCY_RETENTION_DAYS,
                minimum=0,
                maximum=36500,
            ),
            artifact_storage_backend=(
                source.get("AGENTOS_ARTIFACT_STORAGE_BACKEND", "local").strip().lower() or "local"
            ),
            artifact_storage_dir=source.get(
                "AGENTOS_ARTIFACT_STORAGE_DIR", _DEFAULT_ARTIFACT_STORAGE_DIR
            ),
            s3_endpoint_url=source.get("AGENTOS_S3_ENDPOINT_URL", "").strip(),
            s3_public_endpoint_url=source.get("AGENTOS_S3_PUBLIC_ENDPOINT_URL", "").strip(),
            s3_bucket=source.get("AGENTOS_S3_BUCKET", "").strip(),
            s3_region=(source.get("AGENTOS_S3_REGION", "us-east-1").strip() or "us-east-1"),
            s3_access_key_id=source.get("AGENTOS_S3_ACCESS_KEY_ID", "").strip(),
            s3_secret_access_key=source.get("AGENTOS_S3_SECRET_ACCESS_KEY", ""),
            s3_key_prefix=source.get("AGENTOS_S3_KEY_PREFIX", "artifacts").strip(),
            s3_use_path_style=_read_bool(source, "AGENTOS_S3_USE_PATH_STYLE", True),
            s3_timeout_seconds=_read_float(source, "AGENTOS_S3_TIMEOUT_SECONDS", 30.0, minimum=1.0),
            s3_presign_expires_seconds=_read_int(
                source, "AGENTOS_S3_PRESIGN_EXPIRES_SECONDS", 300, minimum=10, maximum=86_400
            ),
            plugin_endpoint_allowlist=_read_csv(
                source,
                "AGENTOS_PLUGIN_ENDPOINT_ALLOWLIST",
                _DEFAULT_PLUGIN_ENDPOINT_ALLOWLIST,
            ),
            plugin_require_review=_read_bool(
                source, "AGENTOS_PLUGIN_REQUIRE_REVIEW", _DEFAULT_PLUGIN_REQUIRE_REVIEW
            ),
            skill_require_review=_read_bool(
                source, "AGENTOS_SKILL_REQUIRE_REVIEW", _DEFAULT_SKILL_REQUIRE_REVIEW
            ),
            skill_es_index_name=source.get(
                "AGENTOS_SKILL_ES_INDEX_NAME", _DEFAULT_SKILL_ES_INDEX_NAME
            ),
            skill_es_write_index_name=source.get(
                "AGENTOS_SKILL_ES_WRITE_INDEX_NAME", _DEFAULT_SKILL_ES_WRITE_INDEX_NAME
            ),
            history_es_index_name=source.get(
                "AGENTOS_HISTORY_ES_INDEX_NAME", _DEFAULT_HISTORY_ES_INDEX_NAME
            ),
            history_es_write_index_name=source.get(
                "AGENTOS_HISTORY_ES_WRITE_INDEX_NAME", _DEFAULT_HISTORY_ES_WRITE_INDEX_NAME
            ),
            history_search_max_tokens=_read_int(
                source,
                "AGENTOS_HISTORY_SEARCH_MAX_TOKENS",
                _DEFAULT_HISTORY_SEARCH_MAX_TOKENS,
                minimum=1,
                maximum=1_000_000,
            ),
            quota_token_limit_per_hour=_read_int(
                source,
                "AGENTOS_QUOTA_TOKEN_LIMIT_PER_HOUR",
                _DEFAULT_QUOTA_TOKEN_LIMIT_PER_HOUR,
                minimum=0,
                maximum=1_000_000_000,
            ),
            quota_tool_calls_limit_per_hour=_read_int(
                source,
                "AGENTOS_QUOTA_TOOL_CALLS_LIMIT_PER_HOUR",
                _DEFAULT_QUOTA_TOOL_CALLS_LIMIT_PER_HOUR,
                minimum=0,
                maximum=1_000_000_000,
            ),
            quota_max_inflight_tasks=_read_int(
                source,
                "AGENTOS_QUOTA_MAX_INFLIGHT_TASKS",
                _DEFAULT_QUOTA_MAX_INFLIGHT_TASKS,
                minimum=0,
                maximum=10_000,
            ),
            approval_policy=_read_approval_policy(source),
            approval_timeout_seconds=_read_int(
                source,
                "AGENTOS_APPROVAL_TIMEOUT_SECONDS",
                _DEFAULT_APPROVAL_TIMEOUT_SECONDS,
                minimum=30,
                maximum=86_400,
            ),
            sandbox_runtime=(
                source.get("AGENTOS_SANDBOX_RUNTIME", "subprocess").strip().lower() or "subprocess"
            ),
            sandbox_master_key=source.get("AGENTOS_SANDBOX_MASTER_KEY", ""),
            sandbox_docker_image=(
                source.get("AGENTOS_SANDBOX_DOCKER_IMAGE", "python:3.11-slim").strip()
                or "python:3.11-slim"
            ),
            sandbox_workspace_dir=source.get("AGENTOS_SANDBOX_WORKSPACE_DIR", "").strip(),
            sandbox_default_timeout_seconds=_read_int(
                source,
                "AGENTOS_SANDBOX_TIMEOUT_SECONDS",
                30,
                minimum=1,
                maximum=300,
            ),
            sandbox_default_memory_mb=_read_int(
                source,
                "AGENTOS_SANDBOX_MEMORY_MB",
                512,
                minimum=64,
                maximum=4096,
            ),
        )
        config.validate()
        return config

    def validate(self) -> None:
        """校验进程启动前的不变量。"""
        if self.artifact_storage_backend not in ("local", "s3"):
            raise ConfigurationError(
                "AGENTOS_ARTIFACT_STORAGE_BACKEND 只允许 local 或 s3，"
                f"当前为 {self.artifact_storage_backend!r}"
            )
        if self.artifact_storage_backend == "s3":
            missing_s3 = [
                env_name
                for env_name, val in (
                    ("AGENTOS_S3_ENDPOINT_URL", self.s3_endpoint_url),
                    ("AGENTOS_S3_BUCKET", self.s3_bucket),
                    ("AGENTOS_S3_ACCESS_KEY_ID", self.s3_access_key_id),
                    ("AGENTOS_S3_SECRET_ACCESS_KEY", self.s3_secret_access_key),
                )
                if not val.strip()
            ]
            if missing_s3:
                raise ConfigurationError(
                    "启用 S3 产物存储（AGENTOS_ARTIFACT_STORAGE_BACKEND=s3）时必须配置："
                    + ", ".join(missing_s3)
                )
        if self.approval_policy not in ("none", "high_only", "medium_up"):
            raise ConfigurationError(
                f"AGENTOS_APPROVAL_POLICY 只允许 none / high_only / medium_up，"
                f"当前为 {self.approval_policy!r}"
            )
        if self.sandbox_runtime not in ("subprocess", "docker", "gvisor", "firecracker"):
            raise ConfigurationError(
                "AGENTOS_SANDBOX_RUNTIME 只允许 subprocess / docker / gvisor / firecracker，"
                f"当前为 {self.sandbox_runtime!r}"
            )
        if not self.environment.strip():
            raise ConfigurationError("AGENTOS_ENVIRONMENT must not be empty")
        if not self.service_name.strip():
            raise ConfigurationError("AGENTOS_SERVICE_NAME must not be empty")
        if not self.host.strip():
            raise ConfigurationError("AGENTOS_HOST must not be empty")
        if self.log_level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ConfigurationError("AGENTOS_LOG_LEVEL must be a supported log level")
        if self.database_pool_min > self.database_pool_max:
            raise ConfigurationError(
                "AGENTOS_DATABASE_POOL_MIN must not exceed AGENTOS_DATABASE_POOL_MAX"
            )
        if not self.embedding_model.strip():
            raise ConfigurationError("AGENTOS_EMBEDDING_MODEL 不能为空")
        if not self.es_index_name.strip() or not self.es_write_index_name.strip():
            raise ConfigurationError(
                "AGENTOS_ES_INDEX_NAME 和 AGENTOS_ES_WRITE_INDEX_NAME 不能为空"
            )
        if not self.es_content_analyzer.strip():
            raise ConfigurationError("AGENTOS_ES_CONTENT_ANALYZER 不能为空")
        if self.environment not in {"local", "test"} and not self.chat_auth_url.strip():
            raise ConfigurationError("AGENTOS_CHAT_AUTH_URL 必须配置")
        if not self.ai_adapter.strip():
            raise ConfigurationError("AGENTOS_AI_ADAPTER must not be empty")
        if not self.new_api_base_url.strip():
            raise ConfigurationError("AGENTOS_NEW_API_BASE_URL must not be empty")
        if self.environment not in {"local", "test"} and not self.new_api_api_key:
            raise ConfigurationError("AGENTOS_NEW_API_API_KEY 必须配置")
        if self.environment not in {"local", "test"} and not self.jwt_issuer.strip():
            raise ConfigurationError("AGENTOS_JWT_ISSUER 在所有环境下必须配置")
        if not self.jwt_audience.strip():
            raise ConfigurationError("AGENTOS_JWT_AUDIENCE must not be empty")
        if self.environment not in {"local", "test"} and not self.es_url.strip():
            raise ConfigurationError("AGENTOS_ES_URL 在非 local/test 环境下必须配置")
        # 文件层默认也不能扩大平台能力：非空时必须是 Catalog 子集，越界即启动失败。
        unknown = DEFAULT_CATALOG.unknown_extensions(set(self.attachment_allowed_extensions))
        if unknown:
            raise ConfigurationError(
                "AGENTOS_ATTACHMENT_ALLOWED_EXTENSIONS 含 Catalog 之外的扩展名："
                f"{'、'.join(unknown)}"
            )
        if not self.control_database_url.strip() and self.environment not in {"local", "test"}:
            # 生产环境必须显式区分应用通道与控制通道：应用角色受 RLS 约束，
            # 控制角色 BYPASSRLS 承担跨租户扫描。本地单超级用户 DSN 可免。
            raise ConfigurationError(
                "生产环境必须配置 AGENTOS_CONTROL_DATABASE_URL（BYPASSRLS 控制角色）"
            )

    @property
    def effective_jwks_url(self) -> str:
        """返回有效的 JWKS URL；未显式配置时从 chat_auth_url 推导。"""
        if self.jwks_url:
            return self.jwks_url
        if self.chat_auth_url:
            return self.chat_auth_url.rstrip("/") + "/.well-known/jwks.json"
        return ""

    @property
    def new_api_site_base_url(self) -> str:
        """New API 站点根地址：去掉推理用的 `/v1` 后缀。

        管理/日志接口（/api/log/self 等）挂在站点根，不在 `/v1` 下。
        """
        url = self.new_api_base_url.rstrip("/")
        if url.endswith("/v1"):
            url = url[: -len("/v1")]
        return url


def _read_bool(source: Mapping[str, str], name: str, default: bool) -> bool:
    value = source.get(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ConfigurationError(f"{name} must be a boolean")


def _read_string_set(source: Mapping[str, str], name: str) -> tuple[str, ...]:
    """解析逗号分隔的扩展名集合：去点、小写、去重、排序；缺省返回空元组。"""
    value = source.get(name)
    if value is None:
        return ()
    parts = (item.strip().lstrip(".").lower() for item in value.split(","))
    return tuple(sorted({item for item in parts if item}))


def _read_csv(source: Mapping[str, str], name: str, default: str) -> tuple[str, ...]:
    """解析逗号分隔的普通字符串列表（保留大小写与 ``*.`` 通配），去重排序。"""
    value = source.get(name, default)
    if value is None:
        return ()
    parts = (item.strip() for item in str(value).split(","))
    return tuple(sorted({item for item in parts if item}))


def _read_approval_policy(source: Mapping[str, str]) -> str:
    """解析审批策略环境变量；未知值按 none 处理并告警发生在校验层。"""
    value = (source.get("AGENTOS_APPROVAL_POLICY") or "").strip().lower()
    return value or _DEFAULT_APPROVAL_POLICY


def _read_int(
    source: Mapping[str, str],
    name: str,
    default: int,
    *,
    minimum: int,
    maximum: int,
) -> int:
    value = source.get(name)
    if value is None:
        return default
    try:
        parsed = int(value)
    except ValueError as exc:
        raise ConfigurationError(f"{name} must be an integer") from exc
    if not minimum <= parsed <= maximum:
        raise ConfigurationError(f"{name} must be between {minimum} and {maximum}")
    return parsed


def _read_float(
    source: Mapping[str, str],
    name: str,
    default: float,
    *,
    minimum: float,
) -> float:
    value = source.get(name)
    if value is None:
        return default
    try:
        parsed = float(value)
    except ValueError as exc:
        raise ConfigurationError(f"{name} must be a number") from exc
    if parsed < minimum:
        raise ConfigurationError(f"{name} must be at least {minimum}")
    return parsed
