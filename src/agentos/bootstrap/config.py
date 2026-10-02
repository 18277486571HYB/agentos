"""从环境变量加载并完成校验的进程配置。"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

_DEFAULT_ENVIRONMENT = "local"
_DEFAULT_SERVICE_NAME = "agentos"
_DEFAULT_HOST = "127.0.0.1"
_DEFAULT_API_PORT = 8080
_DEFAULT_WORKER_POLL_INTERVAL_SECONDS = 1.0
_DEFAULT_LOG_LEVEL = "INFO"

_DEFAULT_DATABASE_POOL_MIN = 2
_DEFAULT_DATABASE_POOL_MAX = 10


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
    log_level: str = "INFO"
    database_url: str = ""
    database_pool_min: int = _DEFAULT_DATABASE_POOL_MIN
    database_pool_max: int = _DEFAULT_DATABASE_POOL_MAX
    # ── chat-auth / JWT 认证 ──────────────────────────────────────────────
    chat_auth_url: str = ""
    """chat-auth HTTP 服务地址，如 http://chat-auth:8081；local/test 环境可留空使用 Stub。"""
    jwks_url: str = ""
    """JWKS 端点；留空时从 chat_auth_url 推导为 {chat_auth_url}/.well-known/jwks.json。"""
    jwt_issuer: str = ""
    """JWT iss 期望值；非 local/test 环境必填。"""
    jwt_audience: str = "agentos"
    """JWT aud 期望值。"""
    jwks_cache_ttl_seconds: int = 300
    """JWKS 公钥缓存有效期（秒）；过期后下次 verify 时异步刷新，默认 300。"""
    auth_http_timeout_seconds: float = 3.0
    """调用 chat-auth HTTP API 的超时上限（秒）。"""
    # ── AI 中台（gRPC CapabilityService）─────────────────────────────────
    ai_platform_grpc_endpoint: str = ""
    """AI 中台 gRPC endpoint，格式 host:port，如 ai-platform:50051。"""
    ai_platform_token_secret_ref: str = "AI_PLATFORM_TOKEN"
    """AI 中台内部服务 Token 的环境变量名（通过 SecretRef/ENV 解析）。"""
    ai_platform_use_tls: bool = True
    """AI 中台 gRPC 是否启用 TLS/mTLS；local/test 环境可设为 False。"""
    # ── RabbitMQ 消息队列 ────────────────────────────────────────────────
    rabbitmq_url: str = ""
    """RabbitMQ AMQP 连接 URL，如 amqp://user:pass@rabbitmq:5672/。local/test 可留空使用 Stub。"""
    rabbitmq_exchange: str = "agentos.tasks"
    """AgentOS 使用的 RabbitMQ 交换机名称。"""
    # ── Elasticsearch 历史检索 ───────────────────────────────────────────
    es_url: str = ""
    """Elasticsearch URL，如 https://es:9200。留空时禁用 ES 检索，退化为纯滑动窗口。"""
    es_api_key: str = ""
    """Elasticsearch API Key（可选）。"""
    es_index_name: str = "agentos_events"
    """AgentOS 事件索引名称。"""
    context_recent_turns: int = 10
    """上下文滑动窗口保留的最近轮数。"""
    context_max_tokens: int = 6000
    """上下文 token 预算上限（粗估），超出时裁剪旧消息。"""
    # ── Elasticsearch（上下文检索）────────────────────────────────────────
    es_url: str = ""
    """ES HTTP 地址，如 http://elasticsearch:9200；非 local/test 必填。"""
    es_index_name: str = "agentos_events"
    """ES 事件索引名；与 event_indexer 保持一致。"""
    # ── Reranker HTTP 服务 ───────────────────────────────────────────────
    reranker_url: str = ""
    """跨编码器重排服务地址，如 http://reranker:8000；非 local/test 必填。"""
    reranker_timeout_seconds: float = 5.0
    """Reranker 单次请求超时（秒）。"""
    # ── Embedding / Compressor 模型（走 AI 中台 gRPC）────────────────────
    embedding_model: str = "text-embedding-v1"
    """向量化模型名称；传给 AIPlatformEmbeddingAdapter。"""
    compressor_model: str = "claude-sonnet-5"
    """上下文压缩模型名称；传给 AIPlatformContextCompressor。"""

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> AppConfig:
        """构建经过校验的配置，不读取密钥，也不访问网络。"""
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
            log_level=source.get("AGENTOS_LOG_LEVEL", _DEFAULT_LOG_LEVEL).upper(),
            database_url=source.get("AGENTOS_DATABASE_URL", ""),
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
            jwt_audience=source.get("AGENTOS_JWT_AUDIENCE", "agentos"),
            jwks_cache_ttl_seconds=_read_int(
                source, "AGENTOS_JWKS_CACHE_TTL_SECONDS", 300, minimum=10, maximum=3600
            ),
            auth_http_timeout_seconds=_read_float(
                source, "AGENTOS_AUTH_HTTP_TIMEOUT_SECONDS", 3.0, minimum=0.1
            ),
            ai_platform_grpc_endpoint=source.get("AGENTOS_AI_PLATFORM_GRPC_ENDPOINT", ""),
            ai_platform_token_secret_ref=source.get(
                "AGENTOS_AI_PLATFORM_TOKEN_SECRET_REF", "AI_PLATFORM_TOKEN"
            ),
            ai_platform_use_tls=source.get("AGENTOS_AI_PLATFORM_USE_TLS", "true").lower()
            != "false",
            rabbitmq_url=source.get("AGENTOS_RABBITMQ_URL", ""),
            rabbitmq_exchange=source.get("AGENTOS_RABBITMQ_EXCHANGE", "agentos.tasks"),
            es_url=source.get("AGENTOS_ES_URL", ""),
            es_api_key=source.get("AGENTOS_ES_API_KEY", ""),
            es_index_name=source.get("AGENTOS_ES_INDEX_NAME", "agentos_events"),
            context_recent_turns=_read_int(
                source, "AGENTOS_CONTEXT_RECENT_TURNS", 10, minimum=1, maximum=100
            ),
            context_max_tokens=_read_int(
                source, "AGENTOS_CONTEXT_MAX_TOKENS", 6000, minimum=1000, maximum=128000
            ),
        )
        config.validate()
        return config

    def validate(self) -> None:
        """校验进程启动前的不变量。"""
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
        if self.environment not in {"local", "test"} and not self.chat_auth_url.strip():
            raise ConfigurationError(
                "AGENTOS_CHAT_AUTH_URL 在非 local/test 环境下必须配置"
            )
        if self.environment not in {"local", "test"} and not self.jwt_issuer.strip():
            raise ConfigurationError(
                "AGENTOS_JWT_ISSUER 在非 local/test 环境下必须配置"
            )
        if self.environment not in {"local", "test"} and not self.es_url.strip():
            raise ConfigurationError(
                "AGENTOS_ES_URL 在非 local/test 环境下必须配置"
            )
        if self.environment not in {"local", "test"} and not self.reranker_url.strip():
            raise ConfigurationError(
                "AGENTOS_RERANKER_URL 在非 local/test 环境下必须配置"
            )
        if self.environment not in {"local", "test"} and not self.ai_platform_grpc_endpoint.strip():
            raise ConfigurationError(
                "AGENTOS_AI_PLATFORM_GRPC_ENDPOINT 在非 local/test 环境下必须配置"
            )

    @property
    def effective_jwks_url(self) -> str:
        """返回有效的 JWKS URL；未显式配置时从 chat_auth_url 推导。"""
        if self.jwks_url:
            return self.jwks_url
        if self.chat_auth_url:
            return self.chat_auth_url.rstrip("/") + "/.well-known/jwks.json"
        return ""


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
