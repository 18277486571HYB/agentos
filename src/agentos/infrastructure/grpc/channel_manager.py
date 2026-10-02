"""GrpcChannelManager：gRPC Channel 连接池管理器。

规则：
- 每个 endpoint 复用同一个长期 Channel，禁止每次调用新建连接。
- 使用 mTLS（生产环境），本地测试环境允许 insecure 模式。
- Channel 关闭通过 shutdown() 优雅执行，等待活跃 RPC 完成后再关闭。
- 并发上限通过信号量在 Python 层控制，防止单 Tool Worker 被打爆。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

LOGGER = logging.getLogger(__name__)

# 单个 endpoint 最大并发 RPC 数
_DEFAULT_MAX_CONCURRENCY = 50
# Channel 空闲超时后关闭（秒）；None 表示永久保持
_IDLE_TIMEOUT_SECONDS = 300


@dataclass
class ChannelConfig:
    """单个 gRPC endpoint 的连接配置。"""

    endpoint: str                         # host:port 格式
    use_tls: bool = True                  # 是否启用 TLS/mTLS
    tls_cert_path: str | None = None      # 客户端证书路径（mTLS）
    tls_key_path: str | None = None       # 客户端私钥路径（mTLS）
    tls_ca_path: str | None = None        # CA 证书路径
    max_concurrency: int = _DEFAULT_MAX_CONCURRENCY
    deadline_seconds: float = 30.0


class ChannelEntry:
    """单个 endpoint 的 Channel 包装，持有并发信号量。"""

    def __init__(self, config: ChannelConfig) -> None:
        self.config = config
        self._channel: Any = None        # grpc.aio.Channel 延迟初始化
        self._semaphore = asyncio.Semaphore(config.max_concurrency)
        self._lock = asyncio.Lock()

    async def get_channel(self) -> Any:
        """获取或创建 gRPC Channel（延迟初始化，线程安全）。"""
        if self._channel is not None:
            return self._channel
        async with self._lock:
            if self._channel is not None:
                return self._channel
            self._channel = await self._create_channel()
        return self._channel

    async def _create_channel(self) -> Any:
        """创建 gRPC Channel；grpcio-aio 在步骤八集成时引入，此处做防护性延迟导入。"""
        try:
            import grpc.aio  # type: ignore[import-untyped]
        except ImportError:
            raise ImportError(
                "grpcio 未安装，gRPC Tool Worker 调用需要 grpcio>=1.84。"
                "请在引入真实 Tool Worker 时安装该依赖。"
            )

        if not self.config.use_tls:
            LOGGER.warning(
                "gRPC Channel 使用不安全模式（insecure），请勿在生产环境使用",
                extra={"endpoint": self.config.endpoint},
            )
            channel = grpc.aio.insecure_channel(self.config.endpoint)
        else:
            # mTLS：加载客户端证书和 CA
            credentials = self._build_credentials()
            channel = grpc.aio.secure_channel(self.config.endpoint, credentials)

        LOGGER.info(
            "gRPC Channel 已创建",
            extra={"endpoint": self.config.endpoint, "tls": self.config.use_tls},
        )
        return channel

    def _build_credentials(self) -> Any:
        """构建 mTLS 凭证；证书路径来自配置，不硬编码。"""
        import grpc  # type: ignore[import-untyped]

        def _read(path: str | None) -> bytes | None:
            if path is None:
                return None
            with open(path, "rb") as f:
                return f.read()

        return grpc.ssl_channel_credentials(
            root_certificates=_read(self.config.tls_ca_path),
            private_key=_read(self.config.tls_key_path),
            certificate_chain=_read(self.config.tls_cert_path),
        )

    async def close(self) -> None:
        """优雅关闭 Channel，等待活跃 RPC 完成后再关闭。"""
        if self._channel is not None:
            await self._channel.close(grace=5.0)
            self._channel = None
            LOGGER.info("gRPC Channel 已关闭", extra={"endpoint": self.config.endpoint})

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[Any]:
        """获取并发许可并返回 Channel；超出并发上限时等待。"""
        async with self._semaphore:
            channel = await self.get_channel()
            yield channel


class GrpcChannelManager:
    """管理所有 gRPC Tool Worker endpoint 的 Channel 池。

    使用方式：
        manager = GrpcChannelManager()
        manager.register(ChannelConfig(endpoint="tool-worker:50051"))
        async with manager.channel("tool-worker:50051") as ch:
            stub = ToolExecutorStub(ch)
            ...
        await manager.shutdown()
    """

    def __init__(self) -> None:
        self._entries: dict[str, ChannelEntry] = {}

    def register(self, config: ChannelConfig) -> None:
        """注册一个 endpoint 配置；已注册时静默忽略（启动时调用一次）。"""
        if config.endpoint not in self._entries:
            self._entries[config.endpoint] = ChannelEntry(config)
            LOGGER.info(
                "gRPC endpoint 已注册",
                extra={"endpoint": config.endpoint, "tls": config.use_tls},
            )

    @asynccontextmanager
    async def channel(self, endpoint: str) -> AsyncIterator[Any]:
        """获取指定 endpoint 的 Channel；endpoint 未注册时抛 KeyError。"""
        entry = self._entries.get(endpoint)
        if entry is None:
            raise KeyError(f"gRPC endpoint 未注册：{endpoint}")
        async with entry.acquire() as ch:
            yield ch

    async def shutdown(self) -> None:
        """关闭所有 Channel，Worker 进程退出时调用。"""
        for entry in self._entries.values():
            try:
                await entry.close()
            except Exception:
                LOGGER.exception(
                    "关闭 gRPC Channel 时发生异常",
                    extra={"endpoint": entry.config.endpoint},
                )
        self._entries.clear()
        LOGGER.info("GrpcChannelManager 已关闭所有 Channel")
