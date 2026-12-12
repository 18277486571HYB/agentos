"""产物存储读端口：屏蔽本地磁盘与 S3/MinIO/OSS 对象存储的差异。

规则：
- Application 层与 Interface 层只依赖本端口读取产物字节或签发预签名下载 URL，
  绝不直接依赖 httpx 或具体对象存储适配器。
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from agentos.domain.artifact import Artifact


@runtime_checkable
class ArtifactBlobReader(Protocol):
    """按 Artifact 元数据读取原始字节并生成可选的短期预签名下载链接。"""

    async def read_bytes(self, artifact: Artifact) -> bytes:
        """读取产物原始字节；跨租户/越界抛 PolicyViolationError，缺失抛 NotFoundError。"""
        ...

    def generate_presigned_url(
        self,
        artifact: Artifact,
        *,
        expires_seconds: int = 300,
        download: bool = False,
    ) -> str | None:
        """签发短期预签名 GET URL；本地 file:// 等不支持预签名的后端返回 None。"""
        ...
