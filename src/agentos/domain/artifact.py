"""Artifact 领域实体：Agent 执行过程中产生的持久化产物。

规则：只依赖 stdlib 和纯类型，禁止引入任何框架或基础设施依赖。
不变量：
  - id、tenant_id、task_id、run_id 在整个生命周期内不变。
  - storage_uri 指向实际存储位置（对象存储路径或外部 URL），创建后不变。
  - Artifact 记录本身不存储文件内容，只存储元数据和引用。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class ArtifactType(StrEnum):
    """产物类型枚举，决定消费方如何处理该产物。"""

    TEXT = "text"              # 纯文本，如生成的文案、报告
    CODE = "code"              # 代码文件
    IMAGE = "image"            # 图片（PNG / JPEG / WebP）
    VIDEO = "video"            # 视频文件
    AUDIO = "audio"            # 音频文件
    DOCUMENT = "document"      # 结构化文档（PDF / DOCX 等）
    DATA = "data"              # 结构化数据（JSON / CSV 等）
    TOOL_OUTPUT = "tool_output"  # 工具调用的原始输出快照
    OTHER = "other"            # 其他类型


class ArtifactStatus(StrEnum):
    """产物生命周期状态。

    PENDING  → READY   : 文件写入完成，可供下载
    PENDING  → FAILED  : 写入失败，不可用
    READY    → DELETED : 按保留策略或用户请求软删除
    """

    PENDING = "pending"    # 写入中，尚不可访问
    READY = "ready"        # 可访问，终态之一
    FAILED = "failed"      # 写入失败，终态
    DELETED = "deleted"    # 已软删除，终态


_TERMINAL_ARTIFACT_STATUSES: frozenset[ArtifactStatus] = frozenset(
    {ArtifactStatus.READY, ArtifactStatus.FAILED, ArtifactStatus.DELETED}
)


@dataclass(frozen=True, slots=True)
class Artifact:
    """Agent 任务产生的持久化产物记录。

    文件内容由基础设施层写入对象存储；此实体只持有元数据和 storage_uri。
    通过 storage_uri 访问文件需经过访问控制检查，不可直接暴露给用户。
    """

    id: uuid.UUID
    tenant_id: str
    task_id: uuid.UUID
    run_id: uuid.UUID
    step_id: uuid.UUID | None       # 关联产物的 Step；无对应 Step 时为 None
    artifact_type: ArtifactType
    display_name: str               # 用于 UI 展示的文件名
    storage_uri: str                # 对象存储路径或外部 URL，不可直接暴露
    mime_type: str                  # MIME 类型，如 "image/png"
    size_bytes: int                 # 文件大小（字节）；PENDING 时为 0
    status: ArtifactStatus
    metadata: dict[str, Any]        # 扩展属性，如分辨率、时长、压缩算法等
    created_at: datetime
    updated_at: datetime

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        task_id: uuid.UUID,
        run_id: uuid.UUID,
        step_id: uuid.UUID | None,
        artifact_type: ArtifactType,
        display_name: str,
        storage_uri: str,
        mime_type: str,
        metadata: dict[str, Any] | None = None,
    ) -> Artifact:
        """工厂方法：创建 PENDING 状态的产物记录。"""
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            task_id=task_id,
            run_id=run_id,
            step_id=step_id,
            artifact_type=artifact_type,
            display_name=display_name,
            storage_uri=storage_uri,
            mime_type=mime_type,
            size_bytes=0,
            status=ArtifactStatus.PENDING,
            metadata=metadata or {},
            created_at=now,
            updated_at=now,
        )

    def mark_ready(self, *, size_bytes: int) -> Artifact:
        """文件写入完成，迁移为 READY 并记录文件大小。"""
        if self.is_terminal:
            raise ArtifactAlreadyTerminalError(
                f"Artifact {self.id} 已处于终态 {self.status}，不可再次迁移"
            )
        return Artifact(
            id=self.id,
            tenant_id=self.tenant_id,
            task_id=self.task_id,
            run_id=self.run_id,
            step_id=self.step_id,
            artifact_type=self.artifact_type,
            display_name=self.display_name,
            storage_uri=self.storage_uri,
            mime_type=self.mime_type,
            size_bytes=size_bytes,
            status=ArtifactStatus.READY,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

    def mark_failed(self) -> Artifact:
        """文件写入失败，迁移为 FAILED。"""
        if self.is_terminal:
            raise ArtifactAlreadyTerminalError(
                f"Artifact {self.id} 已处于终态 {self.status}，不可再次迁移"
            )
        return Artifact(
            id=self.id,
            tenant_id=self.tenant_id,
            task_id=self.task_id,
            run_id=self.run_id,
            step_id=self.step_id,
            artifact_type=self.artifact_type,
            display_name=self.display_name,
            storage_uri=self.storage_uri,
            mime_type=self.mime_type,
            size_bytes=0,
            status=ArtifactStatus.FAILED,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

    @property
    def is_terminal(self) -> bool:
        """是否已进入终态。"""
        return self.status in _TERMINAL_ARTIFACT_STATUSES

    @property
    def is_accessible(self) -> bool:
        """是否可供访问（仅 READY 状态）。"""
        return self.status == ArtifactStatus.READY


class ArtifactAlreadyTerminalError(Exception):
    """Artifact 已处于终态，再次迁移时抛出。"""
