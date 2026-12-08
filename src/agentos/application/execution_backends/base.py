"""Execution Backend：真正执行工具的底层适配层。

职责边界：
- ExecutionService 管执行生命周期（排队/租约/取消/恢复）；
- Backend 只负责「拿到 Execution → 调底层执行器 → 返回结果文本」。
- Backend 不写执行状态、不发消息——状态收敛统一由 ExecutionHandler 完成，
  避免 backend 实现各自为政破坏状态机。

第一阶段实现 inline 与 thread 两种；process / remote 预留。
"""

from __future__ import annotations

import base64
import binascii
import logging
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from agentos.domain.inline_attachment import InlineAttachment

if TYPE_CHECKING:
    from uuid import UUID

    from agentos.application.ports.execution import ExecutionArtifactStore
    from agentos.domain.execution import Execution

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ExecutionResult:
    """Backend 的执行结果：output 是给模型看的文本。"""

    output: str
    error: str | None = None
    # 大结果（超内联体积上限）落产物后回填引用。
    result_ref: str | None = None


@runtime_checkable
class ExecutionBackend(Protocol):
    """单个执行模式的底层适配协议。"""

    async def execute(self, execution: Execution) -> ExecutionResult:
        """执行一次工具调用。

        抛出的异常由 ExecutionHandler 捕获并按策略收敛为 FAILED / UNKNOWN；
        backend 自身不吞异常。
        """
        ...

    async def cancel(self, execution_id: UUID) -> bool:
        """请求底层停止执行；返回是否确认停止。

        thread 模式不可硬终止：返回 False 表示只能协作式放弃等待，
        由调用方决定收敛语义（不伪造 CANCELLED）。
        """
        ...


def decode_execution_attachments(execution: Execution) -> list[InlineAttachment]:
    """从 Execution 持久化的 progress 解码内联附件。

    提交方（Loop）把附件编码为 ``{"attachment_id", "display_name",
    "extension", "content_b64"}`` 写入 progress；单条损坏只跳过该条，
    不能让整个执行失败——与任务消息的附件解码口径一致。
    """
    raw_items = execution.progress.get("attachments")
    if not isinstance(raw_items, list):
        return []
    decoded: list[InlineAttachment] = []
    for index, item in enumerate(raw_items):
        if not isinstance(item, dict):
            continue
        attachment_id = str(item.get("attachment_id", "")).strip()
        content_b64 = item.get("content_b64")
        if not attachment_id or not isinstance(content_b64, str):
            LOGGER.warning(
                "Execution 附件缺少 attachment_id 或 content_b64，已跳过",
                extra={"execution_id": str(execution.id), "attachment_index": index},
            )
            continue
        try:
            content = base64.b64decode(content_b64, validate=True)
        except (binascii.Error, ValueError):
            LOGGER.warning(
                "Execution 附件 base64 解码失败，已跳过",
                extra={"execution_id": str(execution.id), "attachment_id": attachment_id},
            )
            continue
        decoded.append(
            InlineAttachment(
                attachment_id=attachment_id,
                display_name=str(item.get("display_name") or "attachment"),
                extension=str(item.get("extension") or "").lstrip(".").lower(),
                content=content,
            )
        )
    return decoded


async def load_execution_attachments(
    execution: Execution,
    *,
    artifact_store: ExecutionArtifactStore | None = None,
) -> list[InlineAttachment]:
    """加载 Execution 关联的附件：优先按 artifact_id 读取，兼容历史内联 base64。

    新提交在配置产物存储后仅把轻量 ``artifact_id`` 写入 ``executions.progress``；
    升级过渡期或未配置产物存储时仍可回落解码 ``content_b64``，保证无感切换。
    单条缺失或损坏只记录警告并跳过，不中断整个工具执行。
    """
    raw_items = execution.progress.get("attachments")
    if not isinstance(raw_items, list):
        return []
    decoded: list[InlineAttachment] = []
    for index, item in enumerate(raw_items):
        if not isinstance(item, dict):
            continue
        attachment_id = str(item.get("attachment_id", "")).strip()
        if not attachment_id:
            LOGGER.warning(
                "Execution 附件缺少 attachment_id，已跳过",
                extra={"execution_id": str(execution.id), "attachment_index": index},
            )
            continue

        display_name = str(item.get("display_name") or "attachment")
        extension = str(item.get("extension") or "").lstrip(".").lower()
        artifact_ref = item.get("artifact_id")
        if isinstance(artifact_ref, str) and artifact_ref.strip():
            if artifact_store is None:
                LOGGER.warning(
                    "Execution 附件引用了 Artifact，但未配置产物读取器，已跳过",
                    extra={
                        "execution_id": str(execution.id),
                        "attachment_id": attachment_id,
                        "artifact_id": artifact_ref,
                    },
                )
                continue
            try:
                parsed_id = uuid.UUID(artifact_ref.strip())
            except ValueError:
                LOGGER.warning(
                    "Execution 附件的 artifact_id 格式非法，已跳过",
                    extra={
                        "execution_id": str(execution.id),
                        "attachment_id": attachment_id,
                        "artifact_id": artifact_ref,
                    },
                )
                continue
            loaded = await artifact_store.read_bytes(
                tenant_id=execution.tenant_id,
                artifact_id=parsed_id,
            )
            if loaded is None:
                LOGGER.warning(
                    "Execution 附件引用的 Artifact 不存在或无法读取，已跳过",
                    extra={
                        "execution_id": str(execution.id),
                        "attachment_id": attachment_id,
                        "artifact_id": artifact_ref,
                    },
                )
                continue
            _, content = loaded
            decoded.append(
                InlineAttachment(
                    attachment_id=attachment_id,
                    display_name=display_name,
                    extension=extension,
                    content=content,
                )
            )
            continue

        content_b64 = item.get("content_b64")
        if not isinstance(content_b64, str):
            LOGGER.warning(
                "Execution 附件既无 artifact_id 也无 content_b64，已跳过",
                extra={"execution_id": str(execution.id), "attachment_id": attachment_id},
            )
            continue
        try:
            content = base64.b64decode(content_b64, validate=True)
        except (binascii.Error, ValueError):
            LOGGER.warning(
                "Execution 附件 base64 解码失败，已跳过",
                extra={"execution_id": str(execution.id), "attachment_id": attachment_id},
            )
            continue
        decoded.append(
            InlineAttachment(
                attachment_id=attachment_id,
                display_name=display_name,
                extension=extension,
                content=content,
            )
        )
    return decoded
