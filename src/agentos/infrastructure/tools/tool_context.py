"""工具调用的受信任上下文、附件解析与产物写入契约。

- ``AttachmentResolver`` / ``ResolvedAttachment``：附件解析契约，由基础设施实现。
- ``AttachmentResolverFactory``：把本次任务的附件列表构造成解析器的唯一入口。
- ``ArtifactSink`` / ``WrittenArtifact``：工具产出文件的落盘与登记契约。
- ``ToolInvocationContext``：单次工具调用的受信任上下文，由执行器构造，模型无法伪造。

执行器、内置工具函数与附件解析器实现共同依赖这些类型，单独成模块是为了让
执行器不必 import 任何具体解析实现（构造解析器是工厂的职责）。

产物规则：模型只能通过 ``ctx.artifact_sink`` 写文件，绝不接受模型给出的物理路径；
租户/会话/任务/运行上下文由执行器注入，落盘位置与归属由基础设施决定。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from agentos.domain.artifact import ArtifactType
from agentos.domain.inline_attachment import InlineAttachment


class ResolvedAttachment:
    """解析后的附件内容与元数据。"""

    __slots__ = ("content", "extension", "display_name")

    def __init__(self, *, content: bytes, extension: str, display_name: str) -> None:
        self.content = content
        self.extension = extension
        self.display_name = display_name


@runtime_checkable
class AttachmentResolver(Protocol):
    """把受信任的 (tenant, session, task, attachment_id) 解析为文件字节。"""

    async def read_attachment(
        self,
        *,
        tenant_id: str,
        session_id: str | None,
        task_id: str | None,
        attachment_id: str,
    ) -> ResolvedAttachment:
        """校验归属后读取附件内容；越权或不存在时抛错。"""
        ...


@runtime_checkable
class AttachmentResolverFactory(Protocol):
    """把本次任务携带的附件构造成一个解析器；无附件时返回 None。"""

    def build(self, attachments: list[InlineAttachment] | None) -> AttachmentResolver | None:
        """为本次执行构造解析器；不持有跨调用的状态。"""
        ...


@dataclass(frozen=True, slots=True)
class WrittenArtifact:
    """一次成功写入的产物：返回给模型的引用信息（不含物理路径）。"""

    artifact_id: str
    display_name: str
    mime_type: str
    size_bytes: int
    artifact_type: ArtifactType


@runtime_checkable
class ArtifactSink(Protocol):
    """把模型生成的字节登记为任务产物。

    实现负责：校验租户/会话/任务归属、按受控目录落盘、写 artifacts 行。
    模型只能提交 display_name / mime_type / 内容，物理位置由实现决定。
    """

    async def write(
        self,
        *,
        display_name: str,
        content: bytes,
        mime_type: str,
        artifact_type: ArtifactType,
        metadata: dict[str, object] | None = None,
    ) -> WrittenArtifact:
        """写入产物并返回可展示引用；失败时抛错（由工具转成可读错误）。"""
        ...


@runtime_checkable
class ArtifactSinkFactory(Protocol):
    """为单次工具调用构造产物写入器；上下文不完整时返回 None。"""

    def build(
        self,
        *,
        tenant_id: str,
        session_id: str | None,
        task_id: str | None,
        run_id: str | None,
        step_id: str | None,
    ) -> ArtifactSink | None:
        """构造本次调用的 sink；调用方不持有跨调用状态。"""
        ...


class ToolInvocationContext:
    """单次工具调用的受信任上下文，由执行器构造，模型无法伪造。"""

    __slots__ = (
        "artifact_sink",
        "attachment_resolver",
        "session_id",
        "task_id",
        "tenant_id",
        "user_id",
    )

    def __init__(
        self,
        *,
        tenant_id: str,
        session_id: str | None = None,
        task_id: str | None = None,
        user_id: str | None = None,
        attachment_resolver: AttachmentResolver | None = None,
        artifact_sink: ArtifactSink | None = None,
    ) -> None:
        self.tenant_id = tenant_id
        self.session_id = session_id
        self.task_id = task_id
        self.user_id = user_id
        self.attachment_resolver = attachment_resolver
        self.artifact_sink = artifact_sink
