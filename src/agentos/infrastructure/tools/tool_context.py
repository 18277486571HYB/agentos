"""工具调用的受信任上下文与附件解析契约。

- ``AttachmentResolver`` / ``ResolvedAttachment``：附件解析契约，由基础设施实现。
- ``AttachmentResolverFactory``：把本次任务的附件列表构造成解析器的唯一入口。
- ``ToolInvocationContext``：单次工具调用的受信任上下文，由执行器构造，模型无法伪造。

执行器、内置工具函数与附件解析器实现共同依赖这些类型，单独成模块是为了让
执行器不必 import 任何具体解析实现（构造解析器是工厂的职责）。
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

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


class ToolInvocationContext:
    """单次工具调用的受信任上下文，由执行器构造，模型无法伪造。"""

    __slots__ = ("attachment_resolver", "session_id", "task_id", "tenant_id")

    def __init__(
        self,
        *,
        tenant_id: str,
        session_id: str | None = None,
        task_id: str | None = None,
        attachment_resolver: AttachmentResolver | None = None,
    ) -> None:
        self.tenant_id = tenant_id
        self.session_id = session_id
        self.task_id = task_id
        self.attachment_resolver = attachment_resolver
