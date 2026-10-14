"""InlineAttachment 解析器与工厂：按内存字典解析本次 Task 携带的附件字节。

规则：
- 只解析随任务消息内联传入的附件；不查数据库、不读文件系统。
- 附件字节的生命周期终止于本次 Task 执行，Task 结束即随对象一起释放。
- 不暴露任何物理路径；模型只能通过 attachment_id 引用。
- ``InlineAttachmentResolverFactory`` 是「附件列表 → 解析器」的唯一构造点；
  InProcessToolExecutor 只持有工厂接口，不 import 本模块的具体实现。
"""

from __future__ import annotations

from collections.abc import Iterable

from agentos.domain.inline_attachment import InlineAttachment
from agentos.infrastructure.tools.tool_context import ResolvedAttachment


class AttachmentReadError(Exception):
    """附件不可读（本次任务未携带该附件）。"""


class InlineAttachmentResolver:
    """实现 AttachmentResolver 协议，只认本次 Task 携带的附件字典。"""

    def __init__(self, attachments: Iterable[InlineAttachment]) -> None:
        self._by_id = {str(a.attachment_id): a for a in attachments}

    async def read_attachment(
        self,
        *,
        tenant_id: str,
        session_id: str | None,
        task_id: str | None,
        attachment_id: str,
    ) -> ResolvedAttachment:
        """按 attachment_id 取出内容；归属由内联来源保证，无需再校验。"""
        attachment = self._by_id.get(str(attachment_id))
        if attachment is None:
            raise AttachmentReadError(
                f"附件 {attachment_id} 不在本次任务携带的附件中（可能已过期）"
            )
        return ResolvedAttachment(
            content=attachment.content,
            extension=attachment.extension,
            display_name=attachment.display_name,
        )


class InlineAttachmentResolverFactory:
    """把本次任务的附件列表构造成解析器；无附件时返回 None。"""

    def build(self, attachments: list[InlineAttachment] | None) -> InlineAttachmentResolver | None:
        if not attachments:
            return None
        return InlineAttachmentResolver(attachments)
