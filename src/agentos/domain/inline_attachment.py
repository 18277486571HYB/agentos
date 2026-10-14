"""InlineAttachment：随任务请求传入、仅在本次执行期间存在的附件值对象。

规则：
- 只依赖 stdlib；不落库、不落盘、不引用任何存储或框架实现。
- 原始字节只活在「任务提交 → Worker 内存 → 工具调用」这条路上，任务结束即释放；
  模型上下文里只出现解析后的文本，字节本身不进入模型消息。
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class InlineAttachment:
    """一次任务携带的附件字节与元数据；生命周期终止于本次 Task。"""

    attachment_id: str  # 本次任务内唯一的附件标识，由服务端生成
    display_name: str  # 原始文件名，仅用于展示与扩展名推断
    extension: str  # 规范化的小写扩展名，如 docx
    content: bytes  # 文件原始字节

    @property
    def size_bytes(self) -> int:
        """文件字节数。"""
        return len(self.content)
