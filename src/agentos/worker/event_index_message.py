"""事件索引队列消息的 Worker 入口。

消息结构由 Application Port 定义，Worker 只重导出以保持队列处理模块的稳定导入路径。
"""

from agentos.application.ports.event_index_message import EventIndexMessage

__all__ = ["EventIndexMessage"]
