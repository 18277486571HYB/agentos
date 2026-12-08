"""ExecutionClient：Agent Runtime 提交持久化执行的端口。

Loop 只依赖本协议，不依赖 ExecutionService 实现：
- submit：提交 durable 执行，返回已创建的 Execution（QUEUED/RUNNING）。
- load_result：恢复时读取已完成 Execution 的结果文本（注入 ToolResult）。

实现侧（application/execution_service.py 或装配层）负责幂等、Operation
账本与 Outbox 调度消息；本端口不承载状态机。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    import uuid

    from agentos.domain.artifact import Artifact, ArtifactType
    from agentos.domain.execution import Execution
    from agentos.domain.loop import ToolCall


@dataclass(frozen=True, slots=True)
class ExecutionSubmitRequest:
    """Loop 提交 durable 执行的请求。"""

    tenant_id: str
    task_id: uuid.UUID
    run_id: uuid.UUID
    step_id: str
    tool_call: ToolCall
    tool_name: str
    execution_mode: str  # ExecutionMode.value：async / thread / process / remote
    timeout_seconds: int | None
    idempotency_key: str
    user_id: str | None = None
    max_attempts: int = 3
    intent: str = ""
    # 工具调用参数：随 Execution 持久化，Worker 重建 ToolCall 必需。
    tool_args: dict[str, object] | None = None
    # 内联附件（base64 字典列表）：跨进程传递给 Execution Worker。
    attachments: list[dict[str, str]] | None = None
    # 调用方派生的 Operation ID（Loop 预检已建账本时传入，保持单条账本）。
    operation_id: str | None = None


@runtime_checkable
class ExecutionClient(Protocol):
    """Agent Runtime 视角的执行控制客户端。"""

    async def submit(self, request: ExecutionSubmitRequest) -> Execution:
        """提交执行；幂等键命中时返回既有 Execution（恢复重提不重复建单）。"""
        ...

    async def load_result(self, execution: Execution) -> str | None:
        """读取 SUCCEEDED 执行的结果文本。"""
        ...


@runtime_checkable
class ExecutionArtifactStore(Protocol):
    """Durable Execution 附件与大结果的产物读写端口。

    把原本塞进 PostgreSQL JSONB 的大体积 base64 附件与超长工具输出
    转移到受管 Artifact 存储，避免数据库膨胀与大行写放大。
    """

    async def write_bytes(
        self,
        *,
        tenant_id: str,
        task_id: uuid.UUID,
        run_id: uuid.UUID | None,
        display_name: str,
        content: bytes,
        mime_type: str,
        artifact_type: ArtifactType,
        metadata: dict[str, object] | None = None,
    ) -> Artifact:
        """把二进制内容持久化为 READY 状态的产物并返回元数据。"""
        ...

    async def read_bytes(
        self,
        *,
        tenant_id: str,
        artifact_id: uuid.UUID,
    ) -> tuple[Artifact, bytes] | None:
        """按租户与产物 ID 读取产物元数据与字节内容；不存在时返回 None。"""
        ...
