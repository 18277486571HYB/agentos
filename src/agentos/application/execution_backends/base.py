"""Execution Backend：真正执行工具的底层适配层。

职责边界：
- ExecutionService 管执行生命周期（排队/租约/取消/恢复）；
- Backend 只负责「拿到 Execution → 调底层执行器 → 返回结果文本」。
- Backend 不写执行状态、不发消息——状态收敛统一由 ExecutionHandler 完成，
  避免 backend 实现各自为政破坏状态机。

第一阶段实现 inline 与 thread 两种；process / remote 预留。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from uuid import UUID

    from agentos.domain.execution import Execution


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
