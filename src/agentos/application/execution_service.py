"""ExecutionService：Execution 提交、查询与取消的应用服务。

职责：
- submit：幂等创建 Execution（QUEUED）+ 关联 Operation（PENDING）+ Outbox
  调度消息，三者同一事务提交。
- cancel：QUEUED 直接取消；RUNNING 转 CANCEL_REQUESTED 并投递取消消息，
  由 Execution Worker 通知后端后确认终态。
- get / get_by_tool_call：查询（Agent 恢复路径用）。

不做工具实际执行——执行由 Execution Worker + Backend 承担；
不做授权/审批——闸门在 AgentLoop 提交前已完成（提交即已过闸）。
幂等：submit 幂等键查重 + 数据库 UNIQUE(tenant_id, idempotency_key) 兜底，
并发提交时唯一约束冲突方回落读取原记录返回。
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import replace

from agentos.domain.errors import NotFoundError, PolicyViolationError
from agentos.domain.execution import (
    Execution,
    ExecutionMode,
    ExecutionStatus,
)
from agentos.domain.operation import Operation, OperationStatus
from agentos.domain.ports import UnitOfWork
from agentos.worker.message import ExecutionMessage

LOGGER = logging.getLogger(__name__)

# Execution 调度消息的 Outbox topic；Execution Worker 消费对应队列。
EXECUTION_TOPIC = "agentos.executions"


class SubmitExecutionRequest:
    """提交执行的请求参数。"""

    __slots__ = (
        "tenant_id",
        "task_id",
        "tool_call_id",
        "tool_name",
        "mode",
        "idempotency_key",
        "user_id",
        "run_id",
        "step_id",
        "max_attempts",
        "timeout_seconds",
        "intent",
        "tool_args",
        "operation_id",
        "attachments",
    )

    def __init__(
        self,
        *,
        tenant_id: str,
        task_id: uuid.UUID,
        tool_call_id: str,
        tool_name: str,
        mode: ExecutionMode,
        idempotency_key: str,
        user_id: str | None = None,
        run_id: uuid.UUID | None = None,
        step_id: str | None = None,
        max_attempts: int = 3,
        timeout_seconds: int | None = None,
        intent: str = "",
        tool_args: dict[str, object] | None = None,
        operation_id: str | None = None,
        attachments: list[dict[str, str]] | None = None,
    ) -> None:
        self.tenant_id = tenant_id
        self.task_id = task_id
        self.tool_call_id = tool_call_id
        self.tool_name = tool_name
        self.mode = mode
        self.idempotency_key = idempotency_key
        self.user_id = user_id
        self.run_id = run_id
        self.step_id = step_id
        self.max_attempts = max_attempts
        self.timeout_seconds = timeout_seconds
        self.intent = intent
        # 工具调用参数：随 Execution 持久化（Worker 重建 ToolCall 必需）。
        self.tool_args = tool_args or {}
        # 调用方派生的 Operation ID（Loop 预检已建账本时传入，保持单条账本）。
        self.operation_id = operation_id
        # 内联附件（base64）：跨进程传递给 Execution Worker。
        self.attachments = attachments


class ExecutionService:
    """Execution 生命周期的应用服务入口。"""

    def __init__(self, uow: UnitOfWork) -> None:
        self._uow = uow

    async def submit(self, request: SubmitExecutionRequest) -> Execution:
        """提交执行：幂等创建 QUEUED 执行 + PENDING Operation + 调度消息。

        同一幂等键重复提交返回原 Execution（不重复建单、不重复发消息）；
        并发提交由 UNIQUE(tenant_id, idempotency_key) 兜底，冲突方回落查询。
        """
        async with self._uow as uow:
            # 1. 幂等键查重：已有记录直接返回（恢复重提 / 消息重投场景）。
            existing = await uow.executions.get_by_tool_call(
                tenant_id=request.tenant_id,
                task_id=request.task_id,
                tool_call_id=request.tool_call_id,
            )
            if existing is not None:
                return existing

            execution = Execution.create(
                tenant_id=request.tenant_id,
                task_id=request.task_id,
                tool_call_id=request.tool_call_id,
                tool_name=request.tool_name,
                mode=request.mode,
                idempotency_key=request.idempotency_key,
                user_id=request.user_id,
                run_id=request.run_id,
                step_id=request.step_id,
                max_attempts=request.max_attempts,
                timeout_seconds=request.timeout_seconds,
            )

            # 2. Operation PENDING：副作用意图账本。
            #    调用方已用稳定派生 ID 建过账本（operation_id 传入）时复用同一条
            #    ——不在 submission 里再建随机账本，保证一次调用恰一条 Operation。
            if request.operation_id is not None:
                existing_op = await uow.operations.get(request.operation_id, request.tenant_id)
                if existing_op is None:
                    raise PolicyViolationError(
                        f"Execution 提交引用的 Operation 不存在：{request.operation_id}"
                    )
            else:
                operation = Operation.create(
                    operation_id=execution.operation_id,
                    tenant_id=request.tenant_id,
                    category=f"tool_call.{request.tool_name}",
                    intent=request.intent or f"执行工具 {request.tool_name}",
                    metadata={
                        "tool_call_id": request.tool_call_id,
                        "execution_id": str(execution.id),
                    },
                )

            # 3. 原子插入：唯一约束兜底并发；冲突说明另一事务刚提交，回落查询。
            #    插入携带 tool_args/attachments（progress 前置字段）：Worker
            #    重建 ToolCall 必需。调用方传入 operation_id 时覆写（单条账本）。
            insert_progress: dict[str, object] = {
                "tool_args": request.tool_args,
                "attachments": request.attachments or [],
            }
            execution_with_args = replace(execution, progress=insert_progress)
            if request.operation_id is not None:
                inserted = await uow.executions.insert_with_operation_id(
                    execution_with_args, request.operation_id
                )
            else:
                inserted = await uow.executions.insert(execution_with_args)
            if not inserted:
                existing = await uow.executions.get_by_tool_call(
                    tenant_id=request.tenant_id,
                    task_id=request.task_id,
                    tool_call_id=request.tool_call_id,
                )
                if existing is not None:
                    await uow.rollback()
                    return existing
                raise PolicyViolationError(
                    f"Execution 提交冲突且无法找回原记录：{request.idempotency_key}"
                )
            if request.operation_id is None:
                await uow.operations.save(operation)

            # 4. 调度消息：与执行记录同事务提交（Outbox 模式）。
            message = ExecutionMessage.for_execute(
                tenant_id=request.tenant_id,
                execution_id=str(execution.id),
                task_id=str(request.task_id),
                attempt=execution.attempt,
            )
            await uow.outbox.publish(
                topic=EXECUTION_TOPIC,
                payload=message.to_bytes(),
                idempotency_key=message.idempotency_key,
                tenant_id=request.tenant_id,
            )
            await uow.commit()

        LOGGER.info(
            "Execution 已提交",
            extra={
                "execution_id": str(execution.id),
                "task_id": str(request.task_id),
                "tool_name": request.tool_name,
                "mode": request.mode.value,
            },
        )
        return execution

    async def submit_inline_terminal(
        self,
        request: SubmitExecutionRequest,
        *,
        result: dict[str, object] | None = None,
        result_ref: str | None = None,
    ) -> Execution:
        """内联快路径：提交事务内同步执行并直接写终态。

        短工具（inline 模式）在同进程内完成，不经消息队列：
        一个事务内建单（QUEUED）+ Operation PENDING，随后独立事务写
        RUNNING→SUCCEEDED 终态 + Operation SUCCESS。执行期间不持有事务
        （防连接占用与行锁长持）。

        双执行防护：submit() 会发布 EXECUTE 调度消息（Outbox 模式），若
        Execution Worker 在本进程执行完成前抢先消费，工具会跑两遍。因此
        内联路径建单后立即领取（QUEUED→RUNNING with worker_id='inline'），
        Worker 侧 claim 的 CAS（expected=QUEUED）必然不命中而跳过。
        """
        execution = await self.submit(request)
        if execution.status != ExecutionStatus.QUEUED:
            # 已有记录（幂等命中）：终态已由原执行落账，直接返回。
            return execution

        async with self._uow as uow:
            running = execution.start(worker_id="inline", fencing_token=0)
            claimed = await uow.executions.save_status_cas(
                running, expected_status=ExecutionStatus.QUEUED
            )
            await uow.commit()
        if not claimed:
            # 已被 Execution Worker 抢先领取：不重复执行，返回当前状态。
            LOGGER.info(
                "内联快路径建单后已被 Worker 领取，放弃内联执行",
                extra={"execution_id": str(execution.id)},
            )
            return await self.get(tenant_id=request.tenant_id, execution_id=execution.id)

        succeeded = running.mark_succeeded(result=result, result_ref=result_ref)
        async with self._uow as uow:
            await uow.executions.save_status_cas(succeeded, expected_status=ExecutionStatus.RUNNING)
            operation = Operation(
                operation_id=execution.operation_id,
                tenant_id=request.tenant_id,
                category=f"tool_call.{request.tool_name}",
                intent=request.intent or f"执行工具 {request.tool_name}",
                status=OperationStatus.PENDING,
                result_summary=None,
                metadata={"tool_call_id": request.tool_call_id, "execution_id": str(execution.id)},
                created_at=execution.created_at,
                resolved_at=None,
            )
            await uow.operations.save(operation.resolve(OperationStatus.SUCCESS))
            await uow.commit()

        LOGGER.info(
            "内联 Execution 已完成",
            extra={"execution_id": str(execution.id), "tool_name": request.tool_name},
        )
        return succeeded

    async def get(self, *, tenant_id: str, execution_id: uuid.UUID) -> Execution:
        """查询执行记录；不存在时抛 NotFoundError。"""
        async with self._uow as uow:
            execution = await uow.executions.get(execution_id, tenant_id)
        if execution is None:
            raise NotFoundError("Execution", str(execution_id))
        return execution

    async def get_by_tool_call(
        self, *, tenant_id: str, task_id: uuid.UUID, tool_call_id: str
    ) -> Execution | None:
        """按工具调用关联查询（Agent 恢复路径）。"""
        async with self._uow as uow:
            return await uow.executions.get_by_tool_call(
                tenant_id=tenant_id,
                task_id=task_id,
                tool_call_id=tool_call_id,
            )

    async def cancel(self, *, tenant_id: str, execution_id: uuid.UUID) -> Execution:
        """取消执行：QUEUED 直接取消；RUNNING 转 CANCEL_REQUESTED 并发取消消息。

        终态执行不可取消（幂等返回当前状态）。
        """
        async with self._uow as uow:
            execution = await uow.executions.get(execution_id, tenant_id)
            if execution is None:
                raise NotFoundError("Execution", str(execution_id))
            if execution.is_terminal:
                return execution
            if execution.status == ExecutionStatus.CANCEL_REQUESTED:
                # 已在取消流程中：重复请求幂等返回，不重复发消息。
                return execution

            if execution.status == ExecutionStatus.QUEUED:
                cancelled = execution.cancel_queued()
                await uow.executions.save_status_cas(
                    cancelled, expected_status=ExecutionStatus.QUEUED
                )
                await uow.commit()
                LOGGER.info(
                    "排队中的 Execution 已取消",
                    extra={"execution_id": str(execution_id)},
                )
                return cancelled

            # RUNNING：转 CANCEL_REQUESTED 并投递取消消息（后端确认后收敛终态）。
            requested = execution.request_cancel()
            await uow.executions.save_status_cas(requested, expected_status=ExecutionStatus.RUNNING)
            message = ExecutionMessage.for_cancel(
                tenant_id=tenant_id,
                execution_id=str(execution_id),
                task_id=str(execution.task_id),
            )
            await uow.outbox.publish(
                topic=EXECUTION_TOPIC,
                payload=message.to_bytes(),
                idempotency_key=message.idempotency_key,
                tenant_id=tenant_id,
            )
            await uow.commit()

        LOGGER.info(
            "Execution 取消已请求，等待后端确认",
            extra={"execution_id": str(execution_id)},
        )
        return requested

    async def confirm_cancelled(self, *, tenant_id: str, execution_id: uuid.UUID) -> Execution:
        """后端确认真实停止：CANCEL_REQUESTED → CANCELLED。

        由 Execution Worker 在通知后端停止后调用；工具先行完成时改走
        mark_succeeded / mark_failed 路径（结果仍有效）。
        """
        async with self._uow as uow:
            execution = await uow.executions.get(execution_id, tenant_id)
            if execution is None:
                raise NotFoundError("Execution", str(execution_id))
            if execution.status != ExecutionStatus.CANCEL_REQUESTED:
                # 已被其他路径收敛（完成/失败/已取消）：幂等返回当前状态。
                return execution
            cancelled = execution.mark_cancelled()
            await uow.executions.save_status_cas(
                cancelled, expected_status=ExecutionStatus.CANCEL_REQUESTED
            )
            await uow.commit()
        return cancelled

    async def load_result(self, execution: Execution) -> str | None:
        """读取执行结果文本（Agent 恢复时注入 ToolResult）。

        result 内联 JSONB 优先；超出体积限制的落 artifacts（result_ref）。
        """
        if execution.status != ExecutionStatus.SUCCEEDED:
            return None
        if execution.result is not None:
            return str(execution.result.get("output", ""))
        if execution.result_ref:
            async with self._uow as uow:
                artifact = await uow.artifacts.get(
                    uuid.UUID(execution.result_ref), execution.tenant_id
                )
            if artifact is None:
                LOGGER.error(
                    "Execution 结果引用的产物不存在",
                    extra={
                        "execution_id": str(execution.id),
                        "result_ref": execution.result_ref,
                    },
                )
                return None
            return artifact.display_name
        return None
