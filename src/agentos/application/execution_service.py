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

import base64
import binascii
import logging
import uuid
from collections.abc import Callable
from dataclasses import replace

from agentos.application.ports.execution import ExecutionArtifactStore, ExecutionSubmitRequest
from agentos.domain.artifact import ArtifactType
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

    def __init__(
        self,
        uow: UnitOfWork,
        *,
        artifact_store: ExecutionArtifactStore | None = None,
    ) -> None:
        self._uow = uow
        self._artifact_store = artifact_store

    async def _externalize_attachments(
        self,
        request: SubmitExecutionRequest,
    ) -> list[dict[str, str]]:
        """把内联 base64 附件落盘为 Artifact，并在 progress 中只保留轻量引用。

        未配置 artifact_store 时保留原有内联结构，确保兼容旧部署与单元测试；
        单条落盘失败时保留原条目并记录警告，避免阻塞工具提交。
        """
        raw_items = request.attachments or []
        if not raw_items or self._artifact_store is None:
            return list(raw_items)

        externalized: list[dict[str, str]] = []
        for item in raw_items:
            if not isinstance(item, dict):
                continue
            if item.get("artifact_id"):
                externalized.append(dict(item))
                continue
            content_b64 = item.get("content_b64")
            if not isinstance(content_b64, str) or not content_b64:
                externalized.append(dict(item))
                continue
            try:
                raw_bytes = base64.b64decode(content_b64, validate=True)
            except (binascii.Error, ValueError):
                LOGGER.warning(
                    "提交 Execution 附件 base64 解码失败，保留原始条目交由执行端处理",
                    extra={
                        "task_id": str(request.task_id),
                        "attachment_id": str(item.get("attachment_id", "")),
                    },
                )
                externalized.append(dict(item))
                continue
            if not raw_bytes:
                externalized.append(dict(item))
                continue
            display_name = str(item.get("display_name") or "attachment")
            extension = str(item.get("extension") or "").lstrip(".").lower()
            attachment_id = str(item.get("attachment_id") or "")
            try:
                artifact = await self._artifact_store.write_bytes(
                    tenant_id=request.tenant_id,
                    task_id=request.task_id,
                    run_id=request.run_id,
                    display_name=display_name,
                    content=raw_bytes,
                    mime_type="application/octet-stream",
                    artifact_type=ArtifactType.OTHER,
                    metadata={
                        "source": "durable_execution_attachment",
                        "attachment_id": attachment_id,
                        "tool_call_id": request.tool_call_id,
                        "tool_name": request.tool_name,
                    },
                )
            except Exception:
                LOGGER.warning(
                    "提交 Execution 附件写入 Artifact 失败，回落内联保存",
                    extra={
                        "task_id": str(request.task_id),
                        "attachment_id": attachment_id,
                    },
                    exc_info=True,
                )
                externalized.append(dict(item))
                continue
            externalized.append(
                {
                    "attachment_id": attachment_id,
                    "display_name": display_name,
                    "extension": extension,
                    "artifact_id": str(artifact.id),
                }
            )
        return externalized

    async def submit(self, request: SubmitExecutionRequest) -> Execution:
        """提交执行：幂等创建 QUEUED 执行 + PENDING Operation + 调度消息。

        同一幂等键重复提交返回原 Execution（不重复建单、不重复发消息）；
        并发提交由 UNIQUE(tenant_id, idempotency_key) 兜底，冲突方回落查询。
        """
        # 在进入主数据库事务之前把大体积附件写入 Artifact，避免文件 I/O 占用事务锁。
        stored_attachments = await self._externalize_attachments(request)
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
                "attachments": stored_attachments,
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
                # 排队中取消：副作用确定未发出，账本必须同事务收敛，
                # 否则 Operation 永久 PENDING，审计与重试判断都会失真。
                await resolve_operation_if_pending(
                    uow, execution.operation_id, tenant_id, "排队中取消，未执行"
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

    async def load_result(self, execution: Execution) -> str | None:
        """读取执行结果文本（Agent 恢复时注入 ToolResult）。

        result 内联 JSONB 优先；超出体积限制的落 artifacts（result_ref）。
        """
        if execution.status != ExecutionStatus.SUCCEEDED:
            return None
        if execution.result is not None:
            return str(execution.result.get("output", ""))
        if execution.result_ref:
            try:
                artifact_id = uuid.UUID(execution.result_ref)
            except ValueError:
                LOGGER.error(
                    "Execution 结果引用的 result_ref 不是合法 UUID",
                    extra={
                        "execution_id": str(execution.id),
                        "result_ref": execution.result_ref,
                    },
                )
                return None
            if self._artifact_store is not None:
                loaded = await self._artifact_store.read_bytes(
                    tenant_id=execution.tenant_id,
                    artifact_id=artifact_id,
                )
                if loaded is None:
                    LOGGER.error(
                        "Execution 结果引用的产物不存在或无法读取",
                        extra={
                            "execution_id": str(execution.id),
                            "result_ref": execution.result_ref,
                        },
                    )
                    return None
                _, content = loaded
                return content.decode("utf-8", errors="replace")
            async with self._uow as uow:
                artifact = await uow.artifacts.get(artifact_id, execution.tenant_id)
            if artifact is None:
                LOGGER.error(
                    "Execution 结果引用的产物不存在",
                    extra={
                        "execution_id": str(execution.id),
                        "result_ref": execution.result_ref,
                    },
                )
                return None
            LOGGER.warning(
                "未配置 Artifact 内容读取器，result_ref 回落返回产物展示名",
                extra={
                    "execution_id": str(execution.id),
                    "result_ref": execution.result_ref,
                },
            )
            return artifact.display_name
        return None


async def resolve_operation_if_pending(
    uow: UnitOfWork,
    operation_id: str,
    tenant_id: str,
    summary: str,
    *,
    status: OperationStatus = OperationStatus.FAILED,
) -> None:
    """把仍 PENDING 的 Operation 收敛为指定终态（默认 FAILED；失联/重试耗尽传 UNKNOWN）。

    已进入终态的账本不再改写：同一 operation 可能已由执行路径写入 SUCCESS /
    UNKNOWN；调用方按副作用是否确定未发出选择 FAILED 或 UNKNOWN。
    """
    operation = await uow.operations.get(operation_id, tenant_id)
    if operation is None or operation.status != OperationStatus.PENDING:
        return
    await uow.operations.save(operation.resolve(status, result_summary=summary))


class ExecutionServiceClient:
    """ExecutionClient 端口实现：把 Runtime 的提交请求转成应用服务调用。

    Loop 只依赖 Port；本类负责每次调用构造独立 UoW（多库按租户路由）与
    ExecutionService，并把 ``ExecutionSubmitRequest`` 映射成
    ``SubmitExecutionRequest``。工具参数与内联附件随 Execution 持久化，
    Execution Worker 侧据此重建 ToolCall（少一样都会空参执行）。
    """

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        *,
        artifact_store: ExecutionArtifactStore | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._artifact_store = artifact_store

    async def submit(self, request: ExecutionSubmitRequest) -> Execution:
        try:
            mode = ExecutionMode(request.execution_mode)
        except ValueError as exc:
            raise PolicyViolationError(
                f"工具 {request.tool_name!r} 的执行模式 {request.execution_mode!r} 无效"
            ) from exc
        service = ExecutionService(self._uow_factory(), artifact_store=self._artifact_store)
        return await service.submit(
            SubmitExecutionRequest(
                tenant_id=request.tenant_id,
                task_id=request.task_id,
                tool_call_id=request.tool_call.id,
                tool_name=request.tool_name,
                mode=mode,
                idempotency_key=request.idempotency_key,
                user_id=request.user_id,
                run_id=request.run_id,
                step_id=request.step_id,
                max_attempts=request.max_attempts,
                timeout_seconds=request.timeout_seconds,
                intent=request.intent,
                tool_args=dict(request.tool_args or {}),
                operation_id=request.operation_id,
                attachments=request.attachments,
            )
        )

    async def load_result(self, execution: Execution) -> str | None:
        service = ExecutionService(self._uow_factory(), artifact_store=self._artifact_store)
        return await service.load_result(execution)
