"""PersistentAgentLoop：可恢复 Agent 生命周期的持久化实现。

规则：
- 只依赖 Application Ports、Runtime 层组件和 Domain 类型；不直接访问数据库。
- 每一步推理前校验 cancel_event；收到取消信号时立即停止，不再发起新的模型调用。
- 工具调用前写入 Operation PENDING；调用后更新 Operation 终态（SUCCESS / FAILED / UNKNOWN）。
- 每轮步骤完成后写入 STEP_COMPLETED / STEP_FAILED 事件和 Usage 记录，保证可观测性。
- 步骤七暂不实现 memory 读写（步骤七 7.3 子步骤），预留 Port 接口。
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import uuid
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, TypeVar, cast

from agentos.application.authorization_context_judge import subject_allows_tool
from agentos.application.ports.event_index_message import EventIndexMessage
from agentos.application.ports.execution import ExecutionClient
from agentos.application.ports.tool_executor import (
    ToolApprovalDeniedError,
    ToolApprovalRequiredError,
    ToolAuthorizationError,
    ToolExecutor,
    ToolExecutorError,
    ToolNotFoundError,
    ToolPrecheckPassed,
)
from agentos.application.usage_ledger import save_usage_metrics
from agentos.capability.attachment_catalog import DEFAULT_CATALOG
from agentos.domain.authorization_snapshot import AuthorizationContext
from agentos.domain.errors import (
    ConflictError,
    ContextCompressionError,
    DeadlineExceededError,
    ExecutionLeaseLostError,
    ExternalDependencyError,
    ForbiddenError,
    InvalidArgumentError,
    NotFoundError,
    PolicyViolationError,
)
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.execution import ExecutionStatus
from agentos.domain.hooks import SessionHooksConfig, parse_session_hooks
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import (
    DeltaKind,
    ImagePart,
    LoopConfig,
    MessageRole,
    ModelMessage,
    ModelResponse,
    ToolCall,
    ToolResult,
)
from agentos.domain.model_history import ToolLoopDiagnostics, estimate_image_tokens, estimate_tokens
from agentos.domain.operation import Operation, OperationStatus
from agentos.domain.ports_settings import SettingsSnapshot
from agentos.domain.run import AgentRun, AgentStep, RunStatus
from agentos.domain.runtime_policy import parse_runtime_policy
from agentos.domain.skill import Skill, SkillStatus
from agentos.domain.tool import Tool
from agentos.domain.tool_authorization import SYSTEM_CODE
from agentos.domain.usage import UsageCategory, UsageRecord
from agentos.prompts import load_base_agent_prompt
from agentos.runtime.context import AgentContext
from agentos.runtime.hook_evaluator import (
    apply_after_tool,
    evaluate_before_finish,
    evaluate_before_tool,
)
from agentos.runtime.loop import AgentLoop
from agentos.runtime.skill_loader import (
    SKILL_GREP_RESOURCES_NAME,
    SKILL_LOAD_NAME,
    SKILL_READ_RESOURCE_NAME,
    run_skill_grep_resources,
    run_skill_load,
    run_skill_read_resource,
)
from agentos.runtime.skill_search import (
    SKILL_SEARCH_NAME,
    format_skill_results,
    search_skills,
    skill_search_definition,
)
from agentos.runtime.subagent_tools import (
    AGENT_CANCEL_NAME,
    AGENT_DELEGATE_NAME,
    AGENT_SEND_MESSAGE_NAME,
    AGENT_SPAWN_NAME,
    AGENT_WAIT_NAME,
    SUBAGENT_TOOL_NAMES,
    format_delegation_result,
    format_wait_results,
    subagent_tool_definitions,
)
from agentos.runtime.tool_search import (
    TOOL_INVOKE_NAME,
    TOOL_SEARCH_NAME,
    estimate_tools_tokens,
    fit_within_budget,
    format_results,
    invoke_definition,
    search_definition,
    unwrap_tool_invoke,
)

if TYPE_CHECKING:
    from agentos.application.authorization_cache import AuthorizationSnapshotCache
    from agentos.application.context_engine import ContextEngine as AppContextEngine
    from agentos.application.ports.token_stream import StreamEvent, TokenStreamPublisher
    from agentos.domain.ports import EventStore, UnitOfWork
    from agentos.domain.ports_settings import SettingsResolver, SettingsSnapshot
    from agentos.runtime.model_gateway import ModelGateway

LOGGER = logging.getLogger(__name__)

_T = TypeVar("_T")


def _catalog_image_mime(extension: str) -> str | None:
    """扩展名若在 Catalog 中登记为图片，返回其 MIME；否则返回 None。

    图片扩展名是平台能力（Catalog），不是租户可改的配置：租户只能决定是否启用
    原生图片通道（native_images_enabled），不能改变「哪些扩展名是图片」。
    """
    if DEFAULT_CATALOG.is_image(extension):
        return DEFAULT_CATALOG.mime_for(extension)
    return None


def _metadata_request_id(metadata: dict[str, Any]) -> str | None:
    """从模型响应 metadata 中取出 New API 请求 ID；缺失或非字符串时返回 None。"""
    value = metadata.get("request_id")
    return value if isinstance(value, str) and value else None


def _context_policy_from_output(output: str) -> str | None:
    """从工具输出 JSON 顶层读取上下文策略（normal / ephemeral）。

    策略由工具自己的结果声明，而不是按工具名硬编码：新增临时工具时无需
    修改 AgentLoop 或 ContextEngine。
    """
    text = output.strip()
    if not text.startswith("{"):
        return None
    try:
        parsed = json.loads(text)
    except (TypeError, ValueError):
        return None
    if not isinstance(parsed, dict):
        return None
    policy = parsed.get("context_policy")
    return policy if policy in {"normal", "ephemeral"} else None


def _with_attachment_note(
    messages: tuple[ModelMessage, ...], note: str
) -> tuple[ModelMessage, ...]:
    """把附件清单插在最后一条用户消息之后；没有用户消息时追加到末尾。

    清单必须插在用户消息旁而不是整段对话末尾：后续轮次的末尾是工具结果，
    系统消息夹在工具结果之后既是非自然时序，也会被部分兼容网关拒收。
    """
    note_message = ModelMessage(role=MessageRole.SYSTEM, content=note)
    for index in range(len(messages) - 1, -1, -1):
        if messages[index].role == MessageRole.USER:
            return messages[: index + 1] + (note_message,) + messages[index + 1 :]
    return messages + (note_message,)


class _EmptyContextRetriever:
    """没有正式检索适配器时的安全降级实现。"""

    async def retrieve(
        self,
        *,
        query: str,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
        top_k: int,
    ) -> list[AgentEvent]:
        return []


class _DetachedEventStore:
    """脱离数据库事务的占位事件存储。

    用于构造仅执行事务外摘要 LLM 调用与内存上下文组装的 ContextEngine，
    确保摘要阶段不持有任何 PostgreSQL 连接；若被误用于读写数据库则立刻显式报错。
    """

    async def load_session_events(self, session_id: uuid.UUID, tenant_id: str) -> list[AgentEvent]:
        _ = session_id, tenant_id
        raise RuntimeError("事务外上下文引擎不允许读取数据库事件，请先在短事务中加载事件快照")

    async def append(self, event: AgentEvent) -> AgentEvent:
        _ = event
        raise RuntimeError("事务外上下文引擎不允许写入数据库事件，请通过短写事务持久化草稿")


class PersistentLoopResult:
    """PersistentAgentLoop 的 Task 执行结果。"""

    def __init__(
        self,
        *,
        final_output: str,
        steps_executed: int,
        finish_reason: str,
        error_message: str | None = None,
    ) -> None:
        self.final_output = final_output
        self.steps_executed = steps_executed
        self.finish_reason = finish_reason
        self.error_message = error_message


@dataclass(frozen=True, slots=True)
class PersistentLoopRequest:
    """一次持久化 Agent Loop 执行所需的可信运行上下文。"""

    task_id: uuid.UUID
    tenant_id: str
    session_id: uuid.UUID
    input_message: str
    cancel_event: asyncio.Event
    # 事务外长时等待（模型推理、工具执行）期间的执行权校验。持久化事务
    # 内部的 fencing 行锁是权威校验，这里只负责在长等待返回后及时发现
    # 失去执行权，避免带着失效租约继续调用模型产生无谓开销。
    lease_check: Callable[[], Awaitable[None]] | None = None
    lease_worker_id: str | None = None
    fencing_token: int | None = None
    attachments: list[InlineAttachment] | None = None


class _LoopCancelled(Exception):
    """cancel_event 在外部调用完成前触发，阻止后续持久化。"""


# settings 缺省时的兜底快照：审批策略 none / 超时 900，与 SettingsSnapshot
# 的字段默认一致。未注入 settings（旧装配、单测）时审批闸等于关闭。
_DEFAULT_SETTINGS = SettingsSnapshot(
    max_bytes=0,
    allowed_extensions=frozenset(),
    native_images_enabled=False,
)

# Skill 元能力名集合：_execute_one_tool 按它分流到 _run_skill_tool。
# 这些调用只读知识内容、不产生外部副作用，不经执行器与审批闸。
_SKILL_TOOL_NAMES = frozenset(
    {SKILL_SEARCH_NAME, SKILL_LOAD_NAME, SKILL_READ_RESOURCE_NAME, SKILL_GREP_RESOURCES_NAME}
)


class _ApprovalRequested(Exception):
    """本批工具调用中出现了需要人工审批的挂起，Loop 应收敛为等待审批。

    携带首个挂起调用的审批信息与 Operation 状态：混合批次中兄弟调用已
    由 gather(return_exceptions) 正常落账，这里只负责把「等审批」信号
    传给 _run_task，由 handler 统一翻转 Task/Session 状态。
    """

    def __init__(
        self,
        *,
        approval_id: str,
        tool_call_id: str,
        tool_name: str,
        operation_id: str,
        final_op: object,
        discovered: list[str],
    ) -> None:
        super().__init__(f"工具 {tool_name} 等待人工审批（{approval_id}）")
        self.approval_id = approval_id
        self.tool_call_id = tool_call_id
        self.tool_name = tool_name
        self.operation_id = operation_id
        self.final_op = final_op
        self.discovered = discovered


class _ExecutionPending(Exception):
    """本批工具调用中出现了已提交 durable Execution 的挂起，Loop 应收敛为等待执行。

    混合批次中 inline 兄弟调用已正常落账（TOOL_RESULT/TOOL_ERROR 事件已写）；
    durable 调用的 Execution 已提交（QUEUED/RUNNING），Execution Worker 完成后
    由 Completion Handler 恢复任务。与审批挂起互斥：闸序上审批先于提交，
    挂起批次内不会再产生新审批单。
    """

    def __init__(self, *, execution_id: str, tool_call_id: str, tool_name: str) -> None:
        super().__init__(f"工具 {tool_name} 已提交 Execution（{execution_id}），等待执行完成")
        self.execution_id = execution_id
        self.tool_call_id = tool_call_id
        self.tool_name = tool_name


class _SubAgentPending(Exception):
    """本批工具调用中出现了需要等待后台 Sub-Agent 完成的挂起信号。"""

    def __init__(
        self, *, delegation_id: str, child_task_id: str, tool_call_id: str, tool_name: str
    ) -> None:
        super().__init__(f"Sub-Agent {tool_name}（{child_task_id}）正在后台执行，等待完成")
        self.delegation_id = delegation_id
        self.child_task_id = child_task_id
        self.tool_call_id = tool_call_id
        self.tool_name = tool_name


class PersistentAgentLoop(AgentLoop[PersistentLoopRequest, PersistentLoopResult]):
    """把 AgentLoop 执行逻辑与 UnitOfWork 持久化串联起来的 Runner。

    执行流程（每轮）：
    1. 从 EventStore 重建 AgentContext（Context Engine）
    2. 创建 AgentRun / AgentStep 并写入 DB
    3. 调用 ModelGateway 推理
    4. 若有工具调用：写 Operation PENDING → 执行工具 → 更新 Operation 终态
    5. 写入 STEP_COMPLETED / MODEL_RESPONSE / TOOL_RESULT 事件
    6. 写入 UsageRecord
    7. 检查 cancel_event，决定是否继续下一轮
    """

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        model_gateway: ModelGateway,
        tool_executor: ToolExecutor,
        worker_id: str,
        *,
        context_defaults: LoopConfig | None = None,
        token_stream_publisher: TokenStreamPublisher | None = None,
        settings_resolver: SettingsResolver | None = None,
        default_settings: SettingsSnapshot | None = None,
        authorization_cache: AuthorizationSnapshotCache | None = None,
        context_engine_factory: Callable[[EventStore], AppContextEngine] | None = None,
        skill_content_store: Any | None = None,
        skill_searcher: Any | None = None,
        execution_client: ExecutionClient | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._model_gateway = model_gateway
        self._tool_executor = tool_executor
        self._worker_id = worker_id
        # 进程内授权缓存：注入过滤优先走它，未命中回退查库（与执行期同一策略）。
        self._authorization_cache = authorization_cache
        self._context_defaults = context_defaults or LoopConfig()
        self._token_stream_publisher = token_stream_publisher
        self._settings_resolver = settings_resolver
        self._default_settings = default_settings
        self._platform_instructions = load_base_agent_prompt()
        self._context_engine_factory = context_engine_factory
        # Skill 内容读取（infrastructure.skills.DbSkillContentStore）；未注入时
        # Skill 元能力不可用——Session 配了 skill_names 也只会得到明确报错，
        # 而不是退化为查库读正文（保持依赖注入边界，测试可替换）。
        self._skill_content_store = skill_content_store
        # Skill 检索 ES 层（infrastructure.elasticsearch.ElasticsearchSkillSearcher）；
        # 未装配时 skills.search 回落内存关键词匹配——检索是加速层不是事实源。
        self._skill_searcher = skill_searcher
        # ExecutionClient（durable 工具的持久化执行入口）；未注入时 durable
        # 工具按既有内联路径执行（部署未升级 Execution Runtime 的兼容行为）。
        self._execution_client = execution_client

    async def _stream_response(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        task_id: uuid.UUID,
        run_id: uuid.UUID,
        step_index: int,
        messages: list[Any],
        tools: list[Any],
        model_config: dict[str, Any],
        loop_config: LoopConfig,
        cancel_event: asyncio.Event,
    ) -> ModelResponse:
        """流式推理并把瞬时 delta 推送到 Redis；失败时发 delta_reset 帧。

        返回值仍是完整 ModelResponse，由调用方经 `_persist_step` 写入
        EventStore；delta 只是尽力而为的旁路，不落库、不可重放。
        """
        publisher = self._token_stream_publisher
        if publisher is None:
            return await self._await_with_cancel(
                self._model_gateway.stream_complete_response(
                    messages=messages,
                    tools=tools,
                    model_config=model_config,
                    loop_config=loop_config,
                    timeout_seconds=120.0,
                ),
                cancel_event,
            )

        stream_id = uuid.uuid4().hex
        sequence = 0

        async def publish_frame(
            event: StreamEvent,
            *,
            kind: DeltaKind = "content",
            text: str = "",
            delta_sequence: int = 0,
        ) -> None:
            await publisher.publish(
                {
                    "event": event,
                    "tenant_id": tenant_id,
                    "session_id": str(session_id),
                    "task_id": str(task_id),
                    "run_id": str(run_id),
                    "step_index": step_index,
                    "stream_id": stream_id,
                    "delta_sequence": delta_sequence,
                    "kind": kind,
                    "text": text,
                }
            )

        async def on_delta(kind: DeltaKind, text: str) -> None:
            nonlocal sequence
            sequence += 1
            await publish_frame("delta", kind=kind, text=text, delta_sequence=sequence)

        await publish_frame("stream_start")
        try:
            response = await self._await_with_cancel(
                self._model_gateway.stream_complete_response(
                    messages=messages,
                    tools=tools,
                    model_config=model_config,
                    loop_config=loop_config,
                    timeout_seconds=120.0,
                    on_delta=on_delta,
                ),
                cancel_event,
            )
        except (DeadlineExceededError, ExternalDependencyError):
            # 让客户端丢弃半截缓冲；真正的最终答案仍由非流式回退经
            # MODEL_RESPONSE 事件交付。
            await publish_frame("delta_reset", delta_sequence=sequence)
            raise
        await publish_frame("stream_end", delta_sequence=sequence)
        return response

    async def _await_with_cancel(
        self,
        awaitable: Awaitable[_T],
        cancel_event: asyncio.Event,
    ) -> _T:
        """等待外部协程；取消信号到达时取消底层调用并停止 Loop。"""
        operation = asyncio.ensure_future(awaitable)
        cancellation = asyncio.create_task(cancel_event.wait())
        try:
            done, _ = await asyncio.wait(
                (operation, cancellation),
                return_when=asyncio.FIRST_COMPLETED,
            )
            if cancellation in done and cancel_event.is_set():
                if not operation.done():
                    operation.cancel()
                try:
                    await operation
                except BaseException:
                    pass
                raise _LoopCancelled
            return await operation
        finally:
            if not cancellation.done():
                cancellation.cancel()
            try:
                await cancellation
            except asyncio.CancelledError:
                pass

    async def run(self, request: PersistentLoopRequest) -> PersistentLoopResult:
        """执行一次持久化 Agent 生命周期。"""
        return await self._run_task(
            task_id=request.task_id,
            tenant_id=request.tenant_id,
            session_id=request.session_id,
            input_message=request.input_message,
            cancel_event=request.cancel_event,
            lease_check=request.lease_check,
            lease_worker_id=request.lease_worker_id,
            fencing_token=request.fencing_token,
            attachments=request.attachments,
        )

    async def _run_task(
        self,
        *,
        task_id: uuid.UUID,
        tenant_id: str,
        session_id: uuid.UUID,
        input_message: str,
        cancel_event: asyncio.Event,
        lease_check: Callable[[], Awaitable[None]] | None = None,
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
        attachments: list[InlineAttachment] | None = None,
    ) -> PersistentLoopResult:
        """执行一个完整 Task 的 Agent Loop，返回执行结果。

        这个方法是一次 Agent 运行的总编排入口，整体流程固定为：

        1. 读取 Session 的 Agent 配置、运行限制和工具范围；
        2. 创建 ``AgentRun``，准备本次任务的附件上下文；
        3. 循环执行「重建上下文 → 调用模型 → 持久化模型响应 → 执行工具」；
        4. 模型不再请求工具、任务被取消、Lease 失效、模型失败或达到最大步数时，
           结束循环；
        5. 在 ``finally`` 中把 ``AgentRun`` 写成 COMPLETED、CANCELLED 或 FAILED。

        每一轮模型调用前都会从 EventStore 重建上下文，而不是继续依赖上一轮
        的内存消息列表。这样 Worker 崩溃、Lease 接管或任务恢复后，新执行者仍可
        根据已经持久化的事件继续运行。

        执行权校验分两层，职责不重叠：

        - **持久化事务内**：每个写路径（Run/Step/Operation/Event/Task 状态）
          都在同一个事务里 ``lock_task_lease`` 做 fencing 行锁校验，失去
          执行权的 Worker 无法提交任何业务写入。这是权威判定。
        - **事务外长时等待后**：``lease_check`` 只在模型推理、工具执行这类
          可能长时间等待的操作返回后触发，让失效 Worker 尽快停止而无谓的
          模型调用。续租失败（RenewLoop）同样会置位 cancel_event 达到一致
          效果。它是可选的，以便保留不使用 Worker lease 的纯运行时测试入口。

        ``attachments`` 是随任务消息内联传入的附件，只在本次执行的内存中存在；
        工具按 ID 读取字节，任务结束即释放，不落库不落盘。

        """
        if lease_check is not None:
            await lease_check()
        LOGGER.info(
            "PersistentAgentLoop 开始执行 Task",
            extra={"task_id": str(task_id), "tenant_id": tenant_id},
        )

        # 解析本租户的附件设置（租户覆盖 → 全局默认 → Catalog 默认）。
        # 解析失败不阻断执行：回落到 Catalog 全集 + 关闭原生图片，逻辑保持安全失败。
        settings = await self._resolve_settings(tenant_id)

        # 1. 加载 Session 中保存的通用 Agent 配置、Hooks 与 Sub-Agent 层级元数据
        agent_config, session_user_id, loop_config, subagent_meta = await self._load_agent_config(
            session_id=session_id, tenant_id=tenant_id
        )
        session_hooks = parse_session_hooks(agent_config.get("hooks"))
        raw_depth = subagent_meta.get("spawn_depth", 0)
        spawn_depth = (
            int(raw_depth) if isinstance(raw_depth, int) and not isinstance(raw_depth, bool) else 0
        )
        raw_root_task = subagent_meta.get("root_task_id")
        root_task_uuid = uuid.UUID(str(raw_root_task)) if raw_root_task else task_id
        raw_root_session = subagent_meta.get("root_session_id")
        root_session_uuid = uuid.UUID(str(raw_root_session)) if raw_root_session else session_id
        # 本次会话允许的工具范围。执行边界用它复核「模型没看到 ≠ 不能执行」：
        # 注入过滤挡不住模型幻觉、提示注入或 Recovery 重放的历史 tool_call。
        session_tool_names = frozenset(
            name for name in agent_config.get("tool_names") or [] if isinstance(name, str)
        )
        # 本次会话可发现的 Skill 范围：skills.search 候选集与 skills.load 的
        # 范围校验共用。未配置时为 None——Skill 元能力整体不可用（明确拒绝
        # 而不是静默扩到全租户）。
        session_skill_names = (
            frozenset(
                name for name in agent_config.get("skill_names") or [] if isinstance(name, str)
            )
            or None
        )
        # Session 写入时锚定的版本（name → version）：skills.load /
        # skills.read_resource 按它精确加载，管理员上传新版本不影响本会话。
        # 旧会话 config 无 skills 字段时为 None，按名称取最新 ACTIVE（兼容）。
        session_skill_versions: dict[str, str] | None = None
        raw_anchors = agent_config.get("skills")
        if isinstance(raw_anchors, list):
            versions = {
                item["name"]: str(item["version"])
                for item in raw_anchors
                if isinstance(item, dict)
                and isinstance(item.get("name"), str)
                and isinstance(item.get("version"), str)
            }
            session_skill_versions = versions or None

        # Run 级授权上下文：Run 开始时从进程缓存构造一次，Run 内全部工具调用
        # 与 tools.search 复用。执行闸每次调用按快照版本 + TTL 判新鲜度，过期
        # 自行重建（见 AuthorizedToolExecutor._fresh_context），这里只负责首次
        # 构造；缓存未加载该租户（进程刚启动）时为 None，执行闸会回库兜底。
        authorization_context = (
            self._authorization_cache.build_context(tenant_id, session_user_id)
            if self._authorization_cache is not None and session_user_id
            else None
        )

        # 2. 创建（或复用）AgentRun；复用时步骤序号要从已持久化的最大值继续，
        # 否则恢复轮会与挂起前已写入的 (run_id, step_index) 撞唯一约束。
        run = await self._create_run(
            tenant_id=tenant_id,
            agent_id="generic-agent",
            task_id=task_id,
            session_id=session_id,
            lease_worker_id=lease_worker_id,
            fencing_token=fencing_token,
        )
        steps_executed = 0
        if run.metadata.get("resumed"):
            existing_steps = await self._count_run_steps(run_id=run.id, tenant_id=tenant_id)
            if existing_steps:
                steps_executed = existing_steps
                LOGGER.info(
                    "恢复续跑：步骤序号从已持久化的最大值继续",
                    extra={
                        "task_id": str(task_id),
                        "run_id": str(run.id),
                        "steps_executed": steps_executed,
                    },
                )
        final_output = ""
        finish_reason = "stop"
        error_message: str | None = None
        execution_error: BaseException | None = None
        tool_diagnostics = ToolLoopDiagnostics()
        repeat_detected = False
        # 生命周期 Hook 状态：记录本 Task 已成功执行的工具集合与验收打回次数、临时纠偏提示。
        succeeded_tools: set[str] = set()
        finish_gate_retries = 0
        runtime_nudges: list[str] = []
        # 本轮是否因等待人工审批而挂起：决定 AgentRun 的收尾状态。
        approval_requested = False
        # 检索命中的工具名。初始为 None：只有真的触发预算截断时才从事件流重建，
        # 未超预算的会话不为这个特性多付一次历史读取。
        discovered_tools: set[str] | None = None

        # 原生图片通道：首轮把图片附件随用户消息发给模型；若模型以「请求形态错」
        # 拒绝（4xx），去掉图片重试一次，并把原因回喂模型，让它改用 document 工具。
        # 是否启用原生图片、哪些扩展名算图片，都以本租户解析后的设置为准。
        image_attachments = self._image_attachments(attachments, settings)
        native_images: tuple[ImagePart, ...] = ()
        if settings.native_images_enabled and image_attachments:
            # 同一张图片在一轮任务里只需要让模型「看」一次：仅在首个推理轮次附带，
            # 之后的轮次图片已存在于事件流，重复发送只会浪费上下文与费用。
            native_images = tuple(
                ImagePart(
                    mime_type=_catalog_image_mime(a.extension) or "application/octet-stream",
                    content=a.content,
                )
                for a in image_attachments
            )
        images_stripped = False

        # 附件清单每轮都要注入：上下文每轮从事件流重建，而清单本身不落库，
        # 只在首轮注入会让模型在第一次工具调用后丢掉其余附件的 ID。
        attachment_note = self._attachment_note(attachments, settings)
        # 任务内增量事件缓存：首步加载一次后，后续步骤仅按 after_sequence 增量拉取新事件，
        # 避免长会话在多步循环里产生 O(步数 × 事件总数) 的数据库读放大。
        session_events_cache: list[AgentEvent] = []

        try:
            # 3. Agent 主循环：每一轮都从持久化事件重建上下文。
            #
            # 一轮的完整生命周期是：
            #   加载固定前缀的工具定义（计入本轮 Token 预算）
            #     → 重建上下文（含全口径预算校验与事务外压缩）
            #     → 恢复上次未完成的工具调用（如有）
            #     → 调用模型
            #     → 持久化 MODEL_RESPONSE / AgentStep / Usage
            #     → 执行模型请求的工具
            #     → 回到下一轮
            #
            # 工具错误会被记录为 TOOL_ERROR，并在下一轮作为 tool 消息反馈给模型；
            # 数据库失败、Lease 失效、取消和模型调用失败则会终止本次 Loop。
            while steps_executed < loop_config.max_steps:
                if cancel_event.is_set():
                    finish_reason = "cancelled"
                    break

                # 先加载本次通用 Agent 配置允许的工具 schema，再重建上下文：
                # 1) 每轮按当前授权状态重新过滤（闸门 2），撤销后下一轮即失效；
                # 2) stable_prefix=True 保证超预算时顶层工具数组固定为
                #    [预算内核心工具..., tools.search, tools.invoke]，后续检索到的扩展工具
                #    经 tools.invoke 调用，不改写顶层 tools 数组从而保护大模型 Prefix Cache；
                # 3) 提前得到完整 tools 列表，把工具 Schema 与首轮图片 Token 纳入上下文总账。
                tools, _truncated = await self._load_tool_definitions(
                    tenant_id=tenant_id,
                    user_id=session_user_id,
                    tool_names=list(agent_config.get("tool_names", [])),
                    discovered=discovered_tools or (),
                    budget_bytes=loop_config.tool_injection_budget_bytes,
                    stable_prefix=True,
                )
                injected_tool_names = frozenset(
                    d.name for d in tools if d.name not in {TOOL_SEARCH_NAME, TOOL_INVOKE_NAME}
                )

                # Skill 元能力注入：Session 配置了 skill_names 时追加只读元工具，
                # 固定排在业务工具之后，同样计入最终上下文 Token 总账。
                skill_definitions = await self._load_skill_definitions(
                    tenant_id=tenant_id, session_skill_names=session_skill_names
                )
                if skill_definitions:
                    tools = tools + skill_definitions

                # Sub-Agent 元能力注入：仅在未达到 max_spawn_depth 上限且大于 0 时固定注入，
                # 到达递归深度上限时物理剥离派生工具，杜绝无限套娃。
                if loop_config.max_spawn_depth > 0 and spawn_depth < loop_config.max_spawn_depth:
                    tools = tools + subagent_tool_definitions()

                tools_tokens = estimate_tools_tokens(tools)
                images_tokens = (
                    sum(
                        estimate_image_tokens(img.content, mime_type=img.mime_type)
                        for img in native_images
                    )
                    if native_images and not images_stripped and steps_executed == 0
                    else 0
                )

                # 从 EventStore 增量重建上下文（含工具 Schema 与图片 Token 总账）
                ctx = await self._rebuild_context(
                    run_id=run.id,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    instructions=str(agent_config.get("instructions", "")),
                    loop_config=loop_config,
                    input_message=input_message,
                    task_id=task_id,
                    attachment_note=attachment_note,
                    tools_tokens=tools_tokens,
                    images_tokens=images_tokens,
                    event_cache=session_events_cache,
                )
                for cached_ev in session_events_cache:
                    if (
                        cached_ev.task_id == task_id
                        and cached_ev.event_type == EventType.TOOL_RESULT
                    ):
                        done_tool = cached_ev.payload.get("tool_name")
                        if isinstance(done_tool, str) and done_tool:
                            succeeded_tools.add(done_tool)

                # 如果上一轮已经把 assistant 的 tool_calls 写入事件，但 Worker 在
                # 写 TOOL_RESULT 前崩溃，ContextEngine 会把这些调用标成 pending。
                # 必须先补执行并持久化工具结果，再向模型发下一次请求；否则模型会
                # 收到不完整的 assistant/tool 消息配对。
                if ctx.pending_tool_calls:
                    try:
                        newly_discovered = await self._execute_tools(
                            run_id=run.id,
                            session_id=session_id,
                            tenant_id=tenant_id,
                            task_id=task_id,
                            agent_id=run.agent_id,
                            step_index=steps_executed,
                            tool_calls=list(ctx.pending_tool_calls),
                            loop_config=loop_config,
                            cancel_event=cancel_event,
                            # pending_tool_calls 已由 ContextEngine 按最后一条
                            # MODEL_RESPONSE 过滤为未落账调用；这里不能再拿全局
                            # 历史 call ID 过滤，否则重复 ID 会让恢复分支无进展。
                            completed_tool_call_ids=None,
                            lease_worker_id=lease_worker_id,
                            fencing_token=fencing_token,
                            attachments=attachments,
                            user_id=session_user_id,
                            session_tool_names=session_tool_names,
                            session_skill_names=session_skill_names,
                            session_skill_versions=session_skill_versions,
                            injected_tool_names=injected_tool_names,
                            authorization_context=authorization_context,
                            # 恢复路径同样要带本次租户设置：漏传会让审批策略
                            # 回落 none，被拒绝/超时的调用在重投后被直接放行。
                            settings=settings,
                            agent_config=agent_config,
                            spawn_depth=spawn_depth,
                            root_task_id=root_task_uuid,
                            root_session_id=root_session_uuid,
                            session_hooks=session_hooks,
                            succeeded_tools=succeeded_tools,
                        )
                    except _ApprovalRequested as pending:
                        # 恢复路径再次命中需审批的调用（批次里还有未批准的）：
                        # 已批准的兄弟调用刚补执行完，剩余的继续等审批。
                        finish_reason = "waiting_approval"
                        approval_requested = True
                        LOGGER.info(
                            "恢复执行中仍有调用等待人工审批，任务继续挂起",
                            extra={
                                "task_id": str(task_id),
                                "approval_id": pending.approval_id,
                                "tool_name": pending.tool_name,
                            },
                        )
                        break
                    except (_ExecutionPending, _SubAgentPending) as pending:
                        # 恢复路径命中 durable 调用或 Sub-Agent 仍在后台执行：
                        # 已完成的兄弟调用刚补完，剩余的继续等后台完成。
                        finish_reason = "waiting_execution"
                        LOGGER.info(
                            "恢复执行中仍有调用等待后台完成，任务继续挂起",
                            extra={
                                "task_id": str(task_id),
                                "tool_name": pending.tool_name,
                            },
                        )
                        break
                    if discovered_tools is None:
                        discovered_tools = set(newly_discovered)
                    else:
                        discovered_tools.update(newly_discovered)
                    # 工具恢复不是一次新的模型推理，不消耗 max_steps；补完后回到
                    # 循环顶部，重新从最新事件构建完整上下文。
                    continue

                # 推理
                model_config_value = dict(agent_config["model_config"])
                # 单步输出上限：LoopConfig.max_tokens_per_step 是权威值，只有
                # model_config 显式写了 max_tokens 时才以用户值为准（历史兼容）。
                # 不写进 Session 配置，避免把运行策略悄悄持久化成模型参数。
                model_config_value.setdefault("max_tokens", loop_config.max_tokens_per_step)
                inference_messages = list(ctx.message_list)
                # 注入临时运行时纠偏提示（死循环提醒 / before_finish 验收打回意见），
                # 仅在当步生效，不污染长期对话历史。
                if runtime_nudges:
                    for nudge in runtime_nudges:
                        inference_messages.append(
                            ModelMessage(role=MessageRole.SYSTEM, content=nudge)
                        )
                    runtime_nudges.clear()
                # 原生图片只在本次任务的首次推理轮次附带：图片已在首轮进入事件流，
                # 后续轮次重复发送只会重复计费并挤占上下文。
                if native_images and not images_stripped and steps_executed == 0:
                    inference_messages = self._attach_native_images(
                        inference_messages, native_images
                    )
                effective_model_config = dict(agent_config["model_config"])
                try:
                    response, effective_model_config = await self._inference_with_fallback(
                        messages=inference_messages,
                        tools=tools,
                        model_config=model_config_value,
                        loop_config=loop_config,
                        cancel_event=cancel_event,
                        tenant_id=tenant_id,
                        session_id=session_id,
                        task_id=task_id,
                        run_id=run.id,
                        step_index=steps_executed,
                        allow_request_shape_bubble=bool(native_images and not images_stripped),
                    )
                except _LoopCancelled:
                    finish_reason = "cancelled"
                    break
                except DeadlineExceededError:
                    error_message = "模型推理超时"
                    finish_reason = "error"
                    LOGGER.warning("模型推理超时", extra={"task_id": str(task_id)})
                    break
                except ExternalDependencyError as infer_exc:
                    # 原生图片被模型以「请求形态错」（4xx）拒绝：去掉图片重试一次，
                    # 并把「图片已移除」反馈给对方，让它自行决定如何继续或提出。
                    if (
                        native_images
                        and not images_stripped
                        and self._is_request_shape_error(infer_exc)
                    ):
                        images_stripped = True
                        LOGGER.warning(
                            "原生图片被模型拒绝，去掉附件重试",
                            extra={
                                "task_id": str(task_id),
                                "status_code": infer_exc.status_code,
                            },
                        )
                        retry_messages = inference_messages + [
                            ModelMessage(
                                role=MessageRole.SYSTEM,
                                content=self._image_rejected_note(
                                    [a.display_name for a in image_attachments]
                                ),
                            )
                        ]
                        try:
                            response, effective_model_config = await self._inference_with_fallback(
                                messages=retry_messages,
                                tools=tools,
                                model_config=model_config_value,
                                loop_config=loop_config,
                                cancel_event=cancel_event,
                                tenant_id=tenant_id,
                                session_id=session_id,
                                task_id=task_id,
                                run_id=run.id,
                                step_index=steps_executed,
                                allow_request_shape_bubble=False,
                            )
                        except _LoopCancelled:
                            finish_reason = "cancelled"
                            break
                        except DeadlineExceededError:
                            error_message = "模型推理超时"
                            finish_reason = "error"
                            LOGGER.warning("模型推理超时", extra={"task_id": str(task_id)})
                            break
                        except ExternalDependencyError:
                            error_message = "模型服务不可用"
                            finish_reason = "error"
                            break
                    else:
                        error_message = "模型服务不可用"
                        finish_reason = "error"
                        break

                steps_executed += 1

                if cancel_event.is_set():
                    finish_reason = "cancelled"
                    break

                # 写入 MODEL_RESPONSE 事件和本轮 Step（记录实际完成推理的模型标识）
                await self._persist_step(
                    run_id=run.id,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    task_id=task_id,
                    step_index=steps_executed - 1,
                    response=response,
                    model_config=effective_model_config,
                    agent_id=run.agent_id,
                    lease_worker_id=lease_worker_id,
                    fencing_token=fencing_token,
                )

                if response.content:
                    final_output = response.content

                if response.has_tool_calls:
                    repeat_count = tool_diagnostics.observe(response)
                    if repeat_count >= loop_config.repeat_tool_call_threshold:
                        repeat_detected = True
                        breaker_at = (
                            loop_config.repeat_tool_call_threshold
                            + loop_config.repeat_tool_call_breaker_offset
                        )
                        if repeat_count >= breaker_at:
                            finish_reason = "repeat_tool_call_breaker"
                            error_message = (
                                f"连续 {repeat_count} 步发出完全相同的工具调用，"
                                "已触发死循环硬熔断（请调整参数或提示词后重试）"
                            )
                            LOGGER.error(
                                "触发死循环硬熔断，强制终止任务",
                                extra={
                                    "task_id": str(task_id),
                                    "repeat_count": repeat_count,
                                    "breaker_at": breaker_at,
                                },
                            )
                            break
                        LOGGER.warning(
                            "检测到重复工具调用，已注入纠偏提示",
                            extra={
                                "task_id": str(task_id),
                                "repeat_count": repeat_count,
                                "breaker_at": breaker_at,
                                "tool_calls": [
                                    {
                                        "id": call.id,
                                        "tool_name": call.tool_name,
                                        "arguments": call.args,
                                    }
                                    for call in response.tool_calls
                                ],
                            },
                        )
                        runtime_nudges.append(
                            f"系统纠偏提醒：你已连续 {repeat_count} 次以完全相同的参数调用"
                            "相同工具。请不要重复完全一致的调用，请更换查询条件/工具，"
                            "或直接基于已掌握的事实完成作答；"
                            f"若连续达到 {breaker_at} 次将触发熔断终止。"
                        )

                # 模型响应已持久化后：没有 tool_calls 代表 Agent 准备提交最终答案；
                # 若配置了 before_finish 确定性验收门禁，必须通过门禁才能结束任务。
                if not response.has_tool_calls:
                    if session_hooks.before_finish is not None:
                        gate = session_hooks.before_finish
                        gate_decision = evaluate_before_finish(
                            gate,
                            final_output=response.content,
                            succeeded_tools=succeeded_tools,
                        )
                        if not gate_decision.allowed:
                            if finish_gate_retries < gate.max_retries:
                                finish_gate_retries += 1
                                LOGGER.info(
                                    "before_finish 验收门禁未通过，打回模型修正",
                                    extra={
                                        "task_id": str(task_id),
                                        "retry": finish_gate_retries,
                                        "max_retries": gate.max_retries,
                                        "reason": gate_decision.reason,
                                    },
                                )
                                runtime_nudges.append(
                                    f"输出验收未通过（第 {finish_gate_retries}/{gate.max_retries}"
                                    f" 次修正机会）：{gate_decision.reason}。"
                                    "请严格补齐或修正后重新给出最终答复。"
                                )
                                continue
                            if gate.on_exhausted == "allow":
                                LOGGER.warning(
                                    "before_finish 重试耗尽，按 on_exhausted=allow 策略放行",
                                    extra={"task_id": str(task_id), "reason": gate_decision.reason},
                                )
                            else:
                                finish_reason = "hook_rejected"
                                error_message = f"输出验收门禁未通过：{gate_decision.reason}"
                                LOGGER.warning(
                                    "before_finish 重试耗尽，按 fail 策略拒绝交付",
                                    extra={"task_id": str(task_id), "reason": gate_decision.reason},
                                )
                                break
                    finish_reason = "stop"
                    break

                if cancel_event.is_set():
                    finish_reason = "cancelled"
                    break

                # 工具调用属于当前模型 Step 的后半段。_execute_tools 会先写
                # Operation.PENDING，再做执行前授权/策略复核，最后写 SUCCESS、FAILED
                # 或 UNKNOWN 以及 TOOL_RESULT/TOOL_ERROR 事件。执行完成后 while
                # 继续下一轮，由模型决定重试、换工具还是直接回答用户。
                try:
                    newly_discovered = await self._execute_tools(
                        run_id=run.id,
                        session_id=session_id,
                        tenant_id=tenant_id,
                        task_id=task_id,
                        agent_id=run.agent_id,
                        step_index=steps_executed - 1,
                        tool_calls=list(response.tool_calls),
                        # 新响应的 call 不应被更早轮次的同名 ID 抑制；
                        # 历史结果只用于 Recovery 的 pending_tool_calls 过滤。
                        completed_tool_call_ids=None,
                        loop_config=loop_config,
                        cancel_event=cancel_event,
                        lease_worker_id=lease_worker_id,
                        fencing_token=fencing_token,
                        attachments=attachments,
                        user_id=session_user_id,
                        session_tool_names=session_tool_names,
                        session_skill_names=session_skill_names,
                        session_skill_versions=session_skill_versions,
                        injected_tool_names=injected_tool_names,
                        authorization_context=authorization_context,
                        settings=settings,
                        agent_config=agent_config,
                        spawn_depth=spawn_depth,
                        root_task_id=root_task_uuid,
                        root_session_id=root_session_uuid,
                        session_hooks=session_hooks,
                        succeeded_tools=succeeded_tools,
                    )
                except _ApprovalRequested as pending:
                    # 高危工具等待人工审批：挂起调用的 Operation 保持 PENDING、
                    # APPROVAL_REQUESTED 事件已落库；批准/拒绝/过期后任务被
                    # 重投，从 pending_tool_calls 补执行（审批闸按审批单状态
                    # 裁决）。Loop 在此收敛为等待审批，Task 状态由 handler 翻转。
                    finish_reason = "waiting_approval"
                    approval_requested = True
                    LOGGER.info(
                        "工具调用等待人工审批，任务挂起",
                        extra={
                            "task_id": str(task_id),
                            "approval_id": pending.approval_id,
                            "tool_name": pending.tool_name,
                            "tool_call_id": pending.tool_call_id,
                        },
                    )
                    break
                except (_ExecutionPending, _SubAgentPending) as pending:
                    # durable 工具或 Sub-Agent 已在后台执行：Loop 收敛为 waiting_execution，
                    # Task 状态由 handler 翻转并释放 Worker 协程，完成后自动唤醒重投。
                    finish_reason = "waiting_execution"
                    LOGGER.info(
                        "工具调用或 Sub-Agent 已提交后台执行，任务挂起等待完成",
                        extra={
                            "task_id": str(task_id),
                            "tool_name": pending.tool_name,
                            "tool_call_id": pending.tool_call_id,
                        },
                    )
                    break
                if discovered_tools is None:
                    discovered_tools = set(newly_discovered)
                else:
                    discovered_tools.update(newly_discovered)

            else:
                finish_reason = "max_steps"
                error_message = (
                    f"已达到最大步骤数 {loop_config.max_steps}；检测到重复工具调用，模型未收敛"
                    if repeat_detected
                    else f"已达到最大步骤数 {loop_config.max_steps}"
                )
                LOGGER.warning(
                    "AgentLoop 达到最大步骤数限制",
                    extra={"task_id": str(task_id), "max_steps": loop_config.max_steps},
                )

        except _LoopCancelled:
            # 用户取消或 Lease 失效时停止后续模型/工具调用；工具副作用的最终状态
            # 由 _execute_one_tool 按 UNKNOWN 记录，不能把取消伪装成成功或确定失败。
            finish_reason = "cancelled"
        except ExecutionLeaseLostError:
            # 执行权已丢失：不能伪装成本任务的 error/cancelled 终态，
            # 原样上抛交由 handler 的租约失效分支处理。
            raise
        except ContextCompressionError as exc:
            # 上下文无法安全压缩或仍超预算时不能拿残缺历史继续问模型，
            # 否则模型可能生成看似正常但缺少事实依据的回答。
            execution_error = exc
            finish_reason = "error"
            # 压缩失败没有可用的降级上下文：必须中止本轮，不能带着残缺历史
            # 继续调用主模型，否则用户拿到的是一份自信但失真的回答。
            error_message = exc.user_message
            LOGGER.error(
                "上下文压缩失败，中止本轮执行",
                extra={
                    "task_id": str(task_id),
                    "stage": exc.stage,
                    "attempts": exc.attempts,
                },
            )
            raise
        except Exception as exc:
            execution_error = exc
            finish_reason = "error"
            error_message = "执行异常"
            LOGGER.exception(
                "PersistentAgentLoop 执行异常",
                extra={"task_id": str(task_id)},
            )
            raise

        finally:
            # 更新 AgentRun 终态；租约失效时禁止写入旧 Worker 的结果。
            # waiting_approval / waiting_execution 时 Run 保持 RUNNING：审批通过
            # 或 Execution 完成后任务重投续跑，同一条 Run 会继续执行到真正终态，
            # 提前写终态反而锁死恢复路径（RUNNING→COMPLETED/FAILED/CANCELLED，
            # 无「等待」边沿）。
            if approval_requested or finish_reason == "waiting_execution":
                final_run_status = None
            else:
                final_run_status = (
                    RunStatus.COMPLETED
                    if finish_reason == "stop"
                    else RunStatus.CANCELLED
                    if finish_reason == "cancelled"
                    else RunStatus.FAILED
                )
            if final_run_status is None:
                LOGGER.info(
                    "任务转入等待状态（审批/执行），AgentRun 保持 RUNNING",
                    extra={"task_id": str(task_id), "finish_reason": finish_reason},
                )
            else:
                try:
                    await self._finish_run(
                        run=run,
                        tenant_id=tenant_id,
                        task_id=task_id,
                        session_id=session_id,
                        status=final_run_status,
                        lease_worker_id=lease_worker_id,
                        fencing_token=fencing_token,
                    )
                except Exception:
                    if execution_error is None:
                        raise
                    LOGGER.warning(
                        "AgentRun 收尾写入失败，保留原始执行异常",
                        extra={"task_id": str(task_id)},
                        exc_info=True,
                    )

        LOGGER.info(
            "PersistentAgentLoop 执行完毕",
            extra={
                "task_id": str(task_id),
                "finish_reason": finish_reason,
                "steps_executed": steps_executed,
            },
        )
        return PersistentLoopResult(
            final_output=final_output,
            steps_executed=steps_executed,
            finish_reason=finish_reason,
            error_message=error_message,
        )

    async def _load_agent_config(
        self,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
    ) -> tuple[dict[str, Any], str, LoopConfig, dict[str, Any]]:
        """加载 Session 保存的通用 Agent 配置、创建者、运行限制与 Sub-Agent 元数据。

        同时返回 session.user_id：运行时闸门要按创建者的主体授权过滤工具，
        而 Session 对象在 UoW 关闭后不可再用，必须在这里带出。
        """
        uow = self._uow_factory()
        async with uow as u:
            session = await u.sessions.get(session_id, tenant_id)
            if session is None:
                raise ValueError(f"Session {session_id} 不存在")
            config = dict(session.config)
            user_id = session.user_id
            raw_sub = session.metadata.get("subagent")
            subagent_meta = dict(raw_sub) if isinstance(raw_sub, dict) else {}
        model_config = config.get("model_config")
        if (
            not isinstance(model_config, dict)
            or not model_config.get("provider")
            or not model_config.get("model")
        ):
            raise ValueError("Session config.model_config 必须包含 provider 和 model")
        runtime = config.get("runtime_policy") or {}
        # 租户/全局配置管理中的 runtime.default_policy 实时作为基线，单会话显式字段优先覆盖。
        effective_base = self._context_defaults
        settings = await self._resolve_settings(tenant_id)
        if settings.runtime_default_policy:
            try:
                effective_base = parse_runtime_policy(
                    settings.runtime_default_policy,
                    base=self._context_defaults,
                )
            except Exception:
                LOGGER.warning(
                    "租户默认运行策略解析失败，回落进程默认值",
                    extra={"tenant_id": tenant_id},
                    exc_info=True,
                )
        # 与 Console、Session 写入校验共用同一个解析器：同一份配置在任何入口
        # 都得到同一个 LoopConfig，非法值在这里显式抛错而不是被静默忽略。
        loop_config = parse_runtime_policy(runtime, base=effective_base)
        return config, user_id, loop_config, subagent_meta

    async def _lock_session_for_write(
        self,
        uow: UnitOfWork,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
    ) -> None:
        """按统一顺序先锁住 Session，再允许锁定 Task lease。"""
        session = await uow.sessions.get_for_update(session_id, tenant_id)
        if session is None:
            raise RuntimeError("Task 写入时找不到 Session")

    async def _lock_current_lease(
        self,
        uow: UnitOfWork,
        *,
        task_id: uuid.UUID,
        lease_worker_id: str | None,
        fencing_token: int | None,
    ) -> None:
        """在业务事务中锁定 fencing lease，避免检查后被接管再提交。

        校验必须复用事务自身的连接(``uow.lock_task_lease``)。另取一条连接的
        租约查询会在池连接全部被并发事务占满时永久等待：持有者等在池上，
        等待者等在行锁上，直到 command_timeout 把等待者全部打成失败。
        """
        if lease_worker_id is None or fencing_token is None:
            return
        current = await uow.lock_task_lease(
            task_id=task_id,
            worker_id=lease_worker_id,
            fencing_token=fencing_token,
        )
        if current:
            return
        raise ExecutionLeaseLostError("Task lease fencing 校验失败，禁止继续写入")

    async def _create_run(
        self,
        *,
        tenant_id: str,
        agent_id: str,
        task_id: uuid.UUID,
        session_id: uuid.UUID,
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
    ) -> AgentRun:
        """创建 AgentRun 并持久化，返回 PENDING 状态的实体。

        审批挂起后任务会被重投，此时复用该 Task 尚未终态的 Run：挂起期间
        Run 刻意保持非终态，另建新 Run 会让旧 Run 永久停在 pending。
        """
        uow = self._uow_factory()
        async with uow as u:
            await self._lock_session_for_write(
                u,
                session_id=session_id,
                tenant_id=tenant_id,
            )
            await self._lock_current_lease(
                u,
                task_id=task_id,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
            )
            existing = await u.runs.find_open_by_task(tenant_id=tenant_id, task_id=str(task_id))
            if existing is not None:
                # resumed 标记只放内存元数据（不回写库）：仅提示本进程「这是续跑」，
                # 持久化语义仍由 Run 的非终态状态本身承载。
                resumed = dict(existing.metadata)
                resumed["resumed"] = True
                marked = AgentRun(
                    id=existing.id,
                    tenant_id=existing.tenant_id,
                    agent_id=existing.agent_id,
                    status=existing.status,
                    created_at=existing.created_at,
                    updated_at=existing.updated_at,
                    finished_at=existing.finished_at,
                    metadata=resumed,
                )
                await u.commit()
                LOGGER.info(
                    "复用未终态的 AgentRun 继续执行",
                    extra={"task_id": str(task_id), "run_id": str(existing.id)},
                )
                return marked
            run = AgentRun.create(
                tenant_id=tenant_id,
                agent_id=agent_id,
                metadata={"task_id": str(task_id)},
            )
            await u.runs.save_run(run)
            await u.commit()
        return run

    async def _count_run_steps(
        self,
        *,
        run_id: uuid.UUID,
        tenant_id: str,
    ) -> int:
        """统计 Run 已持久化的步骤数，作为续跑的 step_index 起点。"""
        uow = self._uow_factory()
        async with uow as u:
            steps = await u.runs.list_steps(tenant_id=tenant_id, run_id=run_id)
        return len(steps)

    @staticmethod
    async def _load_events_incremental(
        event_store: Any,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
        event_cache: list[AgentEvent] | None,
    ) -> list[AgentEvent]:
        """按压缩锚点与缓存游标增量加载 Session 事件，兼容仅实现基础读取的桩实现。"""
        if event_cache is None or not event_cache:
            load_active = getattr(event_store, "load_active_session_events", None)
            if callable(load_active):
                events = list(await load_active(session_id, tenant_id))
            else:
                events = list(await event_store.load_session_events(session_id, tenant_id))
            if event_cache is not None:
                event_cache[:] = events
            return events

        last_seq = max((event.sequence or 0) for event in event_cache)
        if last_seq <= 0:
            load_active = getattr(event_store, "load_active_session_events", None)
            if callable(load_active):
                events = list(await load_active(session_id, tenant_id))
            else:
                events = list(await event_store.load_session_events(session_id, tenant_id))
            event_cache[:] = events
            return events

        try:
            delta = list(
                await event_store.load_session_events(
                    session_id,
                    tenant_id,
                    after_sequence=last_seq,
                )
            )
        except TypeError:
            events = list(await event_store.load_session_events(session_id, tenant_id))
            event_cache[:] = events
            return events

        if delta:
            known_seqs = {event.sequence for event in event_cache if event.sequence is not None}
            for item in delta:
                if item.sequence is None or item.sequence not in known_seqs:
                    event_cache.append(item)
                    if item.sequence is not None:
                        known_seqs.add(item.sequence)
        return list(event_cache)

    async def _rebuild_context(
        self,
        *,
        run_id: uuid.UUID,
        session_id: uuid.UUID,
        tenant_id: str,
        instructions: str,
        loop_config: LoopConfig,
        task_id: uuid.UUID,
        input_message: str | None,
        attachment_note: str | None = None,
        tools_tokens: int = 0,
        images_tokens: int = 0,
        event_cache: list[AgentEvent] | None = None,
    ) -> AgentContext:
        """在当前 UoW 中从持久化事件恢复本轮模型上下文。

        ``instructions``、``attachment_note``、``tools_tokens`` 与 ``images_tokens``
        不属于 EventStore 历史，但都会消耗本轮模型输入窗口。先用同一份 ``reserved_tokens``
        判断是否需要压缩，再用同一份数值执行最终预算校验，保证压缩触发与预算门禁口径闭合。
        ``attachment_note`` 最终会插在最后一条 user 消息之后；它只包含附件
        ID、文件名、类型和大小，不包含文件内容。
        """
        context: AgentContext
        if self._context_engine_factory is not None:
            reserved_tokens = (
                estimate_tokens(instructions)
                + estimate_tokens(self._platform_instructions)
                + estimate_tokens(attachment_note or "")
                + max(0, tools_tokens)
                + max(0, images_tokens)
            )
            # 事务 1（短只读）：仅加载当前会话事件快照（多步内按游标增量读取），随后立即关闭
            # 事务并归还连接，避免后续远端摘要 LLM 调用长时间占用 PostgreSQL 连接池。
            read_uow = self._uow_factory()
            async with read_uow as u:
                events = await self._load_events_incremental(
                    u.events,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    event_cache=event_cache,
                )

            detached_engine = self._context_engine_factory(
                cast("EventStore", _DetachedEventStore())
            )
            if callable(getattr(detached_engine, "prepare_compression", None)) and callable(
                getattr(detached_engine, "commit_compression_draft", None)
            ):
                # 事务外：判断是否需要压缩并执行远端摘要 LLM 调用。
                draft = await detached_engine.prepare_compression(
                    session_id=session_id,
                    tenant_id=tenant_id,
                    query=input_message or "",
                    loop_config=loop_config,
                    events=events,
                    current_input=input_message,
                    extra_tokens=reserved_tokens,
                )
                if draft is not None:
                    # 事务 2（短写事务）：增量补齐摘要期间可能新增的事件做并发防重校验并落库。
                    write_uow = self._uow_factory()
                    async with write_uow as u:
                        latest_events = await self._load_events_incremental(
                            u.events,
                            session_id=session_id,
                            tenant_id=tenant_id,
                            event_cache=event_cache,
                        )
                        write_engine = self._context_engine_factory(u.events)
                        compression = await write_engine.commit_compression_draft(
                            draft,
                            latest_events=latest_events,
                        )
                        await u.commit()
                    cutoff = compression.compressed_to_sequence
                    events = [
                        compression.event,
                        *(event for event in latest_events if (event.sequence or 0) > cutoff),
                    ]
                    if event_cache is not None:
                        event_cache[:] = events
                context = await detached_engine.build(
                    instructions=instructions,
                    platform_instructions=self._platform_instructions,
                    model_config={},
                    loop_config=loop_config,
                    run_id=run_id,
                    tenant_id=tenant_id,
                    session_id=session_id,
                    query=input_message or "",
                    current_input=input_message,
                    events=events,
                    task_id=task_id,
                    reserved_tokens=reserved_tokens,
                )
            else:
                # 兼容仅实现 compress_context 的测试替身。
                uow = self._uow_factory()
                async with uow as u:
                    engine = self._context_engine_factory(u.events)
                    fallback_compression = await engine.compress_context(
                        session_id=session_id,
                        tenant_id=tenant_id,
                        query=input_message or "",
                        loop_config=loop_config,
                        current_input=input_message,
                        events=events,
                        extra_tokens=reserved_tokens,
                    )
                    if fallback_compression is not None:
                        await u.commit()
                        cutoff = fallback_compression.compressed_to_sequence
                        events = [
                            fallback_compression.event,
                            *(event for event in events if (event.sequence or 0) > cutoff),
                        ]
                        if event_cache is not None:
                            event_cache[:] = events
                    context = await engine.build(
                        instructions=instructions,
                        platform_instructions=self._platform_instructions,
                        model_config={},
                        loop_config=loop_config,
                        run_id=run_id,
                        tenant_id=tenant_id,
                        session_id=session_id,
                        query=input_message or "",
                        current_input=input_message,
                        events=events,
                        task_id=task_id,
                        reserved_tokens=reserved_tokens,
                    )
        else:
            # 没有正式适配器时，仍使用 Application ContextEngine 从 PostgreSQL
            # 重建上下文，但显式关闭历史检索，避免重新依赖旧 Runtime 实现。
            from agentos.application.context_engine import ContextEngine as _ApplicationEngine

            uow = self._uow_factory()
            async with uow as u:
                events = await self._load_events_incremental(
                    u.events,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    event_cache=event_cache,
                )
                engine = _ApplicationEngine(u.events, _EmptyContextRetriever())
                reserved_tokens = (
                    estimate_tokens(instructions)
                    + estimate_tokens(self._platform_instructions)
                    + estimate_tokens(attachment_note or "")
                    + max(0, tools_tokens)
                    + max(0, images_tokens)
                )
                context = await engine.build(
                    instructions=instructions,
                    platform_instructions=self._platform_instructions,
                    model_config={},
                    loop_config=loop_config,
                    run_id=run_id,
                    tenant_id=tenant_id,
                    session_id=session_id,
                    query=input_message or "",
                    current_input=input_message,
                    events=events,
                    task_id=task_id,
                    reserved_tokens=reserved_tokens,
                )

        if attachment_note:
            context = replace(
                context,
                messages=_with_attachment_note(context.messages, attachment_note),
            )
        return context

    async def _resolve_settings(self, tenant_id: str) -> SettingsSnapshot:
        """解析本租户附件设置；解析器缺失或解析失败时回落到文件默认。

        回落值来自 `.env`（组合根注入的 default_settings）；未注入时才用代码默认
        （允许全 Catalog 扩展名、开启原生图片、20 MiB）。这样即便数据库数据丢失或
        设置系统故障，也以文件层的权威默认继续。
        """
        if self._settings_resolver is None:
            return self._settings_snapshot()
        try:
            return await self._settings_resolver.resolve(tenant_id)
        except Exception:
            LOGGER.warning(
                "解析附件设置失败，回落到文件默认",
                extra={"tenant_id": tenant_id},
                exc_info=True,
            )
            return self._settings_snapshot()

    def _settings_snapshot(self) -> SettingsSnapshot:
        """组合根注入的文件默认快照；未注入时回落到代码默认。"""
        if self._default_settings is not None:
            return self._default_settings
        from agentos.application.settings_registry import (
            DEFAULT_ATTACHMENT_MAX_BYTES,
            SettingsDefaults,
        )

        return SettingsDefaults(
            max_bytes=DEFAULT_ATTACHMENT_MAX_BYTES,
            allowed_extensions=None,
            native_images_enabled=True,
        ).snapshot(DEFAULT_CATALOG)

    @staticmethod
    def _image_attachments(
        attachments: list[InlineAttachment] | None,
        settings: SettingsSnapshot,
    ) -> list[InlineAttachment]:
        """筛出可作为原生图片发送的附件：Catalog 判定为图片，且在本租户允许范围内。"""
        if not attachments:
            return []
        return [
            a
            for a in attachments
            if DEFAULT_CATALOG.is_image(a.extension) and a.extension in settings.allowed_extensions
        ]

    @staticmethod
    def _attach_native_images(
        messages: list[ModelMessage],
        images: tuple[ImagePart, ...],
    ) -> list[ModelMessage]:
        """把原生图片挂到最后一条 user 消息上（无 user 消息则新增一条）。"""
        if not images:
            return messages
        for index in range(len(messages) - 1, -1, -1):
            if messages[index].role == MessageRole.USER:
                messages[index] = replace(messages[index], images=images)
                return messages
        messages.append(ModelMessage(role=MessageRole.USER, content="", images=images))
        return messages

    @staticmethod
    def _is_request_shape_error(exc: ExternalDependencyError) -> bool:
        """判定是否为「请求形态错」（4xx）：模型明确拒绝该输入，去掉附件重试才有意义。

        超时（status_code=None）与 5xx 属基础设施错，与附件无关，重试不带附件也没用。
        """
        code = exc.status_code
        return code is not None and 400 <= code < 500

    @staticmethod
    def _image_rejected_note(names: list[str]) -> str:
        listed = "、".join(names) if names else "本次携带的图片"
        return (
            f"模型未接受随消息发送的原生图片（{listed}），已将其移除后重发本条消息。"
            "你无法查看这些图片的像素内容，请不要臆测图片内容；"
            "如需用户补充信息，或确有必要，请直接向用户说明「当前模型无法查看该图片」。"
        )

    async def _inference_with_fallback(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
        loop_config: LoopConfig,
        cancel_event: asyncio.Event,
        tenant_id: str,
        session_id: uuid.UUID,
        task_id: uuid.UUID,
        run_id: uuid.UUID,
        step_index: int,
        allow_request_shape_bubble: bool = False,
    ) -> tuple[ModelResponse, dict[str, Any]]:
        """带多路备用模型降级链的推理入口（超时或可重试故障自动切换备用模型）。"""
        primary = str(model_config.get("model") or "").strip()
        raw_cfg_fallbacks = model_config.get("fallback_models") or ()
        cfg_fallbacks = (
            [str(m).strip() for m in raw_cfg_fallbacks if isinstance(m, str) and m.strip()]
            if isinstance(raw_cfg_fallbacks, (list, tuple))
            else []
        )
        candidates = tuple(
            dict.fromkeys([m for m in (primary, *cfg_fallbacks, *loop_config.fallback_models) if m])
        )
        if len(candidates) <= 1:
            resp = await self._inference_attempt(
                messages=messages,
                tools=tools,
                model_config=model_config,
                loop_config=loop_config,
                cancel_event=cancel_event,
                tenant_id=tenant_id,
                session_id=session_id,
                task_id=task_id,
                run_id=run_id,
                step_index=step_index,
            )
            return resp, dict(model_config)

        for idx, candidate_model in enumerate(candidates):
            candidate_cfg = {**model_config, "model": candidate_model}
            has_next = idx < len(candidates) - 1
            try:
                resp = await self._inference_attempt(
                    messages=messages,
                    tools=tools,
                    model_config=candidate_cfg,
                    loop_config=loop_config,
                    cancel_event=cancel_event,
                    tenant_id=tenant_id,
                    session_id=session_id,
                    task_id=task_id,
                    run_id=run_id,
                    step_index=step_index,
                )
                return resp, candidate_cfg
            except _LoopCancelled:
                raise
            except DeadlineExceededError:
                if not has_next:
                    raise
                LOGGER.warning(
                    "模型推理超时，自动降级切换备用模型",
                    extra={
                        "task_id": str(task_id),
                        "failed_model": candidate_model,
                        "next_model": candidates[idx + 1],
                    },
                )
            except ExternalDependencyError as exc:
                if idx == 0 and allow_request_shape_bubble and self._is_request_shape_error(exc):
                    raise
                if not exc.retryable or not has_next:
                    raise
                LOGGER.warning(
                    "模型服务限流或临时异常，自动降级切换备用模型",
                    extra={
                        "task_id": str(task_id),
                        "failed_model": candidate_model,
                        "next_model": candidates[idx + 1],
                        "status_code": exc.status_code,
                    },
                )
        raise ExternalDependencyError("model_provider", retryable=False)

    async def _inference_attempt(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
        loop_config: LoopConfig,
        cancel_event: asyncio.Event,
        tenant_id: str,
        session_id: uuid.UUID,
        task_id: uuid.UUID,
        run_id: uuid.UUID,
        step_index: int,
    ) -> ModelResponse:
        """单次模型推理；流式优先，失败按既有语义回退非流式。"""
        if self._token_stream_publisher is None:
            return await self._await_with_cancel(
                self._model_gateway.complete(
                    messages=messages,
                    tools=tools,
                    model_config=model_config,
                    loop_config=loop_config,
                    timeout_seconds=120.0,
                ),
                cancel_event,
            )
        try:
            return await self._stream_response(
                tenant_id=tenant_id,
                session_id=session_id,
                task_id=task_id,
                run_id=run_id,
                step_index=step_index,
                messages=messages,
                tools=tools,
                model_config=model_config,
                loop_config=loop_config,
                cancel_event=cancel_event,
            )
        except (DeadlineExceededError, ExternalDependencyError) as stream_exc:
            LOGGER.warning(
                "流式模型调用失败，回退到非流式调用",
                extra={
                    "task_id": str(task_id),
                    "error_type": type(stream_exc).__name__,
                },
            )
            return await self._await_with_cancel(
                self._model_gateway.complete(
                    messages=messages,
                    tools=tools,
                    model_config=model_config,
                    loop_config=loop_config,
                    timeout_seconds=120.0,
                ),
                cancel_event,
            )

    @staticmethod
    def _attachment_note(
        attachments: list[InlineAttachment] | None,
        settings: SettingsSnapshot,
    ) -> str | None:
        """构造本次 Task 的附件清单说明；无附件时返回 None。

        只注入 ID、文件名、类型、大小，绝不注入文件内容。图片附件可随消息原生
        发送（模型可见像素），文档附件必须由模型调用 document.read_attachment 读取；
        header 按两类分别说明，避免模型对已原生送达的图片再重复调工具。
        图片与文档的划分依据 Catalog；是否启用原生图片通道取决于 settings。
        """
        if not attachments:
            return None
        native_enabled = settings.native_images_enabled
        image_lines = [
            f"- attachment_id={a.attachment_id} | 文件名：{a.display_name}"
            f" | 类型：{a.extension} | 大小：{a.size_bytes} 字节"
            for a in attachments
            if DEFAULT_CATALOG.is_image(a.extension) and native_enabled
        ]
        doc_lines = [
            f"- attachment_id={a.attachment_id} | 文件名：{a.display_name}"
            f" | 类型：{a.extension} | 大小：{a.size_bytes} 字节"
            for a in attachments
            if not (DEFAULT_CATALOG.is_image(a.extension) and native_enabled)
        ]
        sections: list[str] = []
        if image_lines:
            sections.append(
                "本次消息携带以下图片，已作为原生图片随消息发送。"
                "如果模型不接受图片、你看不到图片内容，请调用内置工具 "
                'document.read_attachment（参数 {"attachment_id": "<附件ID>"}）尝试读取；'
                "仍无法获取时，直接向用户说明当前模型无法查看该图片。\n" + "\n".join(image_lines)
            )
        if doc_lines:
            sections.append(
                "本次消息携带以下文档附件（内容未直接提供给你）。"
                "如需分析其内容，必须先调用内置工具 document.read_attachment，"
                '参数为 {"attachment_id": "<附件ID>", "max_chars": 20000}，'
                "然后基于工具返回的文本作答。禁止臆测文件内容。\n" + "\n".join(doc_lines)
            )
        return "\n".join(sections) if sections else None

    async def _persist_step(
        self,
        *,
        run_id: uuid.UUID,
        session_id: uuid.UUID,
        tenant_id: str,
        task_id: uuid.UUID,
        step_index: int,
        response: ModelResponse,
        model_config: dict[str, Any],
        agent_id: str = "generic-agent",
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
    ) -> None:
        """持久化一轮推理步骤：AgentStep + MODEL_RESPONSE 事件 + UsageRecord +
        usage_recorded 事件。"""
        step = AgentStep.create(
            run_id=run_id,
            tenant_id=tenant_id,
            step_index=step_index,
        )
        uow = self._uow_factory()
        async with uow as u:
            await self._lock_session_for_write(
                u,
                session_id=session_id,
                tenant_id=tenant_id,
            )
            await self._lock_current_lease(
                u,
                task_id=task_id,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
            )
            await u.runs.save_step(step)

            # MODEL_RESPONSE 事件
            model_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=session_id,
                event_type=EventType.MODEL_RESPONSE,
                task_id=task_id,
                step_index=step_index,
                payload={
                    "content": response.content,
                    "finish_reason": response.finish_reason,
                    "native_finish_reason": response.native_finish_reason,
                    "has_tool_calls": response.has_tool_calls,
                    "tool_calls": [call.to_payload() for call in response.tool_calls],
                    "reasoning_content": response.reasoning_content,
                    "metadata": response.metadata,
                },
            )
            persisted_model_event = await u.events.append(model_event)
            await self._publish_index_message(u, persisted_model_event)

            # 记录 Provider 返回的真实 Token 用量；未提供可拆分 usage 时不伪造零值。
            usage_metrics = response.usage
            if usage_metrics is not None:
                correlation_id = f"model:{run_id}:step:{step_index}"
                request_id = _metadata_request_id(response.metadata)
                saved_records = await save_usage_metrics(
                    u,
                    usage=usage_metrics,
                    tenant_id=tenant_id,
                    agent_id=agent_id,
                    session_id=session_id,
                    task_id=task_id,
                    run_id=run_id,
                    model_id=str(model_config.get("model", "unknown")),
                    correlation_id=correlation_id,
                    metadata={"new_api_request_id": request_id} if request_id else None,
                )
                if saved_records == 0:
                    LOGGER.warning(
                        "Provider 返回了无法拆分的模型用量，跳过 UsageRecord",
                        extra={"provider": usage_metrics.provider, "run_id": str(run_id)},
                    )
                # 立即向客户端上报本步 token 计数；费用由 CostReconciler 异步补齐后
                # 再发一条 cost_status=final 的 usage_recorded 事件。
                # 计费事件只走事件流，不写检索索引（非会话内容）。
                usage_event = AgentEvent.create(
                    tenant_id=tenant_id,
                    session_id=session_id,
                    event_type=EventType.USAGE_RECORDED,
                    task_id=task_id,
                    step_index=step_index,
                    correlation_id=correlation_id,
                    payload={
                        "cost_status": "pending",
                        "model_id": str(model_config.get("model", "unknown")),
                        "input_tokens": usage_metrics.input_tokens,
                        "output_tokens": usage_metrics.output_tokens,
                        "total_tokens": usage_metrics.total_tokens,
                        "cost_micro_usd": None,
                        "currency": "USD",
                        "new_api_request_id": request_id,
                    },
                )
                await u.events.append(usage_event)
            await u.commit()

    async def _publish_index_message(
        self,
        uow: UnitOfWork,
        event: AgentEvent,
    ) -> None:
        """在同一事务中写入索引 Outbox，避免提交后丢失索引事件。"""
        message = EventIndexMessage.from_event(event)
        await uow.outbox.publish(
            topic="agentos.events.index",
            payload=message.to_bytes(),
            idempotency_key=message.idempotency_key,
            tenant_id=event.tenant_id,
        )

    async def _execute_tools(
        self,
        *,
        run_id: uuid.UUID,
        session_id: uuid.UUID,
        tenant_id: str,
        task_id: uuid.UUID,
        agent_id: str,
        step_index: int,
        tool_calls: list[ToolCall],
        loop_config: LoopConfig,
        cancel_event: asyncio.Event,
        completed_tool_call_ids: Collection[str] | None = None,
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
        attachments: list[InlineAttachment] | None = None,
        user_id: str | None = None,
        session_tool_names: Collection[str] | None = None,
        session_skill_names: frozenset[str] | None = None,
        session_skill_versions: dict[str, str] | None = None,
        injected_tool_names: Collection[str] = (),
        authorization_context: AuthorizationContext | None = None,
        settings: SettingsSnapshot | None = None,
        agent_config: dict[str, Any] | None = None,
        spawn_depth: int = 0,
        root_task_id: uuid.UUID | None = None,
        root_session_id: uuid.UUID | None = None,
        session_hooks: SessionHooksConfig | None = None,
        succeeded_tools: set[str] | None = None,
    ) -> list[str]:
        """并发执行所有工具调用，每次调用前写 Operation PENDING，完成后更新终态。

        ``user_id`` 透传给执行器做授权复核；``session_tool_names`` 取自本次
        Session 配置，执行器据此拒绝不在会话范围内的工具。
        ``session_skill_names`` 是 Skill 元能力（search/load/read_resource）的
        唯一范围来源，None 表示本会话未启用 Skill。
        ``authorization_context`` 是 Run 级授权上下文，透传给执行器与
        ``tools.search``，执行闸据此做纯内存判定（过期自行重建）。
        ``injected_tool_names`` 是此刻已注入给模型的工具名，供 ``tools.search``
        跳过重复结果；返回本次检索新命中的工具名，由调用方并入下一轮注入集合。
        """
        completed_ids = completed_tool_call_ids or set()
        skipped_ids = {call.id for call in tool_calls if call.id in completed_ids}
        if skipped_ids:
            LOGGER.warning(
                "恢复时跳过已有工具结果，避免重复副作用",
                extra={"task_id": str(task_id), "tool_call_ids": sorted(skipped_ids)},
            )
        tasks = [
            self._execute_one_tool(
                run_id=run_id,
                session_id=session_id,
                tenant_id=tenant_id,
                task_id=task_id,
                agent_id=agent_id,
                step_index=step_index,
                tool_call_index=index,
                tool_call=tc,
                timeout_seconds=loop_config.tool_timeout_seconds,
                cancel_event=cancel_event,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
                attachments=attachments,
                user_id=user_id,
                session_tool_names=session_tool_names,
                session_skill_names=session_skill_names,
                session_skill_versions=session_skill_versions,
                injected_tool_names=injected_tool_names,
                authorization_context=authorization_context,
                settings=settings,
                search_top_k=loop_config.tool_search_top_k,
                loop_config=loop_config,
                agent_config=agent_config,
                spawn_depth=spawn_depth,
                root_task_id=root_task_id,
                root_session_id=root_session_id,
                session_hooks=session_hooks,
                succeeded_tools=succeeded_tools,
            )
            for index, tc in enumerate(tool_calls)
            if tc.id not in completed_ids
        ]
        if not tasks:
            return []
        results = await asyncio.gather(*tasks, return_exceptions=True)
        # 挂起信号从混合批次中提出来上抛：兄弟调用已在各自协程内落账
        # （成功/失败/UNKNOWN 均已持久化）。审批信号优先于执行挂起——闸序上
        # 审批先于提交，同批出现两者时收敛为等待审批是安全默认。
        for item in results:
            if isinstance(item, _ApprovalRequested):
                raise item
        for item in results:
            if isinstance(item, _ExecutionPending):
                raise item
        for item in results:
            if isinstance(item, _SubAgentPending):
                raise item
        if results and all(isinstance(item, BaseException) for item in results):
            # 全部失败：保持既有语义，把首个异常抛给调用方。
            first = results[0]
            if isinstance(first, BaseException):
                raise first
        return [name for names in results if not isinstance(names, BaseException) for name in names]

    async def _execute_one_tool(
        self,
        *,
        run_id: uuid.UUID,
        session_id: uuid.UUID,
        tenant_id: str,
        task_id: uuid.UUID,
        agent_id: str,
        step_index: int,
        tool_call_index: int = 0,
        tool_call: ToolCall,
        timeout_seconds: float,
        cancel_event: asyncio.Event,
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
        attachments: list[InlineAttachment] | None = None,
        user_id: str | None = None,
        session_tool_names: Collection[str] | None = None,
        session_skill_names: frozenset[str] | None = None,
        session_skill_versions: dict[str, str] | None = None,
        injected_tool_names: Collection[str] = (),
        authorization_context: AuthorizationContext | None = None,
        settings: SettingsSnapshot | None = None,
        search_top_k: int = 8,
        loop_config: LoopConfig | None = None,
        agent_config: dict[str, Any] | None = None,
        spawn_depth: int = 0,
        root_task_id: uuid.UUID | None = None,
        root_session_id: uuid.UUID | None = None,
        session_hooks: SessionHooksConfig | None = None,
        succeeded_tools: set[str] | None = None,
    ) -> list[str]:
        """执行单个工具调用并持久化 Operation 和 TOOL_RESULT 事件。

        返回本次检索新命中的工具名（非检索工具恒为空列表）。
        """
        # tools.invoke 稳定前缀代理工具解包：保留原 tool_call.id 维持协议配对与幂等账本，
        # 其余全部走目标业务工具的 durable 判定、授权/审批四道闸门与审计落账，零权限绕过。
        invoked_via: str | None = None
        effective_call = tool_call
        if tool_call.tool_name == TOOL_INVOKE_NAME:
            try:
                effective_call = unwrap_tool_invoke(
                    tool_call,
                    forbidden_targets=frozenset(_SKILL_TOOL_NAMES) | SUBAGENT_TOOL_NAMES,
                )
                invoked_via = TOOL_INVOKE_NAME
            except ValueError as exc:
                invalid_op_id = f"op-{task_id}-{tool_call.id}"
                invalid_op = Operation.create(
                    operation_id=invalid_op_id,
                    tenant_id=tenant_id,
                    category=f"tool_call.{TOOL_INVOKE_NAME}",
                    intent=f"执行代理工具 {TOOL_INVOKE_NAME}（step_index={step_index}）",
                    metadata={"tool_call_id": tool_call.id, "tool_name": TOOL_INVOKE_NAME},
                ).mark_failed(result_summary="invalid_tool_invoke_args")
                invalid_event = AgentEvent.create(
                    tenant_id=tenant_id,
                    session_id=session_id,
                    event_type=EventType.TOOL_ERROR,
                    task_id=task_id,
                    step_index=step_index,
                    correlation_id=tool_call.id,
                    payload={
                        "tool_call_id": tool_call.id,
                        "tool_call_index": tool_call_index,
                        "tool_name": TOOL_INVOKE_NAME,
                        "error": str(exc),
                        "operation_id": invalid_op_id,
                    },
                )
                uow_invalid = self._uow_factory()
                async with uow_invalid as u_inv:
                    await self._lock_session_for_write(
                        u_inv,
                        session_id=session_id,
                        tenant_id=tenant_id,
                    )
                    await self._lock_current_lease(
                        u_inv,
                        task_id=task_id,
                        lease_worker_id=lease_worker_id,
                        fencing_token=fencing_token,
                    )
                    await u_inv.operations.save(invalid_op)
                    persisted_inv = await u_inv.events.append(invalid_event)
                    await self._publish_index_message(u_inv, persisted_inv)
                    await u_inv.commit()
                return []

        # before_tool 确定性生命周期钩子：在任何外部副作用或 Execution 提交前校验业务工具参数规则
        if (
            session_hooks is not None
            and session_hooks.before_tool
            and effective_call.tool_name not in _SKILL_TOOL_NAMES
            and effective_call.tool_name != TOOL_SEARCH_NAME
            and effective_call.tool_name not in SUBAGENT_TOOL_NAMES
        ):
            hook_decision = evaluate_before_tool(
                session_hooks,
                tool_name=effective_call.tool_name,
                args=effective_call.args,
            )
            if not hook_decision.allowed:
                blocked_op_id = f"op-{task_id}-{effective_call.id}"
                blocked_op = Operation.create(
                    operation_id=blocked_op_id,
                    tenant_id=tenant_id,
                    category=f"tool_call.{effective_call.tool_name}",
                    intent=f"执行工具 {effective_call.tool_name}（step_index={step_index}）",
                    metadata={
                        "tool_call_id": effective_call.id,
                        "tool_name": effective_call.tool_name,
                    },
                ).mark_failed(result_summary="blocked_by_before_tool_hook")
                blocked_payload: dict[str, Any] = {
                    "tool_call_id": effective_call.id,
                    "tool_call_index": tool_call_index,
                    "tool_name": effective_call.tool_name,
                    "error": hook_decision.reason,
                    "operation_id": blocked_op_id,
                }
                if invoked_via is not None:
                    blocked_payload["invoked_via"] = invoked_via
                blocked_event = AgentEvent.create(
                    tenant_id=tenant_id,
                    session_id=session_id,
                    event_type=EventType.TOOL_ERROR,
                    task_id=task_id,
                    step_index=step_index,
                    correlation_id=effective_call.id,
                    payload=blocked_payload,
                )
                uow_hook = self._uow_factory()
                async with uow_hook as u_hk:
                    await self._lock_session_for_write(
                        u_hk,
                        session_id=session_id,
                        tenant_id=tenant_id,
                    )
                    await self._lock_current_lease(
                        u_hk,
                        task_id=task_id,
                        lease_worker_id=lease_worker_id,
                        fencing_token=fencing_token,
                    )
                    existing_hk = await u_hk.operations.get(blocked_op_id, tenant_id)
                    if existing_hk is None:
                        await u_hk.operations.save(blocked_op)
                    persisted_hk = await u_hk.events.append(blocked_event)
                    await self._publish_index_message(u_hk, persisted_hk)
                    await u_hk.commit()
                LOGGER.warning(
                    "before_tool 规则拦截工具调用",
                    extra={
                        "task_id": str(task_id),
                        "tool_name": effective_call.tool_name,
                        "reason": hook_decision.reason,
                    },
                )
                return []

        # durable 判定先行：工具注册声明 durable 且 ExecutionClient 已注入时，
        # 授权/审批闸仍由 AuthorizedToolExecutor 承担（见 _submit_durable_execution
        # 的预检执行），Operation 由 ExecutionService 用 execution id 派生创建，
        # 不在此处建随机 uuid 账本（避免一次调用多条 Operation、PENDING 悬挂）。
        durable_tool: Any | None = None
        if (
            self._execution_client is not None
            and effective_call.tool_name not in _SKILL_TOOL_NAMES
            and effective_call.tool_name != TOOL_SEARCH_NAME
            and effective_call.tool_name not in SUBAGENT_TOOL_NAMES
        ):
            durable_tool = await self._load_registered_tool(effective_call.tool_name, tenant_id)
            if durable_tool is not None and durable_tool.execution_policy != "durable":
                durable_tool = None

        if durable_tool is None:
            # 稳定派生：与 durable 路径同口径，确保恢复重入时能查到同一条账本，
            # 避免崩溃后新建随机 operation_id 盲重跑外部副作用。
            operation_id = f"op-{task_id}-{effective_call.id}"
        else:
            # 稳定派生：与 ExecutionService 建单的 operation_id 同源，
            # 预检执行与提交共用同一条账本记录。
            operation_id = f"exec-{task_id}-{effective_call.id}"

        # 写 Operation PENDING（外部副作用意图记录）；先查已有账本防盲重跑。
        op_metadata: dict[str, Any] = {
            "tool_call_id": effective_call.id,
            "tool_name": effective_call.tool_name,
        }
        if invoked_via is not None:
            op_metadata["invoked_via"] = invoked_via
        op = Operation.create(
            operation_id=operation_id,
            tenant_id=tenant_id,
            category=f"tool_call.{effective_call.tool_name}",
            intent=f"执行工具 {effective_call.tool_name}（step_index={step_index}）",
            metadata=op_metadata,
        )
        is_readonly_meta = (
            effective_call.tool_name == TOOL_SEARCH_NAME
            or effective_call.tool_name in _SKILL_TOOL_NAMES
            or effective_call.tool_name in SUBAGENT_TOOL_NAMES
        )
        uow = self._uow_factory()
        async with uow as u:
            await self._lock_session_for_write(
                u,
                session_id=session_id,
                tenant_id=tenant_id,
            )
            await self._lock_current_lease(
                u,
                task_id=task_id,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
            )
            existing_op = await u.operations.get(operation_id, tenant_id)
            if (
                durable_tool is None
                and not is_readonly_meta
                and existing_op is not None
                and existing_op.status in {OperationStatus.UNKNOWN, OperationStatus.SUCCESS}
            ):
                # 崩溃恢复重入且账本已进入 UNKNOWN / SUCCESS：禁止盲重跑外部副作用，
                # 明确写 TOOL_ERROR 告知模型或转人工核查。
                guard_msg = (
                    f"工具 {effective_call.tool_name!r} 已有账本状态 {existing_op.status.value}，"
                    "为避免重复外部副作用已阻止重跑，请人工核查"
                )
                guard_payload: dict[str, Any] = {
                    "tool_call_id": effective_call.id,
                    "tool_call_index": tool_call_index,
                    "tool_name": effective_call.tool_name,
                    "error": guard_msg,
                    "operation_id": operation_id,
                }
                if invoked_via is not None:
                    guard_payload["invoked_via"] = invoked_via
                guard_event = AgentEvent.create(
                    tenant_id=tenant_id,
                    session_id=session_id,
                    event_type=EventType.TOOL_ERROR,
                    task_id=task_id,
                    step_index=step_index,
                    correlation_id=effective_call.id,
                    payload=guard_payload,
                )
                persisted_guard = await u.events.append(guard_event)
                await self._publish_index_message(u, persisted_guard)
                await u.commit()
                LOGGER.warning(
                    "Operation 账本已处终态，阻止 inline 工具盲重跑",
                    extra={
                        "tool_name": effective_call.tool_name,
                        "operation_id": operation_id,
                        "operation_status": existing_op.status.value,
                    },
                )
                return []
            if existing_op is None:
                await u.operations.save(op)
            await u.commit()

        # 执行工具（副作用已发出后更新 Operation）
        result: ToolResult | None = None
        discovered: list[str] = []
        # Skill 元能力写入事件的版本锚点（name/version/content_hash）；
        # 非 Skill 调用为 None。恢复时据此识别「当时加载的是哪个版本」。
        skill_anchor: dict[str, str] | None = None
        final_op: Operation
        cancellation_requested = False
        try:
            if effective_call.tool_name == TOOL_SEARCH_NAME:
                # 检索是 Loop 的元能力，不是租户业务工具：范围由 Loop 用与执行
                # 闸门相同的主体授权判定，不接受模型指定的范围。
                result, discovered = await self._await_with_cancel(
                    self._run_tool_search(
                        tool_call=effective_call,
                        tenant_id=tenant_id,
                        user_id=user_id,
                        session_tool_names=session_tool_names,
                        exclude=injected_tool_names,
                        limit=search_top_k,
                        timeout_seconds=timeout_seconds,
                        authorization_context=authorization_context,
                    ),
                    cancel_event,
                )
            elif effective_call.tool_name in SUBAGENT_TOOL_NAMES:
                result = await self._await_with_cancel(
                    self._run_subagent_tool(
                        tool_call=effective_call,
                        tenant_id=tenant_id,
                        user_id=user_id,
                        session_id=session_id,
                        task_id=task_id,
                        loop_config=loop_config or LoopConfig(),
                        agent_config=agent_config or {},
                        session_tool_names=session_tool_names,
                        session_skill_names=session_skill_names,
                        spawn_depth=spawn_depth,
                        root_task_id=root_task_id,
                        root_session_id=root_session_id,
                    ),
                    cancel_event,
                )
            elif effective_call.tool_name in _SKILL_TOOL_NAMES:
                # Skill 元能力：与 tools.search 同级，不经执行器、不走审批闸——
                # 它们只读知识内容，不产生外部副作用。范围以 Session 配置为
                # 唯一来源，范围外/未启用一律拒绝。
                result, skill_anchor = await self._await_with_cancel(
                    self._run_skill_tool(
                        tool_call=effective_call,
                        tenant_id=tenant_id,
                        session_skill_names=session_skill_names,
                        session_skill_versions=session_skill_versions,
                        timeout_seconds=timeout_seconds,
                    ),
                    cancel_event,
                )
            else:
                # durable 工具：提交 Execution 后挂起等待独立执行完成。
                # durable_tool 已在函数开头判定（非 None 即已注入 client 且
                # 注册策略为 durable）。
                if durable_tool is not None:
                    # 闸序保留：先走一遍执行闸的预检（授权/范围/审批，dry-run
                    # 不真正分派 endpoint），闸通过才允许提交 Execution。
                    await self._precheck_tool_gates(
                        tool_call=effective_call,
                        tenant_id=tenant_id,
                        run_id=run_id,
                        task_id=task_id,
                        user_id=user_id,
                        session_tool_names=session_tool_names,
                        authorization_context=authorization_context,
                        operation_id=operation_id,
                        settings=settings,
                    )
                    execution = await self._submit_durable_execution(
                        tenant_id=tenant_id,
                        task_id=task_id,
                        run_id=run_id,
                        step_index=step_index,
                        tool_call=effective_call,
                        tool=durable_tool,
                        user_id=user_id,
                        operation_id=operation_id,
                        attachments=attachments,
                    )
                    if execution.status in {ExecutionStatus.QUEUED, ExecutionStatus.RUNNING}:
                        # 副作用尚未发出（Execution 刚提交）：Operation 保持
                        # PENDING（语义即「意图已记录、尚未执行」）； Execution
                        # Worker 完成后由 Completion Handler 恢复任务补结果。
                        raise _ExecutionPending(
                            execution_id=str(execution.id),
                            tool_call_id=effective_call.id,
                            tool_name=effective_call.tool_name,
                        )
                    if execution.status == ExecutionStatus.SUCCEEDED:
                        # 幂等命中且已完成（恢复重提）：直接读结果当成本轮结果。
                        assert self._execution_client is not None
                        output = await self._execution_client.load_result(execution)
                        result = ToolResult(
                            tool_call_id=effective_call.id, output=output or "", error=None
                        )
                    elif execution.status == ExecutionStatus.UNKNOWN:
                        result = ToolResult(
                            tool_call_id=effective_call.id,
                            output="",
                            error="execution_unknown",
                        )
                    else:
                        # FAILED / CANCELLED / TIMED_OUT：按执行器错误反馈模型。
                        result = ToolResult(
                            tool_call_id=effective_call.id,
                            output="",
                            error=f"execution_{execution.status.value}",
                        )
                else:
                    result = await self._await_with_cancel(
                        self._tool_executor.execute(
                            effective_call,
                            tenant_id=tenant_id,
                            run_id=str(run_id),
                            step_id=effective_call.id,
                            timeout_seconds=timeout_seconds,
                            session_id=str(session_id),
                            task_id=str(task_id),
                            attachments=attachments,
                            user_id=user_id,
                            session_tool_names=session_tool_names,
                            authorization_context=authorization_context,
                            operation_id=operation_id,
                            approval_policy=(settings or _DEFAULT_SETTINGS).approval_policy,
                            approval_timeout_seconds=(
                                settings or _DEFAULT_SETTINGS
                            ).approval_timeout_seconds,
                        ),
                        cancel_event,
                    )
            if result is None:
                raise ToolExecutorError("工具执行未返回结果")
            if result.is_error:
                # Executor 已返回错误但没有确认副作用是否发生，不能错误标记 SUCCESS。
                final_op = op.mark_unknown(result_summary="tool returned an error")
                event_type = EventType.TOOL_ERROR
                event_payload = {
                    "tool_call_id": effective_call.id,
                    "tool_call_index": tool_call_index,
                    "tool_name": effective_call.tool_name,
                    "error": "tool_result_error",
                    "operation_id": operation_id,
                }
            else:
                final_output_text = result.output
                if session_hooks is not None and session_hooks.after_tool:
                    final_output_text, _ = apply_after_tool(
                        session_hooks,
                        tool_name=effective_call.tool_name,
                        output=final_output_text,
                    )
                if succeeded_tools is not None:
                    succeeded_tools.add(effective_call.tool_name)
                final_op = op.mark_success(result_summary=final_output_text[:256])
                event_type = EventType.TOOL_RESULT
                event_payload = {
                    "tool_call_id": effective_call.id,
                    "tool_call_index": tool_call_index,
                    "tool_name": effective_call.tool_name,
                    "output": final_output_text,
                    "operation_id": operation_id,
                }
                if discovered:
                    # 检索命中清单写进事件：保留审计与历史兼容字段。
                    event_payload["discovered_tools"] = sorted(discovered)
                if skill_anchor:
                    # Skill 版本锚点写进事件：恢复时优先用已持久化的加载结果，
                    # Skill 后续更新不会覆盖本次 Task 已经加载的内容。
                    event_payload["skill"] = skill_anchor
                context_policy = _context_policy_from_output(result.output)
                if context_policy is None and skill_anchor:
                    anchor_policy = skill_anchor.get("context_policy")
                    if anchor_policy in {"normal", "ephemeral"}:
                        context_policy = anchor_policy
                if context_policy is not None:
                    # 临时检索类结果当轮可见，但压缩摘要与后续任务的基础上下文排除。
                    event_payload["context_policy"] = context_policy
            if invoked_via is not None:
                event_payload["invoked_via"] = invoked_via
        except _LoopCancelled:
            # 取消底层调用后，副作用结果仍可能未知，先写 UNKNOWN 再停止 Loop。
            cancellation_requested = True
            final_op = op.mark_unknown(result_summary="tool execution cancelled")
            event_type = EventType.TOOL_ERROR
            event_payload = {
                "tool_call_id": effective_call.id,
                "tool_call_index": tool_call_index,
                "tool_name": effective_call.tool_name,
                "error": "tool_cancelled",
                "operation_id": operation_id,
            }
            if invoked_via is not None:
                event_payload["invoked_via"] = invoked_via
        except ToolApprovalRequiredError as exc:
            # 高危工具等待人工审批：副作用确定未发出，Operation 保持 PENDING
            # （PENDING 语义即「副作用意图已记录、尚未执行」），恢复执行时由
            # 审批闸按审批单状态裁决继续或拒绝。写 APPROVAL_REQUESTED 事件后
            # 上抛挂起信号，由 _run_task 收敛为 waiting_approval。
            final_op = op  # 保持 PENDING，不落终态
            approval_payload: dict[str, Any] = {
                "approval_id": exc.approval_id,
                "tool_call_id": effective_call.id,
                "tool_call_index": tool_call_index,
                "tool_name": effective_call.tool_name,
                "operation_id": operation_id,
                "prompt": exc.prompt,
                "expires_at": exc.expires_at,
            }
            if invoked_via is not None:
                approval_payload["invoked_via"] = invoked_via
            approval_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=session_id,
                event_type=EventType.APPROVAL_REQUESTED,
                task_id=task_id,
                step_index=step_index,
                correlation_id=effective_call.id,
                payload=approval_payload,
            )
            uow_ap = self._uow_factory()
            async with uow_ap as uap:
                await self._lock_session_for_write(
                    uap,
                    session_id=session_id,
                    tenant_id=tenant_id,
                )
                await self._lock_current_lease(
                    uap,
                    task_id=task_id,
                    lease_worker_id=lease_worker_id,
                    fencing_token=fencing_token,
                )
                await uap.events.append(approval_event)
                # 审批事件不进入全文索引：索引器只收用户/模型/工具内容类事件，
                # 生命周期事件（含审批）留在事实源供 SSE 与审计读取。
                await uap.commit()
            raise _ApprovalRequested(
                approval_id=exc.approval_id,
                tool_call_id=effective_call.id,
                tool_name=effective_call.tool_name,
                operation_id=operation_id,
                final_op=final_op,
                discovered=discovered,
            ) from exc
        except ToolApprovalDeniedError as exc:
            # 审批被拒绝/过期：可确定未发出副作用，记录 FAILED 并以
            # [error] 反馈给模型，模型下一轮自行改道或向用户说明。
            final_op = op.mark_failed(result_summary=f"approval_{exc.denial_kind}")
            event_type = EventType.TOOL_ERROR
            event_payload = {
                "tool_call_id": effective_call.id,
                "tool_call_index": tool_call_index,
                "tool_name": effective_call.tool_name,
                "error": "approval_denied",
                "denial_kind": exc.denial_kind,
                "approval_id": exc.approval_id,
                "operation_id": operation_id,
            }
            if invoked_via is not None:
                event_payload["invoked_via"] = invoked_via
        except (ToolNotFoundError, ToolAuthorizationError) as exc:
            # 工具不存在或权限不足可确定未发出副作用，记录 FAILED。
            final_op = op.mark_failed(result_summary=type(exc).__name__)
            event_type = EventType.TOOL_ERROR
            event_payload = {
                "tool_call_id": effective_call.id,
                "tool_call_index": tool_call_index,
                "tool_name": effective_call.tool_name,
                "error": type(exc).__name__,
                "operation_id": operation_id,
            }
            if invoked_via is not None:
                event_payload["invoked_via"] = invoked_via
        except ToolExecutorError as exc:
            # 超时、连接错误及其他执行器错误无法证明副作用结果，记录 UNKNOWN。
            final_op = op.mark_unknown(result_summary=type(exc).__name__)
            event_type = EventType.TOOL_ERROR
            event_payload = {
                "tool_call_id": effective_call.id,
                "tool_call_index": tool_call_index,
                "tool_name": effective_call.tool_name,
                "error": type(exc).__name__,
                "operation_id": operation_id,
            }
            if invoked_via is not None:
                event_payload["invoked_via"] = invoked_via
            LOGGER.warning(
                "工具调用异常，Operation 标记为 UNKNOWN",
                extra={
                    "tool_name": effective_call.tool_name,
                    "operation_id": operation_id,
                    "error_type": type(exc).__name__,
                },
            )
        except (_ExecutionPending, _SubAgentPending):
            # durable 执行或 Sub-Agent 已在后台执行：Operation 保持 PENDING，
            # 挂起信号原样上抛给批次汇总，由 _run_task 收敛为 waiting_execution。
            raise
        except Exception as exc:
            # 未知异常同样不能假设副作用未发生。
            final_op = op.mark_unknown(result_summary=type(exc).__name__)
            event_type = EventType.TOOL_ERROR
            event_payload = {
                "tool_call_id": effective_call.id,
                "tool_call_index": tool_call_index,
                "tool_name": effective_call.tool_name,
                "error": type(exc).__name__,
                "operation_id": operation_id,
            }
            if invoked_via is not None:
                event_payload["invoked_via"] = invoked_via
            LOGGER.warning(
                "工具调用异常，Operation 标记为 UNKNOWN",
                extra={
                    "tool_name": effective_call.tool_name,
                    "operation_id": operation_id,
                    "error_type": type(exc).__name__,
                },
            )

        # 更新 Operation 终态 + 写入 TOOL_RESULT / TOOL_ERROR 事件
        uow2 = self._uow_factory()
        async with uow2 as u2:
            await self._lock_session_for_write(
                u2,
                session_id=session_id,
                tenant_id=tenant_id,
            )
            await self._lock_current_lease(
                u2,
                task_id=task_id,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
            )
            await u2.operations.save(final_op)
            # 工具用量事实：一条记录代表一次执行尝试。逻辑调用去重靠
            # metadata.logical_call_id（模型给出的 tool_call.id），重试时不变；
            # 业务侧按 attempts 或 logical_calls 自行决定计费口径，AgentOS 不定价。
            await u2.usage.save(
                UsageRecord.create(
                    tenant_id=tenant_id,
                    agent_id=agent_id,
                    category=UsageCategory.TOOL_CALL,
                    quantity=1,
                    session_id=session_id,
                    task_id=task_id,
                    run_id=run_id,
                    correlation_id=f"tool:{operation_id}",
                    metadata={
                        "tool_name": tool_call.tool_name,
                        "logical_call_id": tool_call.id,
                        "operation_id": operation_id,
                        "status": final_op.status.value,
                        "step_index": step_index,
                    },
                )
            )
            tool_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=session_id,
                event_type=event_type,
                task_id=task_id,
                step_index=step_index,
                correlation_id=tool_call.id,
                payload=event_payload,
            )
            persisted_tool_event = await u2.events.append(tool_event)
            await self._publish_index_message(u2, persisted_tool_event)
            await u2.commit()

        if cancellation_requested:
            raise _LoopCancelled

        return discovered

    async def _load_registered_tool(self, tool_name: str, tenant_id: str) -> Any | None:
        """按名称加载注册工具（durable 策略判定用）。

        只读策略字段；授权/范围/审批闸不在此判定（由 _precheck_tool_gates
        预检与执行侧复核承担）。加载失败返回 None（按 inline 走旧路径）。
        """
        uow = self._uow_factory()
        async with uow as u:
            return await u.tools.get_by_name(tool_name, tenant_id)

    async def _precheck_tool_gates(
        self,
        *,
        tool_call: ToolCall,
        tenant_id: str,
        run_id: uuid.UUID,
        task_id: uuid.UUID,
        user_id: str | None,
        session_tool_names: Collection[str] | None,
        authorization_context: AuthorizationContext | None,
        operation_id: str,
        settings: SettingsSnapshot | None,
    ) -> None:
        """durable 提交前的执行闸预检：范围/主体/授权/策略/配额/审批。

        以 ``dry_run=True`` 复用 AuthorizedToolExecutor 的全部闸序：闸全部
        通过时执行器在 endpoint 分派前抛 ``ToolPrecheckPassed``（真实工具
        零执行、副作用零发生），本方法捕获即视为预检通过。闸拒绝时异常
        原样传播：
        - ToolApprovalRequiredError / ToolApprovalDeniedError 由
          _execute_one_tool 的既有 except 分支处理（APPROVAL_REQUESTED
          事件、挂起语义与 inline 完全一致）；
        - ToolAuthorizationError / ToolNotFoundError 记 FAILED 反馈模型。
        """
        try:
            result = await self._tool_executor.execute(
                tool_call,
                tenant_id=tenant_id,
                run_id=str(run_id),
                step_id=tool_call.id,
                timeout_seconds=5.0,
                session_id=None,
                task_id=str(task_id),
                attachments=None,
                user_id=user_id,
                session_tool_names=session_tool_names,
                authorization_context=authorization_context,
                operation_id=operation_id,
                approval_policy=(settings or _DEFAULT_SETTINGS).approval_policy,
                approval_timeout_seconds=(settings or _DEFAULT_SETTINGS).approval_timeout_seconds,
                dry_run=True,
            )
        except ToolPrecheckPassed:
            # 闸全部通过、endpoint 分派前短路：预检通过。
            return
        # 执行器忽略了 dry_run 并真实执行了工具（返回 ToolResult）：装配错误。
        # 显式失败而非静默放行，避免随后提交 Execution 造成二次执行。
        raise ToolExecutorError(
            f"执行器未实现 dry_run 预检，工具 {tool_call.tool_name!r} 已被真实执行；"
            f"请确认注入的是 AuthorizedToolExecutor（返回值：{result!r}）"
        )

    async def _submit_durable_execution(
        self,
        *,
        tenant_id: str,
        task_id: uuid.UUID,
        run_id: uuid.UUID,
        step_index: int,
        tool_call: ToolCall,
        tool: Any,
        user_id: str | None,
        operation_id: str,
        attachments: list[InlineAttachment] | None = None,
    ) -> Any:
        """提交 durable 执行：幂等键 = execution:{task_id}:{tool_call_id}。

        恢复重提同一 ToolCall 时幂等命中原 Execution——不重复建单、不重复
        发副作用。step_id 用 step_index 字符串（与 AgentStep 标识一致）。
        工具参数与内联附件随 Execution 持久化：Execution Worker 在不同进程
        里重建 ToolCall，缺任何一项都会以空参/无附件执行。
        """
        assert self._execution_client is not None
        timeout = (
            tool.timeout_seconds if getattr(tool, "timeout_seconds", None) is not None else None
        )
        from agentos.application.ports.execution import ExecutionSubmitRequest

        return await self._execution_client.submit(
            ExecutionSubmitRequest(
                tenant_id=tenant_id,
                task_id=task_id,
                run_id=run_id,
                step_id=str(step_index),
                tool_call=tool_call,
                tool_name=tool_call.tool_name,
                execution_mode=getattr(tool, "execution_mode", "async"),
                timeout_seconds=timeout,
                idempotency_key=f"execution:{task_id}:{tool_call.id}",
                user_id=user_id,
                intent=f"执行工具 {tool_call.tool_name}（step_index={step_index}）",
                tool_args=dict(tool_call.args),
                operation_id=operation_id,
                attachments=[
                    {
                        "attachment_id": item.attachment_id,
                        "display_name": item.display_name,
                        "extension": item.extension,
                        "content_b64": base64.b64encode(item.content).decode("ascii"),
                    }
                    for item in attachments or []
                ]
                or None,
            )
        )

    async def _run_skill_tool(
        self,
        *,
        tool_call: ToolCall,
        tenant_id: str,
        session_skill_names: frozenset[str] | None,
        session_skill_versions: dict[str, str] | None = None,
        timeout_seconds: float,
    ) -> tuple[ToolResult, dict[str, str] | None]:
        """执行一次 Skill 元能力（search / load / read_resource）。

        返回（结果, 版本锚点）。范围以 Session 配置为唯一来源；未注入内容
        读取器时明确报错——Skill 能力是显式装配的，缺依赖不静默降级。
        检索（search）直接查库（候选范围在 Session 配置内，读 skills 表）；
        load / read_resource 走注入的 content store。
        """
        if tool_call.tool_name == SKILL_SEARCH_NAME:
            return await self._run_skill_search(
                tool_call=tool_call,
                tenant_id=tenant_id,
                session_skill_names=session_skill_names,
                timeout_seconds=timeout_seconds,
            )
        if self._skill_content_store is None:
            return (
                ToolResult(
                    tool_call_id=tool_call.id,
                    output="Skill 内容服务未就绪，请稍后重试或联系管理员。",
                    error="skill_store_unavailable",
                ),
                None,
            )
        if tool_call.tool_name == SKILL_LOAD_NAME:
            name = str(tool_call.args.get("name", "")).strip()
            if not name:
                return (
                    ToolResult(
                        tool_call_id=tool_call.id,
                        output="name 不能为空：先用 skills.search 查找 Skill 名称。",
                        error=None,
                    ),
                    None,
                )
            try:
                output, content_hash = await asyncio.wait_for(
                    run_skill_load(
                        store=self._skill_content_store,
                        tool_call_id=tool_call.id,
                        name=name,
                        tenant_id=tenant_id,
                        session_skill_names=session_skill_names,
                        session_skill_versions=session_skill_versions,
                    ),
                    timeout_seconds,
                )
            except ForbiddenError as exc:
                return (
                    ToolResult(tool_call_id=tool_call.id, output=str(exc), error="forbidden"),
                    None,
                )
            except NotFoundError:
                return (
                    ToolResult(
                        tool_call_id=tool_call.id,
                        output=f"Skill {name!r} 不存在或未启用，无法加载。",
                        error=None,
                    ),
                    None,
                )
            anchor = {"name": name, "content_hash": content_hash}
            version = (session_skill_versions or {}).get(name)
            if version:
                anchor["version"] = version
            return (
                ToolResult(tool_call_id=tool_call.id, output=output, error=None),
                anchor,
            )
        if tool_call.tool_name == SKILL_GREP_RESOURCES_NAME:
            name = str(tool_call.args.get("name", "")).strip()
            query = str(tool_call.args.get("query", "")).strip()
            if not name or not query:
                return (
                    ToolResult(
                        tool_call_id=tool_call.id,
                        output="name 与 query 都不能为空；请指定 Skill 名称与搜索关键词。",
                        error=None,
                    ),
                    None,
                )
            path_prefix_raw = tool_call.args.get("path_prefix")
            path_prefix = str(path_prefix_raw).strip() if path_prefix_raw else None
            try:
                context_lines = int(tool_call.args.get("context_lines", 2))
            except (TypeError, ValueError):
                context_lines = 2
            try:
                output, content_hash = await asyncio.wait_for(
                    run_skill_grep_resources(
                        store=self._skill_content_store,
                        tool_call_id=tool_call.id,
                        name=name,
                        query=query,
                        tenant_id=tenant_id,
                        session_skill_names=session_skill_names,
                        session_skill_versions=session_skill_versions,
                        path_prefix=path_prefix,
                        context_lines=context_lines,
                    ),
                    timeout_seconds,
                )
            except ForbiddenError as exc:
                return (
                    ToolResult(tool_call_id=tool_call.id, output=str(exc), error="forbidden"),
                    None,
                )
            except NotFoundError:
                return (
                    ToolResult(
                        tool_call_id=tool_call.id,
                        output=f"Skill {name!r} 不存在或未启用，无法检索资源。",
                        error=None,
                    ),
                    None,
                )
            except InvalidArgumentError as exc:
                return ToolResult(tool_call_id=tool_call.id, output=str(exc), error=None), None
            anchor = {"name": name, "content_hash": content_hash, "context_policy": "ephemeral"}
            version = (session_skill_versions or {}).get(name)
            if version:
                anchor["version"] = version
            return ToolResult(tool_call_id=tool_call.id, output=output, error=None), anchor
        # skills.read_resource
        name = str(tool_call.args.get("name", "")).strip()
        path = str(tool_call.args.get("path", "")).strip()
        if not name or not path:
            return (
                ToolResult(
                    tool_call_id=tool_call.id,
                    output="name 与 path 都不能为空；先用 skills.load 确认正文里的资源引用。",
                    error=None,
                ),
                None,
            )
        try:
            start_line = int(tool_call.args.get("start_line", 1))
        except (TypeError, ValueError):
            start_line = 1
        try:
            max_lines = int(tool_call.args.get("max_lines", 200))
        except (TypeError, ValueError):
            max_lines = 200
        try:
            output, content_hash = await asyncio.wait_for(
                run_skill_read_resource(
                    store=self._skill_content_store,
                    tool_call_id=tool_call.id,
                    name=name,
                    path=path,
                    tenant_id=tenant_id,
                    session_skill_names=session_skill_names,
                    session_skill_versions=session_skill_versions,
                    start_line=start_line,
                    max_lines=max_lines,
                ),
                timeout_seconds,
            )
        except ForbiddenError as exc:
            return ToolResult(tool_call_id=tool_call.id, output=str(exc), error="forbidden"), None
        except NotFoundError:
            return (
                ToolResult(
                    tool_call_id=tool_call.id,
                    output=f"资源不存在：Skill {name!r} 下没有 {path!r}，或 Skill 未启用。",
                    error=None,
                ),
                None,
            )
        except InvalidArgumentError as exc:
            return ToolResult(tool_call_id=tool_call.id, output=str(exc), error=None), None
        anchor = {"name": name, "path": path, "content_hash": content_hash}
        if start_line > 1 or "[已截断：" in output:
            # 大文件分页查阅结果只在本任务内保留，避免跨任务占满基础上下文。
            anchor["context_policy"] = "ephemeral"
        version = (session_skill_versions or {}).get(name)
        if version:
            anchor["version"] = version
        return (
            ToolResult(tool_call_id=tool_call.id, output=output, error=None),
            anchor,
        )

    async def _run_skill_search(
        self,
        *,
        tool_call: ToolCall,
        tenant_id: str,
        session_skill_names: frozenset[str] | None,
        timeout_seconds: float,
    ) -> tuple[ToolResult, dict[str, str] | None]:
        """执行一次 skills.search：Session 范围内查 ACTIVE Skill 并做关键词匹配。

        范围未配置或为空直接返回空结果——范围由 Session 配置决定，检索不扩权。
        """
        if session_skill_names is None or not session_skill_names:
            return (
                ToolResult(
                    tool_call_id=tool_call.id,
                    output="当前会话未配置 Skill 范围，检索不可用。",
                    error=None,
                ),
                None,
            )
        query = str(tool_call.args.get("query", "")).strip()
        if not query:
            return (
                ToolResult(
                    tool_call_id=tool_call.id,
                    output="query 不能为空：用一句话描述需要的专业知识领域。",
                    error=None,
                ),
                None,
            )
        uow = self._uow_factory()
        try:
            async with uow as u:
                candidates = await asyncio.wait_for(
                    u.skills.list_by_tenant(
                        tenant_id, status=SkillStatus.ACTIVE, names=sorted(session_skill_names)
                    ),
                    timeout_seconds,
                )
        except TimeoutError:
            raise ToolExecutorError(f"skills.search 执行超时（{timeout_seconds}s）") from None
        except Exception as exc:
            raise ToolExecutorError(f"skills.search 查询失败：{type(exc).__name__}") from exc
        candidate_list = list(candidates)
        # ES 检索优先：BM25 只负责排序，命中名称再从本次候选集中取完整对象
        # （版本锚定与展示字段以 DB 为准）。ES 故障或未装配回落内存匹配。
        ranked: list[Skill] | None = None
        if self._skill_searcher is not None:
            ranked_names = await self._skill_searcher.ranked_names(
                query=query,
                tenant_id=tenant_id,
                allowed_names=sorted(session_skill_names),
                limit=len(session_skill_names),
            )
            if ranked_names is not None:
                by_name = {skill.name: skill for skill in candidate_list}
                ranked = [by_name[name] for name in ranked_names if name in by_name]
        hits = (
            ranked
            if ranked is not None
            else search_skills(candidate_list, query, len(session_skill_names))
        )
        return (
            ToolResult(tool_call_id=tool_call.id, output=format_skill_results(hits), error=None),
            None,
        )

    async def _run_tool_search(
        self,
        *,
        tool_call: ToolCall,
        tenant_id: str,
        user_id: str | None,
        session_tool_names: Collection[str] | None,
        exclude: Collection[str],
        limit: int,
        timeout_seconds: float,
        authorization_context: AuthorizationContext | None = None,
    ) -> tuple[ToolResult, list[str]]:
        """执行一次 ``tools.search``：范围内检索并返回（结果, 新命中工具名）。

        检索范围恒为「会话范围 ∧ 主体当前授权」——与执行闸门同一判据，
        保证搜得到的工具都调得动，检索不可能扩权。范围外关键词由仓储层
        的 ``names = ANY($2)`` 过滤兜底。

        候选集的授权判定优先走 Run 级授权上下文（纯内存）；上下文不可用
        （Run 未构造、缓存未加载租户）时回退查库，与旧路径一致。
        """
        query = str(tool_call.args.get("query", "")).strip()
        if not query:
            return (
                ToolResult(
                    tool_call_id=tool_call.id,
                    output="query 不能为空：用一句话描述你要做的事。",
                    error=None,
                ),
                [],
            )

        # 会话范围是可检索的上限；会话未配置范围（底层排障路径）时直接拒绝，
        # 避免退化为全表检索。
        if session_tool_names is None or user_id is None:
            return (
                ToolResult(
                    tool_call_id=tool_call.id,
                    output="当前会话没有配置工具范围，检索不可用。",
                    error=None,
                ),
                [],
            )

        scope = [name for name in session_tool_names if isinstance(name, str)]
        if not scope:
            return (
                ToolResult(tool_call_id=tool_call.id, output="没有可检索的工具。", error=None),
                [],
            )

        # 上下文可用时候选集在内存算出，不再开事务查授权；检索本身仍查库
        # （工具描述是运营数据）。上下文过期由执行闸负责重建，这里不做。
        if authorization_context is not None:
            cached_names = await asyncio.wait_for(
                self._allowed_from_context(authorization_context, scope, timeout_seconds),
                timeout_seconds,
            )
            if cached_names is not None and not cached_names:
                return (
                    ToolResult(
                        tool_call_id=tool_call.id,
                        output="没有可检索的工具。",
                        error=None,
                    ),
                    [],
                )
            if cached_names is not None:
                candidates = cached_names
            else:
                candidates = await self._search_candidates_from_db(
                    tenant_id, user_id, scope, timeout_seconds
                )
            hits = await self._search_hits(
                tenant_id,
                names=candidates,
                exclude=list(exclude),
                query=query,
                limit=limit,
                timeout_seconds=timeout_seconds,
            )
        else:
            candidates = await self._search_candidates_from_db(
                tenant_id, user_id, scope, timeout_seconds
            )
            if not candidates:
                return (
                    ToolResult(
                        tool_call_id=tool_call.id,
                        output="没有可检索的工具。",
                        error=None,
                    ),
                    [],
                )
            hits = await self._search_hits(
                tenant_id,
                names=candidates,
                exclude=list(exclude),
                query=query,
                limit=limit,
                timeout_seconds=timeout_seconds,
            )

        names = [tool.name for tool in hits]
        return (
            ToolResult(
                tool_call_id=tool_call.id,
                output=format_results(hits, include_schema=True),
                error=None,
            ),
            names,
        )

    async def _allowed_from_context(
        self,
        context: AuthorizationContext,
        scope: list[str],
        timeout_seconds: float,
    ) -> list[str] | None:
        """Run 级上下文上的候选集判定；范围配置未知时返回 None（回退查库）。"""
        cache = self._authorization_cache
        if cache is None:
            return None
        try:
            allowed: list[str] = []
            for name in scope:
                scopes = cache.tool_scope(context.tenant_id, name)
                if scopes is None:
                    return None
                if subject_allows_tool(context.subject, scopes):
                    allowed.append(name)
            return allowed
        except Exception:
            # 缓存读取异常不是授权失败：回退查库，保持旧路径可用。
            return None

    async def _search_candidates_from_db(
        self,
        tenant_id: str,
        user_id: str,
        scope: list[str],
        timeout_seconds: float,
    ) -> list[str]:
        """查库计算候选集（授权判定走 grant_authorized_names.sql）。"""
        uow = self._uow_factory()
        try:
            async with uow as u:
                allowed = await asyncio.wait_for(
                    u.tool_auth.authorized_names(
                        tenant_id, user_id, scope, system_code=SYSTEM_CODE
                    ),
                    timeout_seconds,
                )
                return [name for name in scope if name in allowed]
        except TimeoutError as exc:
            raise ToolExecutorError(
                f"工具 {TOOL_SEARCH_NAME!r} 执行超时（{timeout_seconds}s）"
            ) from exc

    async def _search_hits(
        self,
        tenant_id: str,
        *,
        names: list[str],
        exclude: list[str],
        query: str,
        limit: int,
        timeout_seconds: float,
    ) -> list[Tool]:
        """按候选集执行关键词检索，超时统一转 ToolExecutorError。"""
        uow = self._uow_factory()
        try:
            async with uow as u:
                return list(
                    await asyncio.wait_for(
                        u.tools.search(
                            tenant_id,
                            names=names,
                            exclude=exclude,
                            query=query,
                            limit=limit,
                        ),
                        timeout_seconds,
                    )
                )
        except TimeoutError as exc:
            raise ToolExecutorError(
                f"工具 {TOOL_SEARCH_NAME!r} 执行超时（{timeout_seconds}s）"
            ) from exc

    async def _load_discovered_tool_names(
        self,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
    ) -> set[str]:
        """从事件流重建本 Session 此前检索命中的工具名。

        只解析 ``tool_name == tools.search`` 的 TOOL_RESULT 事件的
        ``discovered_tools`` 字段；该字段在检索工具的输出里同步写入，
        不需要新的事件类型。未触发过检索的会话得到空集。
        """
        uow = self._uow_factory()
        async with uow as u:
            events = await u.events.load_session_events(session_id, tenant_id)
        discovered: set[str] = set()
        for event in events:
            if event.event_type != EventType.TOOL_RESULT:
                continue
            if str(event.payload.get("tool_name", "")) != TOOL_SEARCH_NAME:
                continue
            names = event.payload.get("discovered_tools")
            if isinstance(names, list):
                discovered.update(str(name) for name in names if isinstance(name, str))
        return discovered

    async def _finish_run(
        self,
        *,
        run: AgentRun,
        tenant_id: str,
        task_id: uuid.UUID,
        session_id: uuid.UUID,
        status: RunStatus,
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
    ) -> None:
        """将 AgentRun 迁移到终态。"""
        uow = self._uow_factory()
        async with uow as u:
            await self._lock_session_for_write(
                u,
                session_id=session_id,
                tenant_id=tenant_id,
            )
            await self._lock_current_lease(
                u,
                task_id=task_id,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
            )
            updated = run.with_status(status)
            await u.runs.save_run(updated)
            await u.commit()

    def _allowed_from_cache(
        self, tenant_id: str, user_id: str, tool_names: list[str]
    ) -> set[str] | None:
        """从授权缓存计算可用工具集合；任一数据未命中返回 None（回退查库）。

        判定语义与 ``grant_authorized_names.sql`` 相同：工具 ACTIVE/下线仍由
        查库的 ``tools.list_by_names`` 负责（它本来就要查），这里只替代
        「用户侧结论 × 工具范围」的交集部分。
        """
        if self._authorization_cache is None:
            return None
        cache = self._authorization_cache
        subject = cache.scope_for(tenant_id, user_id)
        if subject is None:
            if not cache.has_tenant(tenant_id):
                return None
            # 该租户已加载但用户不在快照里 = 无角色，缓存能给出确定拒绝。
            return set()
        allowed: set[str] = set()
        for name in tool_names:
            scopes = cache.tool_scope(tenant_id, name)
            if scopes is None:
                return None
            if subject_allows_tool(subject, scopes):
                allowed.add(name)
        return allowed

    async def _load_tool_definitions(
        self,
        *,
        tenant_id: str,
        user_id: str,
        tool_names: list[str],
        discovered: Collection[str] = (),
        budget_bytes: int | None = None,
        stable_prefix: bool = False,
    ) -> tuple[list[Any], bool]:
        """从注册表加载当前可用工具的定义，返回（定义列表，是否因预算截断）。

        两道过滤都只是跳过、不抛错，避免单个工具问题中断整个推理：
        工具不存在或非 ACTIVE 时跳过；已不在该用户授权范围内时也跳过
        （闸门 2：按当时授权状态实时过滤，撤销后下一轮即失效）。

        注入受 ``tool_injection_budget_bytes`` 约束：装得下就全量注入；装不下时按配置顺序
        填满预算。``stable_prefix=True``（主循环默认）时不再把检索命中的 ``discovered``
        动态改写进顶层工具列表，而是固定追加 ``tools.search`` 与 ``tools.invoke``，保证
        模型前缀 KV Cache 不因工具发现而全量失效。
        """
        from agentos.runtime.model_gateway import ToolDefinition

        if not tool_names:
            return [], False

        budget = (
            budget_bytes if budget_bytes is not None else LoopConfig().tool_injection_budget_bytes
        )

        cached_allowed = self._allowed_from_cache(tenant_id, user_id, tool_names)
        uow = self._uow_factory()
        async with uow as u:
            tools = await u.tools.list_by_names(tool_names, tenant_id)
            if cached_allowed is None:
                allowed = await u.tool_auth.authorized_names(
                    tenant_id, user_id, tool_names, system_code=SYSTEM_CODE
                )
            else:
                allowed = cached_allowed

        callable_tools = [t for t in tools if t.is_callable]
        permitted = [t for t in callable_tools if t.name in allowed]
        selected, truncated = fit_within_budget(permitted, budget)

        if truncated and not stable_prefix:
            chosen = {t.name for t in selected}
            # 兼容直接调用方的旧语义：未启用稳定前缀模式时将命中工具追加进顶层列表。
            selected = selected + [
                t for t in permitted if t.name in discovered and t.name not in chosen
            ]

        definitions = [
            ToolDefinition(
                name=t.name,
                description=t.description,
                input_schema=t.schema.input_schema,
            )
            for t in selected
        ]
        if truncated:
            definitions.append(search_definition())
            if stable_prefix:
                definitions.append(invoke_definition())

        if len(definitions) < len(tool_names):
            injected = {d.name for d in definitions}
            missing = set(tool_names) - injected
            unauthorized = {t.name for t in callable_tools if t.name not in allowed}
            LOGGER.warning(
                "部分工具本轮未注入" if not truncated else "工具注入超出预算，改用检索",
                extra={
                    "unavailable_tools": sorted(missing - unauthorized),
                    "unauthorized_tools": sorted(unauthorized),
                    "search_mode": truncated,
                    "tenant_id": tenant_id,
                    "user_id": user_id,
                },
            )

        return definitions, truncated

    async def _load_skill_definitions(
        self,
        *,
        tenant_id: str,
        session_skill_names: frozenset[str] | None,
        timeout_seconds: float = 10.0,
    ) -> list[Any]:
        """构造 Skill 元能力注入给模型的定义。

        Session 配了 skill_names 且内容读取器可用时，注入三个元工具；
        未配置 Skill 或未注入 store 时不注入——模型看不到就不调用，
        不需要每轮拒绝无效请求。
        """
        from agentos.runtime.skill_loader import (
            skill_grep_resources_definition,
            skill_load_definition,
            skill_read_resource_definition,
        )

        if session_skill_names is None or not session_skill_names:
            return []
        if self._skill_content_store is None:
            return []
        del tenant_id, timeout_seconds  # 检索按 Session 范围查库，无需进程级缓存
        return [
            skill_search_definition(),
            skill_load_definition(),
            skill_read_resource_definition(),
            skill_grep_resources_definition(),
        ]

    async def _run_subagent_tool(
        self,
        *,
        tool_call: ToolCall,
        tenant_id: str,
        user_id: str | None,
        session_id: uuid.UUID,
        task_id: uuid.UUID,
        loop_config: LoopConfig,
        agent_config: dict[str, Any],
        session_tool_names: Collection[str] | None,
        session_skill_names: frozenset[str] | None,
        spawn_depth: int,
        root_task_id: uuid.UUID | None,
        root_session_id: uuid.UUID | None,
    ) -> ToolResult:
        """执行 Sub-Agent 元能力（delegate / spawn / wait / send_message / cancel）。

        需要等待子任务结果时抛出 ``_SubAgentPending``，由外层批量汇总后把父任务
        转为 ``waiting_execution``；若子任务已终态（恢复重投或先完成），直接返回结果。
        """
        from agentos.application.subagent_service import SubAgentService

        svc = SubAgentService(self._uow_factory)
        args = dict(tool_call.args or {})
        effective_user_id = str(user_id or "").strip()

        try:
            if tool_call.tool_name in {AGENT_DELEGATE_NAME, AGENT_SPAWN_NAME}:
                if not effective_user_id:
                    raise ToolAuthorizationError("当前会话缺少受信任用户身份，禁止派生 Sub-Agent")
                mode = "delegate" if tool_call.tool_name == AGENT_DELEGATE_NAME else "spawn"
                raw_tools = args.get("tool_names")
                req_tools = [str(x) for x in raw_tools] if isinstance(raw_tools, list) else None
                raw_skills = args.get("skill_names")
                req_skills = [str(x) for x in raw_skills] if isinstance(raw_skills, list) else None
                raw_steps = args.get("max_steps")
                req_steps = (
                    int(raw_steps)
                    if isinstance(raw_steps, int) and not isinstance(raw_steps, bool)
                    else None
                )
                raw_hooks = agent_config.get("hooks")
                parent_hooks = dict(raw_hooks) if isinstance(raw_hooks, Mapping) else None
                delegation = await svc.delegate_or_spawn(
                    tenant_id=tenant_id,
                    user_id=effective_user_id,
                    parent_session_id=session_id,
                    parent_task_id=task_id,
                    parent_tool_call_id=tool_call.id,
                    parent_model_config=dict(agent_config.get("model_config") or {}),
                    parent_runtime_policy=dict(agent_config.get("runtime_policy") or {}),
                    parent_loop_config=loop_config,
                    parent_tool_names=session_tool_names,
                    parent_skill_names=session_skill_names,
                    parent_spawn_depth=spawn_depth,
                    root_task_id=root_task_id,
                    root_session_id=root_session_id,
                    mode=mode,
                    role=str(args.get("role") or "子代理"),
                    prompt=str(args.get("prompt") or ""),
                    expected_output=str(args.get("expected_output") or ""),
                    base_instructions=str(args.get("instructions") or ""),
                    context_mode=str(args.get("context_mode") or "fresh"),
                    model_tier=str(args.get("model_tier") or "inherit"),
                    requested_tool_names=req_tools,
                    requested_skill_names=req_skills,
                    max_steps=req_steps,
                    parent_hooks=parent_hooks,
                )
                if mode == "delegate" and not delegation.status.is_terminal:
                    raise _SubAgentPending(
                        delegation_id=str(delegation.id),
                        child_task_id=str(delegation.child_task_id),
                        tool_call_id=tool_call.id,
                        tool_name=tool_call.tool_name,
                    )
                return ToolResult(
                    tool_call_id=tool_call.id,
                    output=format_delegation_result(delegation),
                    error=None,
                )

            if tool_call.tool_name == AGENT_WAIT_NAME:
                raw_sids = args.get("sub_session_ids")
                sub_session_ids: list[uuid.UUID] | None = None
                if isinstance(raw_sids, list) and raw_sids:
                    sub_session_ids = [uuid.UUID(str(sid).strip()) for sid in raw_sids]
                items, ready = await svc.wait_for_subagents(
                    tenant_id=tenant_id,
                    parent_session_id=session_id,
                    parent_task_id=task_id,
                    parent_tool_call_id=tool_call.id,
                    sub_session_ids=sub_session_ids,
                    wait_for=str(args.get("wait_for") or "all"),
                )
                if not ready:
                    first_running = next(
                        (item for item in items if not item.status.is_terminal), items[0]
                    )
                    raise _SubAgentPending(
                        delegation_id=str(first_running.id),
                        child_task_id=str(first_running.child_task_id),
                        tool_call_id=tool_call.id,
                        tool_name=tool_call.tool_name,
                    )
                return ToolResult(
                    tool_call_id=tool_call.id,
                    output=format_wait_results(items),
                    error=None,
                )

            if tool_call.tool_name == AGENT_SEND_MESSAGE_NAME:
                sub_sid = uuid.UUID(str(args.get("sub_session_id") or "").strip())
                wait_flag = args.get("wait", True)
                wait_bool = bool(wait_flag) if isinstance(wait_flag, bool) else True
                delegation, ready = await svc.send_message_to_subagent(
                    tenant_id=tenant_id,
                    parent_session_id=session_id,
                    parent_task_id=task_id,
                    parent_tool_call_id=tool_call.id,
                    sub_session_id=sub_sid,
                    message=str(args.get("message") or ""),
                    wait=wait_bool,
                )
                if wait_bool and not ready and not delegation.status.is_terminal:
                    raise _SubAgentPending(
                        delegation_id=str(delegation.id),
                        child_task_id=str(delegation.child_task_id),
                        tool_call_id=tool_call.id,
                        tool_name=tool_call.tool_name,
                    )
                return ToolResult(
                    tool_call_id=tool_call.id,
                    output=format_delegation_result(delegation),
                    error=None,
                )

            if tool_call.tool_name == AGENT_CANCEL_NAME:
                sub_sid = uuid.UUID(str(args.get("sub_session_id") or "").strip())
                delegation = await svc.cancel_subagent(
                    tenant_id=tenant_id,
                    parent_session_id=session_id,
                    sub_session_id=sub_sid,
                )
                return ToolResult(
                    tool_call_id=tool_call.id,
                    output=format_delegation_result(delegation),
                    error=None,
                )

            raise ToolExecutorError(f"未知的 Sub-Agent 工具：{tool_call.tool_name}")
        except _SubAgentPending:
            raise
        except (
            ValueError,
            InvalidArgumentError,
            ConflictError,
            NotFoundError,
            PolicyViolationError,
            ForbiddenError,
        ) as exc:
            return ToolResult(
                tool_call_id=tool_call.id,
                output="",
                error=str(exc),
            )
