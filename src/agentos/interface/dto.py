"""HTTP 接口层的请求/响应 DTO，使用 Pydantic v2 定义。

规则：DTO 只依赖 stdlib 和 Pydantic，禁止引用 domain 以外的任何包。
所有字段必须提供中文 description，用于生成 OpenAPI 文档。
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from agentos.domain.artifact import Artifact, ArtifactStatus, ArtifactType
from agentos.domain.run import AgentRun, AgentStep, RunStatus, StepStatus
from agentos.domain.session import Session, SessionStatus
from agentos.domain.task import Task, TaskStatus

# ---------------------------------------------------------------------------
# 公共基础配置
# ---------------------------------------------------------------------------


class _BaseDTO(BaseModel):
    model_config = ConfigDict(frozen=True, populate_by_name=True)


# ── 商业级输入上限 ──────────────────────────────────────────────────────
# 这些是接口层的第一道上限：在解析请求体时就把明显异常的输入拒掉，
# 避免超长内容或超量工具名进入后续校验与存储。
MAX_INSTRUCTIONS_CHARS = 32_000
MAX_SESSION_TITLE_CHARS = 200
MAX_SESSION_TOOL_NAMES = 128
MAX_SESSION_SKILL_NAMES = 32


# ---------------------------------------------------------------------------
# 创建 Run 请求
# ---------------------------------------------------------------------------


class CreateRunRequest(_BaseDTO):
    """创建 AgentRun 的请求体。"""

    agent_id: str = Field(
        ...,
        min_length=1,
        max_length=256,
        description="要执行的 Agent 标识符",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="调用方附加的元数据，不参与业务逻辑",
    )


# ---------------------------------------------------------------------------
# 更新 Run 状态请求
# ---------------------------------------------------------------------------


class UpdateRunStatusRequest(_BaseDTO):
    """更新 AgentRun 状态的请求体。"""

    status: RunStatus = Field(
        ...,
        description="目标状态，可选值：running / completed / failed / cancelled",
    )


# ---------------------------------------------------------------------------
# Run 响应
# ---------------------------------------------------------------------------


class RunResponse(_BaseDTO):
    """单条 AgentRun 的响应体。"""

    id: uuid.UUID = Field(description="运行唯一标识")
    tenant_id: str = Field(description="所属租户标识")
    agent_id: str = Field(description="执行的 Agent 标识符")
    status: RunStatus = Field(description="运行当前状态")
    created_at: datetime = Field(description="创建时间（UTC）")
    updated_at: datetime = Field(description="最后更新时间（UTC）")
    finished_at: datetime | None = Field(None, description="终态时间（UTC），非终态时为 null")
    metadata: dict[str, Any] = Field(description="调用方附加的元数据")

    @classmethod
    def from_domain(cls, run: AgentRun) -> RunResponse:
        """从领域实体构建响应 DTO。"""
        return cls(
            id=run.id,
            tenant_id=run.tenant_id,
            agent_id=run.agent_id,
            status=run.status,
            created_at=run.created_at,
            updated_at=run.updated_at,
            finished_at=run.finished_at,
            metadata=run.metadata,
        )


# ---------------------------------------------------------------------------
# Step 请求 / 响应
# ---------------------------------------------------------------------------


class CreateStepRequest(_BaseDTO):
    """创建 AgentStep 的请求体。"""

    step_index: int = Field(
        ...,
        ge=0,
        description="步骤序号，同一次运行内必须唯一且从 0 递增",
    )
    input_data: str | None = Field(
        None,
        description="步骤输入数据（JSON 字符串或纯文本），可为空",
    )


class StepResponse(_BaseDTO):
    """单条 AgentStep 的响应体。"""

    id: uuid.UUID = Field(description="步骤唯一标识")
    run_id: uuid.UUID = Field(description="所属运行标识")
    tenant_id: str = Field(description="所属租户标识")
    step_index: int = Field(description="步骤序号")
    status: StepStatus = Field(description="步骤当前状态")
    created_at: datetime = Field(description="创建时间（UTC）")
    finished_at: datetime | None = Field(None, description="完成时间（UTC），未完成时为 null")
    input_data: str | None = Field(None, description="步骤输入数据")
    output_data: str | None = Field(None, description="步骤输出数据，未完成时为 null")
    error_message: str | None = Field(None, description="错误信息，无错误时为 null")

    @classmethod
    def from_domain(cls, step: AgentStep) -> StepResponse:
        """从领域实体构建响应 DTO。"""
        return cls(
            id=step.id,
            run_id=step.run_id,
            tenant_id=step.tenant_id,
            step_index=step.step_index,
            status=step.status,
            created_at=step.created_at,
            finished_at=step.finished_at,
            input_data=step.input_data,
            output_data=step.output_data,
            error_message=step.error_message,
        )


# ---------------------------------------------------------------------------
# 通用错误响应
# ---------------------------------------------------------------------------


class ErrorResponse(_BaseDTO):
    """统一错误响应体，所有 4xx / 5xx 均使用此格式。"""

    code: str = Field(description="机器可读的错误码，例如 NOT_FOUND")
    message: str = Field(description="面向调用方的中文错误描述")
    request_id: str | None = Field(None, description="请求追踪 ID，用于排查问题")


# ---------------------------------------------------------------------------
# Session 请求 / 响应
# ---------------------------------------------------------------------------


class CreateSessionRequest(_BaseDTO):
    """创建 Session 的请求体。"""

    instructions: str = Field(
        default="",
        max_length=MAX_INSTRUCTIONS_CHARS,
        description="通用 Agent 系统指令",
    )
    model_config_data: dict[str, Any] = Field(
        default_factory=dict,
        alias="model_config",
        description="模型配置，必须包含 provider 和 model",
    )
    tool_names: list[str] | None = Field(
        default=None,
        max_length=MAX_SESSION_TOOL_NAMES,
        description=(
            "可选：限定本次会话允许使用的工具子集；不传或传 null 时自动按当前用户权限"
            "挂载全部可用工具，传 [] 表示纯对话不挂工具"
        ),
    )
    skill_names: list[str] = Field(
        default_factory=list,
        max_length=MAX_SESSION_SKILL_NAMES,
        description="本次会话可发现与加载的 Skill 名称；缺省为空（不启用 Skill）",
    )
    runtime_policy: dict[str, Any] = Field(
        default_factory=dict, description="运行限制，例如 max_steps"
    )
    hooks: dict[str, Any] | None = Field(
        default=None,
        description="会话级确定性生命周期 Hook 配置（before_tool / after_tool / before_finish）",
    )
    title: str = Field(
        default="", max_length=MAX_SESSION_TITLE_CHARS, description="会话标题，可为空"
    )


class UpdateSessionConfigRequest(_BaseDTO):
    """更新 Session 运行配置的请求体，字段与创建时一致（title 不变）。"""

    instructions: str = Field(
        default="",
        max_length=MAX_INSTRUCTIONS_CHARS,
        description="通用 Agent 系统指令",
    )
    model_config_data: dict[str, Any] = Field(
        default_factory=dict,
        alias="model_config",
        description="模型配置，必须包含 provider 和 model",
    )
    tool_names: list[str] | None = Field(
        default=None,
        max_length=MAX_SESSION_TOOL_NAMES,
        description=(
            "可选：限定本次会话允许使用的工具子集；不传或传 null 时自动按当前用户权限"
            "挂载全部可用工具，传 [] 表示纯对话不挂工具"
        ),
    )
    skill_names: list[str] = Field(
        default_factory=list,
        max_length=MAX_SESSION_SKILL_NAMES,
        description="本次会话可发现与加载的 Skill 名称；缺省为空（不启用 Skill）",
    )
    runtime_policy: dict[str, Any] = Field(
        default_factory=dict, description="运行限制，例如 max_steps"
    )
    hooks: dict[str, Any] | None = Field(
        default=None,
        description="会话级确定性生命周期 Hook 配置（before_tool / after_tool / before_finish）",
    )


class SessionResponse(_BaseDTO):
    """单条 Session 的响应体。"""

    id: uuid.UUID = Field(description="Session 唯一标识")
    tenant_id: str = Field(description="所属租户标识")
    config: dict[str, Any] = Field(description="会话使用的通用 Agent 配置")
    user_id: str = Field(description="创建此 Session 的用户标识")
    title: str = Field(description="会话标题")
    status: SessionStatus = Field(description="当前状态")
    created_at: datetime = Field(description="创建时间（UTC）")
    updated_at: datetime = Field(description="最后更新时间（UTC）")

    @classmethod
    def from_domain(cls, session: Session) -> SessionResponse:
        return cls(
            id=session.id,
            tenant_id=session.tenant_id,
            config=session.config,
            user_id=session.user_id,
            title=session.title,
            status=session.status,
            created_at=session.created_at,
            updated_at=session.updated_at,
        )


# ---------------------------------------------------------------------------
# Task 请求 / 响应
# ---------------------------------------------------------------------------


class TaskResponse(_BaseDTO):
    """单条 Task 的响应体。"""

    id: uuid.UUID = Field(description="Task 唯一标识")
    tenant_id: str = Field(description="所属租户标识")
    session_id: uuid.UUID = Field(description="所属 Session 标识")
    agent_run_id: uuid.UUID | None = Field(None, description="关联的 AgentRun 标识，执行前为 null")
    status: TaskStatus = Field(description="当前状态")
    input_message: str = Field(description="用户输入消息")
    output_message: str | None = Field(None, description="最终输出，完成后赋值")
    error_message: str | None = Field(None, description="失败原因，失败后赋值")
    created_at: datetime = Field(description="创建时间（UTC）")
    updated_at: datetime = Field(description="最后更新时间（UTC）")
    finished_at: datetime | None = Field(None, description="终态时间（UTC），非终态时为 null")

    @classmethod
    def from_domain(cls, task: Task) -> TaskResponse:
        return cls(
            id=task.id,
            tenant_id=task.tenant_id,
            session_id=task.session_id,
            agent_run_id=task.agent_run_id,
            status=task.status,
            input_message=task.input_message,
            output_message=task.output_message,
            error_message=task.error_message,
            created_at=task.created_at,
            updated_at=task.updated_at,
            finished_at=task.finished_at,
        )


class ArtifactResponse(_BaseDTO):
    """模型产出的文件（会话中可预览/下载）。storage_uri 不对外暴露。"""

    id: uuid.UUID = Field(description="产物唯一标识")
    task_id: uuid.UUID = Field(description="产出该文件的 Task 标识")
    artifact_type: ArtifactType = Field(description="产物类型")
    display_name: str = Field(description="展示文件名")
    mime_type: str = Field(description="MIME 类型")
    size_bytes: int = Field(description="文件大小（字节）")
    status: ArtifactStatus = Field(description="产物状态，仅 ready 可读取")
    created_at: datetime = Field(description="创建时间（UTC）")

    @classmethod
    def from_domain(cls, artifact: Artifact) -> ArtifactResponse:
        return cls(
            id=artifact.id,
            task_id=artifact.task_id,
            artifact_type=artifact.artifact_type,
            display_name=artifact.display_name,
            mime_type=artifact.mime_type,
            size_bytes=artifact.size_bytes,
            status=artifact.status,
            created_at=artifact.created_at,
        )
