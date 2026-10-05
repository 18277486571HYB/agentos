"""HTTP 接口层的请求/响应 DTO，使用 Pydantic v2 定义。

规则：DTO 只依赖 stdlib 和 Pydantic，禁止引用 domain 以外的任何包。
所有字段必须提供中文 description，用于生成 OpenAPI 文档。
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from agentos.domain.agent import Agent, AgentStatus, AgentVersion, AgentVersionStatus
from agentos.domain.run import AgentRun, AgentStep, RunStatus, StepStatus
from agentos.domain.session import Session, SessionStatus
from agentos.domain.task import Task, TaskStatus

# ---------------------------------------------------------------------------
# 公共基础配置
# ---------------------------------------------------------------------------


class _BaseDTO(BaseModel):
    model_config = ConfigDict(frozen=True, populate_by_name=True)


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
# Agent 请求 / 响应
# ---------------------------------------------------------------------------


class CreateAgentRequest(_BaseDTO):
    """创建 Agent 的请求体。"""

    name: str = Field(..., min_length=1, max_length=256, description="显示名称")
    slug: str = Field(..., min_length=1, max_length=128, description="URL 安全短标识，租户内唯一")
    description: str = Field(default="", description="描述，可为空")
    default_for: str | None = Field(default=None, description="平台默认用途标识，例如 playground")


class UpdateAgentStatusRequest(_BaseDTO):
    """更新 Agent 状态的请求体。"""

    status: AgentStatus = Field(..., description="目标状态：active / archived")


class AgentResponse(_BaseDTO):
    """单条 Agent 的响应体。"""

    id: uuid.UUID = Field(description="Agent 唯一标识")
    tenant_id: str = Field(description="所属租户标识")
    name: str = Field(description="显示名称")
    slug: str = Field(description="URL 安全短标识")
    description: str = Field(description="描述")
    status: AgentStatus = Field(description="当前状态：draft / active / archived")
    created_at: datetime = Field(description="创建时间（UTC）")
    updated_at: datetime = Field(description="最后更新时间（UTC）")
    default_for: str | None = Field(default=None, description="平台默认用途标识")

    @classmethod
    def from_domain(cls, agent: Agent) -> AgentResponse:
        return cls(
            id=agent.id,
            tenant_id=agent.tenant_id,
            name=agent.name,
            slug=agent.slug,
            description=agent.description,
            status=agent.status,
            created_at=agent.created_at,
            updated_at=agent.updated_at,
            default_for=agent.default_for,
        )


# ---------------------------------------------------------------------------
# AgentVersion 请求 / 响应
# ---------------------------------------------------------------------------


class CreateAgentVersionRequest(_BaseDTO):
    """创建 AgentVersion 的请求体。"""

    instructions: str = Field(..., description="系统提示词 / Agent 行为指令")
    model_config_data: dict[str, Any] = Field(
        default_factory=dict,
        alias="model_config",
        description='模型配置，如 {"provider": "anthropic", "model": "claude-opus-5-5"}',
    )
    tool_names: list[str] = Field(default_factory=list, description="授权工具名称列表")
    skill_names: list[str] = Field(default_factory=list, description="授权 Skill 名称列表")
    permission_policy: dict[str, Any] = Field(default_factory=dict, description="权限策略")
    memory_config: dict[str, Any] = Field(default_factory=dict, description="记忆配置")
    runtime_policy: dict[str, Any] = Field(default_factory=dict, description="运行策略")
    input_schema: dict[str, Any] = Field(default_factory=dict, description="输入协议")
    output_schema: dict[str, Any] = Field(default_factory=dict, description="输出协议")
    metadata: dict[str, Any] = Field(default_factory=dict, description="调用方元数据")


class AgentVersionResponse(_BaseDTO):
    """单条 AgentVersion 的响应体。"""

    id: uuid.UUID = Field(description="版本唯一标识")
    agent_id: uuid.UUID = Field(description="所属 Agent 标识")
    tenant_id: str = Field(description="所属租户标识")
    version_number: int = Field(description="版本号，从 1 开始单调递增")
    instructions: str = Field(description="系统提示词")
    model_config_data: dict[str, Any] = Field(
        alias="model_config",
        description="模型配置",
    )
    tool_names: list[str] = Field(description="授权工具名称列表")
    skill_names: list[str] = Field(description="授权 Skill 名称列表")
    permission_policy: dict[str, Any] = Field(description="权限策略")
    memory_config: dict[str, Any] = Field(description="记忆配置")
    runtime_policy: dict[str, Any] = Field(description="运行策略")
    input_schema: dict[str, Any] = Field(description="输入协议")
    output_schema: dict[str, Any] = Field(description="输出协议")
    metadata: dict[str, Any] = Field(description="调用方元数据")
    published: bool = Field(description="是否已发布（发布后配置锁定）")
    status: AgentVersionStatus = Field(description="版本状态")
    created_at: datetime = Field(description="创建时间（UTC）")
    published_at: datetime | None = Field(None, description="发布时间（UTC）")

    @classmethod
    def from_domain(cls, version: AgentVersion) -> AgentVersionResponse:
        return cls(
            id=version.id,
            agent_id=version.agent_id,
            tenant_id=version.tenant_id,
            version_number=version.version_number,
            instructions=version.instructions,
            model_config=version.model_config,
            tool_names=list(version.tool_names),
            skill_names=list(version.skill_names),
            permission_policy=version.permission_policy,
            memory_config=version.memory_config,
            runtime_policy=version.runtime_policy,
            input_schema=version.input_schema,
            output_schema=version.output_schema,
            metadata=version.metadata,
            published=version.published,
            status=version.status,
            created_at=version.created_at,
            published_at=version.published_at,
        )


class VersionValidationResponse(_BaseDTO):
    valid: bool = Field(description="是否通过校验")
    errors: list[str] = Field(description="校验错误列表")
    version: AgentVersionResponse = Field(description="当前版本")


class EffectiveAgentConfigResponse(_BaseDTO):
    agent: dict[str, Any] = Field(description="Agent 身份")
    version: dict[str, Any] = Field(description="版本身份")
    model: dict[str, Any] = Field(description="模型配置")
    instructions: str = Field(description="系统提示词")
    tools: list[str] = Field(description="工具列表")
    skills: list[str] = Field(description="技能列表")
    permissions: dict[str, Any] = Field(description="权限策略")
    memory: dict[str, Any] = Field(description="记忆配置")
    runtime: dict[str, Any] = Field(description="运行策略")


# ---------------------------------------------------------------------------
# Session 请求 / 响应
# ---------------------------------------------------------------------------


class CreateSessionRequest(_BaseDTO):
    """创建 Session 的请求体。"""

    agent_id: uuid.UUID = Field(..., description="归属 Agent 的 UUID")
    agent_version_id: uuid.UUID = Field(..., description="绑定的已发布 AgentVersion UUID")
    title: str = Field(default="", description="会话标题，可为空")


class SessionResponse(_BaseDTO):
    """单条 Session 的响应体。"""

    id: uuid.UUID = Field(description="Session 唯一标识")
    tenant_id: str = Field(description="所属租户标识")
    agent_id: uuid.UUID = Field(description="归属 Agent 标识")
    agent_version_id: uuid.UUID = Field(description="绑定的 AgentVersion 标识")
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
            agent_id=session.agent_id,
            agent_version_id=session.agent_version_id,
            user_id=session.user_id,
            title=session.title,
            status=session.status,
            created_at=session.created_at,
            updated_at=session.updated_at,
        )


# ---------------------------------------------------------------------------
# Task 请求 / 响应
# ---------------------------------------------------------------------------


class SubmitTaskRequest(_BaseDTO):
    """向 Session 提交 Task 的请求体。"""

    input_message: str = Field(..., min_length=1, description="用户输入消息内容")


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
