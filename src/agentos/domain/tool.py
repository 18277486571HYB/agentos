"""Tool 领域实体：Tool Registry 的核心数据模型。

规则：只依赖 stdlib 和纯类型，禁止引入框架或基础设施依赖。
不变量：
  - Tool.id 和 tenant_id 在整个生命周期内不变。
  - 已发布版本（published=True）的 schema 和 risk_level 不可修改，需通过创建新版本迭代。
  - 下线（DISABLED）的 Tool 不能被 AgentRevision 绑定，也不能被 AgentLoop 调用；
    下线是可逆运维动作（:meth:`Tool.enable` 恢复 ACTIVE），与「删除」不同。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class ToolStatus(StrEnum):
    """Tool 生命周期状态。"""

    DRAFT = "draft"          # 草稿，尚未发布
    ACTIVE = "active"        # 活跃，可被 Agent 绑定和调用
    DEPRECATED = "deprecated"  # 废弃中，已绑定的 Run 可继续，新绑定拒绝
    DISABLED = "disabled"    # 已下线，所有调用均拒绝；可通过 :meth:`Tool.enable` 恢复


class RiskLevel(StrEnum):
    """工具调用风险等级，决定是否需要 Approval 和 PolicyEngine 校验。"""

    LOW = "low"          # 只读/幂等操作，无需额外审批
    MEDIUM = "medium"    # 写操作，需 PolicyEngine 校验
    HIGH = "high"        # 高风险写操作，需人工 Approval
    CRITICAL = "critical"  # 关键操作，需双重审批和审计记录


class ToolOrigin(StrEnum):
    """工具来源，决定状态由谁驱动、能否被租户下线。"""

    BUILTIN = "builtin"    # 随代码发布的内置工具，bootstrap 幂等同步，租户不可删除
    EXTERNAL = "external"  # 租户上传插件声明的工具，随插件安装/卸载改变可用性


class ToolVisibility(StrEnum):
    """工具的可见范围，决定是否需要对用户逐个授权。

    PUBLIC 对所有租户用户可见可用；INTERNAL 默认不可见，需 os_tool_grants
    中存在 (tenant_id, user_id, tool_name) 授权行才可用（默认拒绝）。
    """

    PUBLIC = "public"
    INTERNAL = "internal"


@dataclass(frozen=True, slots=True)
class ToolSchema:
    """工具调用的 JSON Schema 定义，用于参数校验。"""

    input_schema: dict[str, Any]    # 工具输入的 JSON Schema
    output_schema: dict[str, Any]   # 工具输出的 JSON Schema（供文档和校验使用）
    version: str = "1.0.0"          # Schema 版本，发布后不可修改


@dataclass(frozen=True, slots=True)
class Tool:
    """Tool 实体：平台工具注册表中的可执行工具定义。"""

    id: uuid.UUID
    tenant_id: str           # 归属租户；平台内置工具 tenant_id 为 "__platform__"
    name: str                # 工具名称，如 "video.generate"
    display_name: str        # 显示名称
    description: str         # 工具用途描述，会注入到 Agent 的工具列表
    version: str             # 语义版本号，如 "1.2.0"
    status: ToolStatus
    risk_level: RiskLevel
    schema: ToolSchema
    runtime_endpoint: str    # gRPC / HTTP endpoint，执行时由 GrpcChannelManager 使用
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime
    # 来源：内置工具随代码发布、由 bootstrap 同步；外部工具由租户插件上传产生。
    # 默认值为 EXTERNAL，让历史调用点（未显式传入）保持插件工具语义。
    origin: ToolOrigin = ToolOrigin.EXTERNAL
    # 可见范围：INTERNAL 的工具只有被显式授权的用户才能看到并调用。
    # 默认 PUBLIC，保证存量工具升级后行为不变。
    visibility: ToolVisibility = ToolVisibility.PUBLIC

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        name: str,
        display_name: str,
        description: str,
        version: str,
        risk_level: RiskLevel,
        schema: ToolSchema,
        runtime_endpoint: str,
        metadata: dict[str, Any] | None = None,
        origin: ToolOrigin = ToolOrigin.EXTERNAL,
        visibility: ToolVisibility = ToolVisibility.PUBLIC,
    ) -> Tool:
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            name=name,
            display_name=display_name,
            description=description,
            version=version,
            status=ToolStatus.DRAFT,
            risk_level=risk_level,
            schema=schema,
            runtime_endpoint=runtime_endpoint,
            metadata=metadata or {},
            created_at=now,
            updated_at=now,
            origin=origin,
            visibility=visibility,
        )

    def _with(self, *, status: ToolStatus) -> Tool:
        return Tool(
            id=self.id,
            tenant_id=self.tenant_id,
            name=self.name,
            display_name=self.display_name,
            description=self.description,
            version=self.version,
            status=status,
            risk_level=self.risk_level,
            schema=self.schema,
            runtime_endpoint=self.runtime_endpoint,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
            origin=self.origin,
            visibility=self.visibility,
        )

    def with_visibility(self, visibility: ToolVisibility) -> Tool:
        """调整工具的可见范围；状态、schema 与其它字段保持不变。"""
        return Tool(
            id=self.id,
            tenant_id=self.tenant_id,
            name=self.name,
            display_name=self.display_name,
            description=self.description,
            version=self.version,
            status=self.status,
            risk_level=self.risk_level,
            schema=self.schema,
            runtime_endpoint=self.runtime_endpoint,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
            origin=self.origin,
            visibility=visibility,
        )

    def publish(self) -> Tool:
        """发布 Tool，状态从 DRAFT 迁移到 ACTIVE。"""
        if self.status != ToolStatus.DRAFT:
            raise ToolStatusError(f"Tool {self.id} 当前状态为 {self.status}，无法发布")
        return self._with(status=ToolStatus.ACTIVE)

    def disable(self) -> Tool:
        """下线 Tool：之后所有调用被拒绝，但可通过 :meth:`enable` 重新上线。"""
        if self.status == ToolStatus.DISABLED:
            raise ToolStatusError(f"Tool {self.id} 已处于下线状态")
        return self._with(status=ToolStatus.DISABLED)

    def enable(self) -> Tool:
        """重新上线 Tool：DISABLED → ACTIVE，恢复可调用。"""
        if self.status != ToolStatus.DISABLED:
            raise ToolStatusError(
                f"Tool {self.id} 当前状态为 {self.status}，只有已下线的工具可以重新上线"
            )
        return self._with(status=ToolStatus.ACTIVE)

    @property
    def is_callable(self) -> bool:
        """当前状态是否允许被 AgentLoop 调用。"""
        return self.status == ToolStatus.ACTIVE

    @property
    def requires_approval(self) -> bool:
        """是否需要人工 Approval 才能执行。"""
        return self.risk_level in (RiskLevel.HIGH, RiskLevel.CRITICAL)


class ToolStatusError(Exception):
    """Tool 状态迁移不合法时抛出。"""
