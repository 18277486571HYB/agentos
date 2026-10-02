"""Tool 领域实体：Tool Registry 的核心数据模型。

规则：只依赖 stdlib 和纯类型，禁止引入框架或基础设施依赖。
不变量：
  - Tool.id 和 tenant_id 在整个生命周期内不变。
  - 已发布版本（published=True）的 schema 和 risk_level 不可修改，需通过创建新版本迭代。
  - 禁用（DISABLED）的 Tool 不能被 AgentRevision 绑定，也不能被 AgentLoop 调用。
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
    DISABLED = "disabled"    # 禁用终态，所有调用均拒绝


class RiskLevel(StrEnum):
    """工具调用风险等级，决定是否需要 Approval 和 PolicyEngine 校验。"""

    LOW = "low"          # 只读/幂等操作，无需额外审批
    MEDIUM = "medium"    # 写操作，需 PolicyEngine 校验
    HIGH = "high"        # 高风险写操作，需人工 Approval
    CRITICAL = "critical"  # 关键操作，需双重审批和审计记录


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
        )

    def publish(self) -> Tool:
        """发布 Tool，状态从 DRAFT 迁移到 ACTIVE。"""
        if self.status != ToolStatus.DRAFT:
            raise ToolStatusError(f"Tool {self.id} 当前状态为 {self.status}，无法发布")
        return Tool(
            id=self.id,
            tenant_id=self.tenant_id,
            name=self.name,
            display_name=self.display_name,
            description=self.description,
            version=self.version,
            status=ToolStatus.ACTIVE,
            risk_level=self.risk_level,
            schema=self.schema,
            runtime_endpoint=self.runtime_endpoint,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

    def disable(self) -> Tool:
        """禁用 Tool，所有后续调用均被拒绝。"""
        if self.status == ToolStatus.DISABLED:
            raise ToolStatusError(f"Tool {self.id} 已处于 DISABLED 终态")
        return Tool(
            id=self.id,
            tenant_id=self.tenant_id,
            name=self.name,
            display_name=self.display_name,
            description=self.description,
            version=self.version,
            status=ToolStatus.DISABLED,
            risk_level=self.risk_level,
            schema=self.schema,
            runtime_endpoint=self.runtime_endpoint,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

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
