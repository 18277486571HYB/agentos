"""Plugin 和 Skill 领域实体：平台能力扩展的核心模型。

规则：只依赖 stdlib 和纯类型，禁止引入框架或基础设施依赖。
不变量：
  - Plugin.id 和 tenant_id 在整个生命周期内不变。
  - 已发布版本的 manifest_hash 不可修改，确保签名不被篡改。
  - 禁用（DISABLED）的 Plugin 不能被 AgentRevision 安装。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

# 随代码发布的内置插件命名空间：只有这些插件由系统预装、不可卸载。
# 平台租户（__platform__）里允许存在管理员上传的第三方插件，不能一概保护。
BUILTIN_MANIFEST_PREFIX = "com.chatmov.builtin."


class PluginStatus(StrEnum):
    """Plugin 生命周期状态。"""

    PENDING_REVIEW = "pending_review"  # 等待平台审核（AGENTOS_PLUGIN_REQUIRE_REVIEW=true 时启用）
    ACTIVE = "active"  # 已上传，等待安装
    INSTALLED = "installed"  # 已安装，工具可被 Agent 调用
    DEPRECATED = "deprecated"  # 废弃中，新安装拒绝
    DISABLED = "disabled"  # 禁用终态，所有安装和调用均拒绝


class SkillStatus(StrEnum):
    """Skill 生命周期状态。"""

    DRAFT = "draft"
    ACTIVE = "active"
    DISABLED = "disabled"


@dataclass(frozen=True, slots=True)
class PluginManifest:
    """Plugin 清单：描述 Plugin 的能力、权限需求和运行时配置。

    manifest_hash 是清单内容的 SHA-256 摘要，发布后不可修改，用于完整性校验。

    ``tools`` 只含工具名（供列表、卸载时定位工具行）；``tool_definitions``
    保存上传方声明的完整定义（name / description / input_schema / risk_level），
    安装时据此生成真实 Tool。二者分离是为了兼容只认 ``tools`` 的历史数据：
    老插件 ``tool_definitions`` 为空，安装时退化为「无参数 schema」的旧行为。
    """

    name: str  # Plugin 唯一标识符（反向域名格式，如 com.chatmov.video）
    display_name: str  # 显示名称
    version: str  # 语义版本号
    description: str  # 功能描述
    tools: list[str]  # 此 Plugin 提供的工具名称列表
    required_permissions: list[str]  # 调用该插件工具所需的 AgentOS 用户权限
    entry_endpoint: str  # gRPC/HTTP 运行时端点
    manifest_hash: str  # SHA-256 内容摘要，发布后不可修改
    schema_version: int = 1
    tool_definitions: tuple[dict[str, Any], ...] = ()  # 每个工具的完整定义


@dataclass(frozen=True, slots=True)
class Plugin:
    """Platform Plugin 实体：可安装到 Agent 的能力扩展包。"""

    id: uuid.UUID
    tenant_id: str  # "__platform__" 表示平台内置插件
    manifest: PluginManifest
    status: PluginStatus
    signed_by: str | None  # 发布者签名标识，未签名时为 None
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime

    @property
    def builtin(self) -> bool:
        """是否为随代码发布的内置插件（不可卸载）。"""
        return self.tenant_id == "__platform__" and self.manifest.name.startswith(
            BUILTIN_MANIFEST_PREFIX
        )

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        manifest: PluginManifest,
        metadata: dict[str, Any] | None = None,
    ) -> Plugin:
        """创建插件，初始状态为 PENDING_REVIEW（保留供审核流程使用）。"""
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            manifest=manifest,
            status=PluginStatus.PENDING_REVIEW,
            signed_by=None,
            metadata=metadata or {},
            created_at=now,
            updated_at=now,
        )

    @classmethod
    def create_active(
        cls,
        *,
        tenant_id: str,
        manifest: PluginManifest,
        metadata: dict[str, Any] | None = None,
    ) -> Plugin:
        """创建插件，初始状态直接为 ACTIVE（无审核流程，管理员上传场景使用）。"""
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            manifest=manifest,
            status=PluginStatus.ACTIVE,
            signed_by=None,
            metadata=metadata or {},
            created_at=now,
            updated_at=now,
        )

    def approve(self) -> Plugin:
        """审批通过（PENDING_REVIEW → ACTIVE），审批后才能安装。"""
        if self.status != PluginStatus.PENDING_REVIEW:
            raise PluginStatusError(
                f"Plugin {self.id} 当前状态为 {self.status}，只有 PENDING_REVIEW 状态的插件可以审批"
            )
        return Plugin(
            id=self.id,
            tenant_id=self.tenant_id,
            manifest=self.manifest,
            status=PluginStatus.ACTIVE,
            signed_by=self.signed_by,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

    def install(self) -> Plugin:
        """安装插件（ACTIVE → INSTALLED），安装后工具可被 Agent 调用。"""
        if self.status != PluginStatus.ACTIVE:
            raise PluginStatusError(
                f"Plugin {self.id} 当前状态为 {self.status}，只有 ACTIVE 状态的插件可以安装"
            )
        return Plugin(
            id=self.id,
            tenant_id=self.tenant_id,
            manifest=self.manifest,
            status=PluginStatus.INSTALLED,
            signed_by=self.signed_by,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

    def uninstall(self) -> Plugin:
        """卸载插件（INSTALLED → ACTIVE），卸载后工具不可再调用。"""
        if self.status != PluginStatus.INSTALLED:
            raise PluginStatusError(
                f"Plugin {self.id} 当前状态为 {self.status}，只有 INSTALLED 状态的插件可以卸载"
            )
        return Plugin(
            id=self.id,
            tenant_id=self.tenant_id,
            manifest=self.manifest,
            status=PluginStatus.ACTIVE,
            signed_by=self.signed_by,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

    def disable(self) -> Plugin:
        """禁用 Plugin，终态不可恢复。"""
        if self.status == PluginStatus.DISABLED:
            raise PluginStatusError(f"Plugin {self.id} 已处于 DISABLED 终态")
        return Plugin(
            id=self.id,
            tenant_id=self.tenant_id,
            manifest=self.manifest,
            status=PluginStatus.DISABLED,
            signed_by=self.signed_by,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

    @property
    def is_installable(self) -> bool:
        return self.status == PluginStatus.ACTIVE


@dataclass(frozen=True, slots=True)
class Skill:
    """Skill 实体：可复用的 Agent 行为模板（Prompt + Tool 组合）。

    Skill 不执行代码，只是 instructions 和工具配置的预设；
    AgentRevision 引用 Skill 时将其 instructions 注入系统提示词。
    """

    id: uuid.UUID
    tenant_id: str
    name: str  # Skill 标识符
    display_name: str
    description: str
    instructions: str  # 注入 Agent 系统提示词的内容
    tool_names: tuple[str, ...]  # 此 Skill 激活的工具列表
    version: str
    status: SkillStatus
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
        instructions: str,
        tool_names: list[str] | None = None,
        version: str = "1.0.0",
        metadata: dict[str, Any] | None = None,
    ) -> Skill:
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            name=name,
            display_name=display_name,
            description=description,
            instructions=instructions,
            tool_names=tuple(tool_names or []),
            version=version,
            status=SkillStatus.DRAFT,
            metadata=metadata or {},
            created_at=now,
            updated_at=now,
        )


class PluginStatusError(Exception):
    """Plugin 状态迁移不合法时抛出。"""
