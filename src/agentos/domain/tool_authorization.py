"""OS 基座工具授权领域模型：租户内「用户 × 内部工具」的授权行与变更审计。

规则：只依赖 stdlib 和纯类型，禁止引入框架或基础设施依赖。
不变量：
  - 授权键是工具名而非工具 id —— 工具版本升级或内置工具重同步换 id 后授权仍然有效。
  - 平台哨兵租户（__platform__）不允许存在授权行：平台管理员本就应看到全部工具。
  - 判定默认拒绝：只有 visibility='public' 或本表存在 (tenant_id, user_id, tool_name)
    时才允许该用户使用该工具。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class ToolGrantAction(StrEnum):
    """写入 os_tool_grant_audit 的变更类型。"""

    GRANT = "grant"            # 授予用户某工具
    REVOKE = "revoke"          # 撤销用户某工具
    VISIBILITY = "visibility"  # 调整工具可见范围（public/internal）


@dataclass(frozen=True, slots=True)
class ToolGrant:
    """一条授权行：某租户的某用户可以调用名为 tool_name 的内部工具。"""

    tenant_id: str
    user_id: str
    tool_name: str
    granted_by: str = ""
    reason: str = ""
    created_at: datetime | None = None
