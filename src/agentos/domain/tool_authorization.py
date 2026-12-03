"""OS 基座工具授权的领域模型。

规则：只依赖 stdlib 和纯类型，禁止引入框架或基础设施依赖。
不变量：
  - 授权键是工具名而非工具 id —— 工具版本升级或内置工具重同步换 id 后授权仍然有效。
  - 用户侧权限不在这里：谁拥有哪个权限码由 chat-auth 决定，AgentOS 只存副本。
    这里只维护「工具一侧」的范围配置（限哪些部门、限哪些角色）。
  - 范围配置为空表示不限定，这是存量行为兼容的唯一来源。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum

# 授权副本按系统隔离：chat-auth 里每个应用一套角色与数据范围。
# 放在领域层，避免运行期/基础设施为了这个常量反向依赖应用层。
SYSTEM_CODE = "agentos"


class ToolGrantAction(StrEnum):
    """写入 os_tool_grant_audit 的变更类型。"""

    DEPT_SCOPE = "dept_scope"  # 调整工具的数据可见部门
    ROLE_SCOPE = "role_scope"  # 调整工具的角色范围


@dataclass(frozen=True, slots=True)
class ToolScopePair:
    """单个工具的「本侧」范围配置：限哪些角色、限哪些部门。

    空集合表示不限定（存量行为兼容的唯一来源）。进程缓存与查库路径都以
    这个形状传递工具范围，判定函数不关心数据从哪来。
    """

    role_codes: frozenset[str] = field(default_factory=frozenset)
    dept_ids: frozenset[str] = field(default_factory=frozenset)
