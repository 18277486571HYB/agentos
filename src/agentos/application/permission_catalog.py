"""AgentOS 内部权限码与声明工具。

两类权限，命名空间分开，管理员在 chat-auth 里可以分组授权：

- 接口权限 ``agentos:api:<资源>:<动作>``：调用 AgentOS HTTP 接口所需。
- 工具权限 ``agentos:tool:<tool_name>``：Agent 执行期调用某个工具所需。工具名
  原样保留（含点号与下划线），保证权限码与注册表里的工具一一对应。

chat-auth 的资源层级是 MODULE → PAGE → ACTION，且 ACTION 必须挂在 MODULE 或
PAGE 上。接口权限按资源建成三级（``agentos:api`` → ``agentos:api:session`` →
``agentos:api:session:create``），管理员授权时可以按资源包勾选，不必逐个勾动作。
"""

from __future__ import annotations

from dataclasses import dataclass

from agentos.domain.tool_authorization import SYSTEM_CODE

# 工具权限的父级模块权限码；必须与 child 一起提交注册（同上一个批次）。
TOOL_MODULE_CODE = f"{SYSTEM_CODE}:tool"
TOOL_MODULE_NAME = "Agent 工具"

# 接口权限的根模块。
API_MODULE_CODE = f"{SYSTEM_CODE}:api"
API_MODULE_NAME = "AgentOS 接口"

# 资源 → (展示名, {动作: 展示名})。动作名同时是权限码末段。
API_RESOURCES: dict[str, tuple[str, dict[str, str]]] = {
    "session": (
        "会话",
        {
            "create": "创建会话",
            "read": "读取会话",
            "update": "修改会话配置",
            "stream": "订阅会话事件流",
        },
    ),
    "task": (
        "任务",
        {
            "create": "提交任务",
            "read": "读取任务",
            "delete": "取消任务",
        },
    ),
    "run": (
        "运行",
        {
            "create": "创建运行",
            "read": "查询运行",
            "update": "推进运行状态与步骤",
        },
    ),
    "approval": (
        "审批",
        {
            "read": "查询审批",
            "decide": "审批决策",
        },
    ),
    "artifact": (
        "产物",
        {
            "read": "读取产物",
        },
    ),
    "tool": (
        "工具管理",
        {
            "read": "查询工具",
            "update": "上下线工具",
        },
    ),
    "skill": (
        "Skill 管理",
        {
            "read": "查询 Skill",
            "update": "上传/启停/审批 Skill",
        },
    ),
    "usage": (
        "用量",
        {
            "read": "查询用量与配额",
        },
    ),
    "setting": (
        "设置",
        {
            "read": "查询设置",
            "update": "修改设置",
        },
    ),
    "sandbox": (
        "加密沙箱",
        {
            "read": "查询沙箱凭证与审计",
            "update": "管理沙箱加密凭证",
        },
    ),
}


@dataclass(frozen=True, slots=True)
class PermissionDefinition:
    code: str
    name: str
    description: str
    group: str
    parent_code: str | None = None
    resource_type: str = "ACTION"
    action: str = "USE"


# ── 工具权限 ──────────────────────────────────────────────────────────────


def tool_permission_code(tool_name: str) -> str:
    """为工具生成稳定的 AgentOS 内部权限码。"""
    return f"{SYSTEM_CODE}:tool:{tool_name}"


def tool_module_permission() -> PermissionDefinition:
    """工具权限的父级模块定义。"""
    return PermissionDefinition(
        code=TOOL_MODULE_CODE,
        name=TOOL_MODULE_NAME,
        description="AgentOS 内置与插件工具",
        group=TOOL_MODULE_NAME,
        resource_type="MODULE",
        action="",
    )


def tool_permission(tool_name: str, description: str) -> PermissionDefinition:
    return PermissionDefinition(
        code=tool_permission_code(tool_name),
        name=f"调用工具 {tool_name}",
        description=description,
        group=TOOL_MODULE_NAME,
        parent_code=TOOL_MODULE_CODE,
    )


# ── 接口权限 ──────────────────────────────────────────────────────────────


def api_permission_code(resource: str, action: str) -> str:
    """接口权限码：``agentos:api:<资源>:<动作>``。"""
    return f"{API_MODULE_CODE}:{resource}:{action}"


def api_resource_code(resource: str) -> str:
    """接口资源的 PAGE 级权限码：``agentos:api:<资源>``。"""
    return f"{API_MODULE_CODE}:{resource}"


def api_permission_definitions() -> list[PermissionDefinition]:
    """接口权限的完整定义（模块 + 每个资源 + 每个动作）。

    调用方一次性提交整组，保证父级与子级同批次注册——chat-auth 要求父权限
    在提交时已存在。
    """
    definitions = [
        PermissionDefinition(
            code=API_MODULE_CODE,
            name=API_MODULE_NAME,
            description="调用 AgentOS HTTP 接口",
            group=API_MODULE_NAME,
            resource_type="MODULE",
            action="",
        )
    ]
    for resource, (resource_name, actions) in API_RESOURCES.items():
        definitions.append(
            PermissionDefinition(
                code=api_resource_code(resource),
                name=resource_name,
                description=f"{resource_name}相关接口",
                group=API_MODULE_NAME,
                parent_code=API_MODULE_CODE,
                resource_type="PAGE",
                action="",
            )
        )
        for action, action_name in actions.items():
            definitions.append(
                PermissionDefinition(
                    code=api_permission_code(resource, action),
                    name=action_name,
                    description=f"{resource_name}：{action_name}",
                    group=API_MODULE_NAME,
                    parent_code=api_resource_code(resource),
                )
            )
    return definitions


def api_permission_definition(code: str) -> PermissionDefinition | None:
    """按权限码反查定义，供「路由声明了但目录里没有」的启动校验使用。"""
    for item in api_permission_definitions():
        if item.code == code:
            return item
    return None
