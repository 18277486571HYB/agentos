"""``skills.load`` / ``skills.read_resource``：Skill 正文与资源的按需加载。

与 ``skills.search`` 的分工：search 返回轻量索引，这里返回完整内容。
两条硬边界：

- **加载前重新校验**：Skill 是否属于当前租户/平台、是否 ACTIVE、是否在
  Session 的 skill_names 范围内——不能只信任 search 的返回结果，
  模型传入任意 name 都必须过同一道闸。
- **不可变版本锚点**：加载结果记录 version 与 content_hash；Task 恢复时
  EventStore 里已持久化的加载结果不被最新版覆盖，保证恢复前后行为一致。

正文/资源的实际读取经 ``DbSkillContentStore``（infrastructure/skills），
本模块只做范围校验与结果格式化。
"""

from __future__ import annotations

from typing import Any, Protocol

from agentos.domain.errors import ForbiddenError, NotFoundError
from agentos.runtime.model_gateway import ToolDefinition

SKILL_LOAD_NAME = "skills.load"
SKILL_READ_RESOURCE_NAME = "skills.read_resource"

SKILL_LOAD_DESCRIPTION = (
    "加载某个 Skill 的完整内容（工作流程与专业知识）。"
    "先用 skills.search 找到名称，再调用本工具读取；内容只对当前会话可见。"
)

SKILL_LOAD_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "name": {
            "type": "string",
            "description": "Skill 名称（skills.search 返回的 name）",
        },
    },
    "required": ["name"],
}

SKILL_READ_RESOURCE_DESCRIPTION = (
    "读取某个 Skill 的附属资源文件（参考资料、模板等文本内容）。"
    "先用 skills.load 加载正文，正文提到参考资料时再用本工具按路径读取。"
)

SKILL_READ_RESOURCE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "name": {
            "type": "string",
            "description": "Skill 名称",
        },
        "path": {
            "type": "string",
            "description": "资源相对路径（如 references/mysql-index.md）",
        },
    },
    "required": ["name", "path"],
}


class _SkillContentStorePort(Protocol):
    """Loop 侧对内容读取的最小依赖面（与 DbSkillContentStore 结构兼容）。"""

    async def load_instructions_by_name(
        self, *, name: str, tenant_id: str, version: str | None = None
    ) -> Any | None: ...

    async def list_resource_paths(
        self, *, name: str, tenant_id: str, version: str | None = None
    ) -> Any: ...

    async def read_resource(
        self, *, name: str, path: str, tenant_id: str, version: str | None = None
    ) -> tuple[Any, str]: ...


def skill_load_definition() -> ToolDefinition:
    return ToolDefinition(
        name=SKILL_LOAD_NAME,
        description=SKILL_LOAD_DESCRIPTION,
        input_schema=SKILL_LOAD_SCHEMA,
    )


def skill_read_resource_definition() -> ToolDefinition:
    return ToolDefinition(
        name=SKILL_READ_RESOURCE_NAME,
        description=SKILL_READ_RESOURCE_DESCRIPTION,
        input_schema=SKILL_READ_RESOURCE_SCHEMA,
    )


def check_in_scope(name: str, session_skill_names: frozenset[str] | None) -> None:
    """校验 Skill 是否在 Session 配置范围内；范围外即拒绝（403 语义）。

    范围未配置（None）视为「本会话未启用 Skill」，一切加载拒绝——
    与 tools.search 对空范围的处理同一立场。
    """
    if session_skill_names is None:
        raise ForbiddenError(
            "当前会话未配置 Skill 范围，无法加载 Skill", denials=(name,), source="skill_scope"
        )
    if name not in session_skill_names:
        raise ForbiddenError(
            f"Skill {name!r} 不在当前会话的 Skill 范围内", denials=(name,), source="skill_scope"
        )


def format_loaded_skill(loaded: Any) -> str:
    """把 Skill 正文渲染成给模型看的文本；版本锚点写进头部。"""
    header = f"# Skill：{loaded.display_name}（{loaded.name} v{loaded.version}）\n\n"
    return header + str(loaded.instructions)


def format_resource_content(skill_name: str, version: str, path: str, content: str) -> str:
    """资源内容渲染；同样带版本锚点。"""
    return f"# Skill 资源：{skill_name} v{version} · {path}\n\n{content}"


async def run_skill_load(
    *,
    store: _SkillContentStorePort,
    tool_call_id: str,
    name: str,
    tenant_id: str,
    session_skill_names: frozenset[str] | None,
    session_skill_versions: dict[str, str] | None = None,
) -> tuple[str, str]:
    """执行一次 skills.load：范围校验 → 读正文 → 格式化。

    返回 (输出文本, Skill 的 content_hash)；content_hash 由 Loop 写进
    TOOL_RESULT 事件 payload，恢复时锚定版本。
    Session 锚定了版本（``session_skill_versions`` 含该 name）时按版本
    精确加载——行存在即可读，管理员后续停用不影响已锚定会话。
    Skill 不存在抛 NotFoundError；范围外抛 ForbiddenError。
    """
    check_in_scope(name, session_skill_names)
    version = session_skill_versions.get(name) if session_skill_versions else None
    loaded = await store.load_instructions_by_name(name=name, tenant_id=tenant_id, version=version)
    if loaded is None:
        raise NotFoundError("Skill", name)
    return format_loaded_skill(loaded), loaded.content_hash


async def run_skill_read_resource(
    *,
    store: _SkillContentStorePort,
    tool_call_id: str,
    name: str,
    path: str,
    tenant_id: str,
    session_skill_names: frozenset[str] | None,
    session_skill_versions: dict[str, str] | None = None,
) -> tuple[str, str]:
    """执行一次 skills.read_resource：范围校验 → 读资源 → 格式化。

    版本锚定语义与 ``run_skill_load`` 相同。
    """
    check_in_scope(name, session_skill_names)
    version = session_skill_versions.get(name) if session_skill_versions else None
    skill, content = await store.read_resource(
        name=name, path=path, tenant_id=tenant_id, version=version
    )
    if skill is None:
        raise NotFoundError("Skill", name)
    return (
        format_resource_content(skill.name, skill.version, path, content),
        skill.content_hash,
    )


def format_resource_listing(listing: Any) -> str:
    """资源清单渲染：模型据此决定 read_resource 的 path。"""
    if not listing.paths:
        return f"Skill {listing.skill_name} 没有附属资源文件。"
    lines = [f"Skill {listing.skill_name} 的资源文件，用 skills.read_resource 读取："]
    lines.extend(f"- {path}" for path in listing.paths)
    return "\n".join(lines)
