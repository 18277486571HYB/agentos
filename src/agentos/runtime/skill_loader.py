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

import json
from typing import Any, Protocol

from agentos.domain.errors import ForbiddenError, NotFoundError
from agentos.runtime.model_gateway import ToolDefinition

SKILL_LOAD_NAME = "skills.load"
SKILL_READ_RESOURCE_NAME = "skills.read_resource"
SKILL_GREP_RESOURCES_NAME = "skills.grep_resources"

# 单次 read_resource 输出字符硬上限（约 4k-5k tokens），防止大参考文件撑爆上下文或炸掉摘要。
MAX_READ_RESOURCE_OUTPUT_CHARS = 16_000
DEFAULT_READ_RESOURCE_MAX_LINES = 200
MAX_READ_RESOURCE_MAX_LINES = 500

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
    "先用 skills.load 加载正文与资源清单；大文件请先用 skills.grep_resources 定位行号，"
    "再用本工具按 start_line / max_lines 分页读取目标段落。"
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
        "start_line": {
            "type": "integer",
            "minimum": 1,
            "default": 1,
            "description": "起始行号（从 1 开始），用于大文件分页读取",
        },
        "max_lines": {
            "type": "integer",
            "minimum": 1,
            "maximum": MAX_READ_RESOURCE_MAX_LINES,
            "default": DEFAULT_READ_RESOURCE_MAX_LINES,
            "description": "本次最多读取的行数（受单次输出体积上限约束）",
        },
    },
    "required": ["name", "path"],
}

SKILL_GREP_RESOURCES_DESCRIPTION = (
    "在某个 Skill 的附属资源文件中按字面量关键词定位行号与上下文片段（类 grep）。"
    "当资源文件较大（数百行以上）或有多个参考文档时，先用本工具快速定位相关行号，"
    "再用 skills.read_resource 按行区间精读。"
)

SKILL_GREP_RESOURCES_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "name": {
            "type": "string",
            "description": "Skill 名称",
        },
        "query": {
            "type": "string",
            "description": "要搜索的字面量关键词（不区分大小写）",
        },
        "path_prefix": {
            "type": "string",
            "description": "可选路径前缀过滤（如 references/）",
        },
        "context_lines": {
            "type": "integer",
            "minimum": 0,
            "maximum": 5,
            "default": 2,
            "description": "每处命中前后附带的上下文行数",
        },
    },
    "required": ["name", "query"],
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

    async def grep_resources(
        self,
        *,
        name: str,
        query: str,
        tenant_id: str,
        version: str | None = None,
        path_prefix: str | None = None,
        context_lines: int = 2,
        max_matches: int = 25,
        max_chars: int = 12_000,
    ) -> tuple[Any, list[Any], bool]: ...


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


def skill_grep_resources_definition() -> ToolDefinition:
    return ToolDefinition(
        name=SKILL_GREP_RESOURCES_NAME,
        description=SKILL_GREP_RESOURCES_DESCRIPTION,
        input_schema=SKILL_GREP_RESOURCES_SCHEMA,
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


def format_loaded_skill(loaded: Any, listing: Any | None = None) -> str:
    """把 Skill 正文渲染成给模型看的文本；版本锚点写进头部，尾部附资源目录。"""
    header = f"# Skill：{loaded.display_name}（{loaded.name} v{loaded.version}）\n\n"
    body = header + str(loaded.instructions)
    if listing is not None and bool(getattr(listing, "paths", None)):
        body += "\n\n---\n\n" + format_resource_listing(listing)
    return body


def format_resource_content(
    skill_name: str,
    version: str,
    path: str,
    content: str,
    *,
    start_line: int = 1,
    max_lines: int = DEFAULT_READ_RESOURCE_MAX_LINES,
    max_chars: int = MAX_READ_RESOURCE_OUTPUT_CHARS,
) -> tuple[str, bool]:
    """资源内容渲染，返回 (格式化文本, 是否分页或截断)。

    小文件一次性返回全文；大文件或显式指定行区间时按行切片并带行号，
    严格遵守 max_chars 硬上限，尾部提示翻页参数与 skills.grep_resources。
    """
    lines = content.splitlines()
    total_lines = len(lines)
    clamped_start = max(1, start_line)
    clamped_max_lines = max(1, min(max_lines, MAX_READ_RESOURCE_MAX_LINES))

    # 小文件且未显式分页：直接原样返回全文，不强加行号噪音。
    if clamped_start == 1 and total_lines <= clamped_max_lines and len(content) <= max_chars:
        return f"# Skill 资源：{skill_name} v{version} · {path}\n\n{content}", False

    if total_lines == 0 or clamped_start > total_lines:
        return (
            f"# Skill 资源：{skill_name} v{version} · {path}\n\n"
            f"（共 {total_lines} 行，起始行 {clamped_start} 超出文件末尾）"
        ), True

    end_index = min(total_lines, clamped_start - 1 + clamped_max_lines)
    rendered_lines: list[str] = []
    used_chars = 0
    actual_end = clamped_start - 1
    hit_char_limit = False
    for idx in range(clamped_start - 1, end_index):
        numbered = f"{idx + 1}: {lines[idx]}"
        if rendered_lines and used_chars + len(numbered) + 1 > max_chars:
            hit_char_limit = True
            break
        if not rendered_lines and len(numbered) > max_chars:
            numbered = numbered[:max_chars]
            hit_char_limit = True
        rendered_lines.append(numbered)
        used_chars += len(numbered) + 1
        actual_end = idx + 1
        if hit_char_limit:
            break

    header = (
        f"# Skill 资源：{skill_name} v{version} · {path}"
        f"（第 {clamped_start}–{actual_end} 行 / 共 {total_lines} 行）\n\n"
    )
    body = "\n".join(rendered_lines)
    if actual_end < total_lines:
        footer = (
            f"\n\n[已截断：当前显示第 {clamped_start}–{actual_end} 行 / 共 {total_lines} 行；"
            f"继续阅读请传 start_line={actual_end + 1}，"
            "或用 skills.grep_resources 按关键词定位行号]"
        )
        return header + body + footer, True
    return header + body, True


async def run_skill_load(
    *,
    store: _SkillContentStorePort,
    tool_call_id: str,
    name: str,
    tenant_id: str,
    session_skill_names: frozenset[str] | None,
    session_skill_versions: dict[str, str] | None = None,
) -> tuple[str, str]:
    """执行一次 skills.load：范围校验 → 读正文 + 轻量资源目录 → 格式化。

    返回 (输出文本, Skill 的 content_hash)；content_hash 由 Loop 写进
    TOOL_RESULT 事件 payload，恢复时锚定版本。
    Session 锚定了版本（``session_skill_versions`` 含该 name）时按版本
    精确加载——行存在即可读，管理员后续停用不影响已锚定会话。
    Skill 不存在抛 NotFoundError；范围外抛 ForbiddenError。
    """
    del tool_call_id
    check_in_scope(name, session_skill_names)
    version = session_skill_versions.get(name) if session_skill_versions else None
    loaded = await store.load_instructions_by_name(name=name, tenant_id=tenant_id, version=version)
    if loaded is None:
        raise NotFoundError("Skill", name)
    listing: Any | None = None
    try:
        listing = await store.list_resource_paths(name=name, tenant_id=tenant_id, version=version)
    except Exception:
        # 轻量目录读取失败不阻断主正文加载。
        listing = None
    return format_loaded_skill(loaded, listing), loaded.content_hash


async def run_skill_read_resource(
    *,
    store: _SkillContentStorePort,
    tool_call_id: str,
    name: str,
    path: str,
    tenant_id: str,
    session_skill_names: frozenset[str] | None,
    session_skill_versions: dict[str, str] | None = None,
    start_line: int = 1,
    max_lines: int = DEFAULT_READ_RESOURCE_MAX_LINES,
) -> tuple[str, str]:
    """执行一次 skills.read_resource：范围校验 → 读资源 → 分页格式化。

    版本锚定语义与 ``run_skill_load`` 相同。
    """
    del tool_call_id
    check_in_scope(name, session_skill_names)
    version = session_skill_versions.get(name) if session_skill_versions else None
    skill, content = await store.read_resource(
        name=name, path=path, tenant_id=tenant_id, version=version
    )
    if skill is None:
        raise NotFoundError("Skill", name)
    rendered, _ = format_resource_content(
        skill.name,
        skill.version,
        path,
        content,
        start_line=start_line,
        max_lines=max_lines,
    )
    return rendered, skill.content_hash


async def run_skill_grep_resources(
    *,
    store: _SkillContentStorePort,
    tool_call_id: str,
    name: str,
    query: str,
    tenant_id: str,
    session_skill_names: frozenset[str] | None,
    session_skill_versions: dict[str, str] | None = None,
    path_prefix: str | None = None,
    context_lines: int = 2,
) -> tuple[str, str]:
    """执行一次 skills.grep_resources：范围校验 → 关键词定位 → 返回 ephemeral JSON。"""
    del tool_call_id
    check_in_scope(name, session_skill_names)
    version = session_skill_versions.get(name) if session_skill_versions else None
    skill, matches, truncated = await store.grep_resources(
        name=name,
        query=query,
        tenant_id=tenant_id,
        version=version,
        path_prefix=path_prefix,
        context_lines=context_lines,
    )
    if skill is None:
        raise NotFoundError("Skill", name)
    payload = {
        "skill": skill.name,
        "version": skill.version,
        "query": query,
        "truncated": truncated,
        "context_policy": "ephemeral",
        "matches": [
            {
                "path": match.path,
                "line_no": match.line_no,
                "snippet": match.snippet,
            }
            for match in matches
        ],
    }
    return json.dumps(payload, ensure_ascii=False), skill.content_hash


def format_resource_listing(listing: Any) -> str:
    """资源清单渲染：模型据此决定直接 read_resource 或先 grep_resources 定位。"""
    items = getattr(listing, "items", ()) or ()
    paths = getattr(listing, "paths", ()) or ()
    if not items and not paths:
        return f"Skill {listing.skill_name} 没有附属资源文件。"
    lines = [
        f"Skill {listing.skill_name} 的附属资源文件"
        "（小文件用 skills.read_resource 读取；"
        "大文件请先用 skills.grep_resources 定位行号再分页读）："
    ]
    if items:
        for meta in items:
            lines.append(f"- {meta.path}（{meta.line_count} 行，{meta.char_count} 字符）")
    else:
        lines.extend(f"- {path}" for path in paths)
    return "\n".join(lines)
