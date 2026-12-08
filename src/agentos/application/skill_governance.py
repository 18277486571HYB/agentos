"""Skill 包治理：声明上限、内容完整性与资源路径校验。

与 ``plugin_governance`` 的分工：Skill 没有 MCP endpoint，不需要端点准入；
但 Skill 正文和资源会直接进入模型上下文，路径校验与体量上限必须比插件更严。
这里把「什么样的 Skill 包算合法」收敛成一条可测试的规则。

治理项：
1. 名称规范：小写字母/数字/中划线，长度上限（模型按 name 引用）。
2. 声明上限：正文字数、资源数量、资源体量、tool_names 数量。
3. 资源路径：相对路径、禁止 ``..`` 与绝对路径、禁止反斜杠、非法控制字符。
4. 包完整性：content_hash 由上传时计算，加载时不重算（DB 即权威）。
"""

from __future__ import annotations

from collections.abc import Sequence

from agentos.domain.errors import InvalidArgumentError

MAX_SKILL_NAME_CHARS = 128
MAX_SKILL_DESCRIPTION_CHARS = 2_000
# SKILL.md 作为总纲与核心 SOP 必须可完整加载；大段参考资料拆进 references/*，
# 运行期通过 skills.grep_resources 定位行号并由 skills.read_resource 分页读取。
MAX_INSTRUCTIONS_CHARS = 24_000
MAX_TOOL_NAMES = 64
MAX_RESOURCES = 64
MAX_RESOURCE_PATH_CHARS = 256
MAX_RESOURCE_CHARS = 256_000

# 名称：小写字母开头，允许数字与中划线；与目录格式（Agent Skills）的惯例一致。
_NAME_ALLOWED = "abcdefghijklmnopqrstuvwxyz0123456789-"


def validate_skill_name(name: str) -> None:
    """校验 Skill 名称；模型按名称引用，必须是稳定可读的标识符。"""
    if not name:
        raise InvalidArgumentError("Skill 缺少 name")
    if len(name) > MAX_SKILL_NAME_CHARS:
        raise InvalidArgumentError(
            f"Skill name 过长（{len(name)} 字符），上限 {MAX_SKILL_NAME_CHARS}"
        )
    if not name[0].isascii() or name[0] not in _NAME_ALLOWED or name[0].isdigit():
        raise InvalidArgumentError("Skill name 必须以小写字母开头")
    for char in name:
        if char not in _NAME_ALLOWED:
            raise InvalidArgumentError(
                f"Skill name 含非法字符 {char!r}：只允许小写字母、数字与中划线"
            )


def validate_skill_declaration(
    *,
    name: str,
    description: str,
    instructions: str,
    tool_names: Sequence[str],
    resources: Sequence[tuple[str, str]],
) -> None:
    """校验一份 Skill 声明与资源的体量与路径合法性；不合法抛 InvalidArgumentError。"""
    validate_skill_name(name)
    if len(description) > MAX_SKILL_DESCRIPTION_CHARS:
        raise InvalidArgumentError(
            f"Skill description 过长（{len(description)} 字符），上限 {MAX_SKILL_DESCRIPTION_CHARS}"
        )
    if len(instructions) > MAX_INSTRUCTIONS_CHARS:
        raise InvalidArgumentError(
            f"SKILL.md 正文过长（{len(instructions)} 字符），上限 {MAX_INSTRUCTIONS_CHARS}"
        )
    if len(tool_names) > MAX_TOOL_NAMES:
        raise InvalidArgumentError(
            f"tool_names 数量过多（{len(tool_names)} 个），上限 {MAX_TOOL_NAMES}"
        )
    if len(resources) > MAX_RESOURCES:
        raise InvalidArgumentError(f"资源文件过多（{len(resources)} 个），上限 {MAX_RESOURCES}")
    seen_paths: set[str] = set()
    for path, content in resources:
        validate_resource_path(path)
        if path in seen_paths:
            raise InvalidArgumentError(f"资源路径重复：{path}")
        seen_paths.add(path)
        if len(content) > MAX_RESOURCE_CHARS:
            raise InvalidArgumentError(
                f"资源 {path} 过大（{len(content)} 字符），上限 {MAX_RESOURCE_CHARS}"
            )


def validate_resource_path(path: str) -> None:
    """校验资源相对路径；穿越、绝对路径与反斜杠一律拒绝。

    模型通过 ``skills.read_resource`` 传路径读取内容，路径最终进 SQL 的
    ``(skill_id, path)`` 等值查询，这里在写入与读取两端同时设卡。
    """
    if not path:
        raise InvalidArgumentError("资源路径为空")
    if len(path) > MAX_RESOURCE_PATH_CHARS:
        raise InvalidArgumentError(
            f"资源路径过长（{len(path)} 字符），上限 {MAX_RESOURCE_PATH_CHARS}"
        )
    if "\\" in path:
        raise InvalidArgumentError(f"资源路径含反斜杠 {path!r}，请使用 / 分隔")
    if path.startswith("/"):
        raise InvalidArgumentError(f"资源路径是绝对路径 {path!r}，必须为包内相对路径")
    segments = path.split("/")
    if any(segment == ".." for segment in segments):
        raise InvalidArgumentError(f"资源路径包含越级段 {path!r}，不允许")
    if any(not segment for segment in segments):
        raise InvalidArgumentError(f"资源路径含空段 {path!r}")
    for char in path:
        if ord(char) < 0x20:
            raise InvalidArgumentError(f"资源路径含控制字符 {path!r}")
    if path in ("SKILL.md", "skill.md"):
        raise InvalidArgumentError("资源路径不能与 SKILL.md 同名（正文走 skills.load）")
