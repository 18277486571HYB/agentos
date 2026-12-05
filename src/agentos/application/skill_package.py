"""Skill 包（zip）解析：把上传的压缩包还原成可直接入库的 Skill 内容。

包结构约定（Agent Skills 目录格式，不发明新规范）：

    sql-optimization.zip
    ├── SKILL.md               # YAML Frontmatter + 正文
    ├── references/
    │   └── mysql-index.md     # 附属参考资料（文本）
    ├── assets/
    │   └── report-template.md
    └── scripts/
        └── analyze_sql.py     # 只保存，不执行

``SKILL.md`` 允许出现在压缩包根目录，或唯一的顶层目录里（GitHub 下载的
包通常带一层 ``my-skill-main/``）。

设计规则：
- **只解析、不执行**：``scripts/`` 与其它任何文件都只作为资源保存，
  AgentOS 第一版不提供 Skill 脚本执行能力。
- **不落盘**：解析在内存完成，结果交给 SkillService 入库。
- **输入不可信**：限制条目数与解压后大小（防 zip bomb），拒绝绝对路径、
  ``..`` 段与符号链接（防路径穿越）；frontmatter 手写解析，不引入
  PyYAML 直接依赖（它目前只是传递依赖）。
"""

from __future__ import annotations

import hashlib
import io
import zipfile
from dataclasses import dataclass, field
from typing import Any

from agentos.application.skill_governance import (
    MAX_RESOURCE_CHARS,
    validate_resource_path,
    validate_skill_declaration,
)
from agentos.domain.errors import InvalidArgumentError

# 上传与解压上限：Skill 是 Markdown 文本包，几 MB 已经非常宽裕。
MAX_PACKAGE_BYTES = 5 * 1024 * 1024
MAX_ENTRIES = 128
MAX_ENTRY_BYTES = 512 * 1024

SKILL_ENTRY_NAME = "skill.md"

# frontmatter 支持的值类型：字符串、字符串数组、数字、布尔。
# 手写解析只覆盖这个子集——Skill 清单不需要锚点、多行对象等高级 YAML。


@dataclass(frozen=True, slots=True)
class SkillPackage:
    """解析后的 Skill 包内容：字段与上传接口的请求体一一对应。"""

    name: str
    display_name: str
    description: str
    instructions: str
    version: str
    tool_names: list[str]
    resources: list[tuple[str, str]]  # (path, content)
    content_hash: str  # 整个包规范化内容的 SHA-256
    manifest_file: str
    ignored_files: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)


def parse_skill_package(data: bytes) -> SkillPackage:
    """解析 zip 字节流；任何不合规都抛 ``InvalidArgumentError``（含可读原因）。"""
    if not data:
        raise InvalidArgumentError("Skill 包为空")
    if len(data) > MAX_PACKAGE_BYTES:
        raise InvalidArgumentError(
            f"Skill 包过大（{len(data)} 字节），上限为 {MAX_PACKAGE_BYTES} 字节"
        )

    try:
        archive = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        raise InvalidArgumentError("不是有效的 zip 包，请检查文件是否损坏") from None

    files: dict[str, str] = {}
    ignored: list[str] = []
    with archive:
        infos = archive.infolist()
        if len(infos) > MAX_ENTRIES:
            raise InvalidArgumentError(
                f"Skill 包条目过多（{len(infos)} 个），上限为 {MAX_ENTRIES} 个"
            )
        for info in infos:
            name = _safe_entry_name(info)
            if name is None:
                continue
            if info.file_size > MAX_ENTRY_BYTES:
                raise InvalidArgumentError(
                    f"包内文件 {name} 过大（{info.file_size} 字节），"
                    f"单文件上限 {MAX_ENTRY_BYTES} 字节"
                )
            if not _is_text_entry(name):
                # 第一版只收文本资源：图片、二进制资产后续引入对象存储再放开。
                ignored.append(name)
                continue
            raw = archive.read(info)[: MAX_ENTRY_BYTES + 1]
            try:
                files[name] = raw.decode("utf-8-sig")
            except UnicodeDecodeError:
                raise InvalidArgumentError(
                    f"包内文件 {name} 不是 UTF-8 编码；第一版只支持文本资源"
                ) from None
            if len(files[name]) > MAX_RESOURCE_CHARS and name.lower() != SKILL_ENTRY_NAME:
                raise InvalidArgumentError(
                    f"资源 {name} 过大（{len(files[name])} 字符），上限 {MAX_RESOURCE_CHARS}"
                )

    skill_path = _find_skill_entry(files)
    if skill_path is None:
        raise InvalidArgumentError(
            "Skill 包缺少 SKILL.md；请把它放在压缩包根目录或唯一的顶层目录里"
        )

    # 顶层目录剥离：GitHub 下载的包带一层 `my-skill-main/`，资源路径入库时
    # 统一去掉（与插件包约定一致），资源引用（skills.read_resource）按
    # 剥离后的相对路径走。
    top_dir = ""
    if "/" in skill_path:
        top_dir = skill_path.split("/", 1)[0] + "/"
    files = {
        path[len(top_dir) :]: content
        for path, content in files.items()
        if not top_dir or path.startswith(top_dir)
    }
    skill_path = skill_path[len(top_dir) :]

    frontmatter, instructions = split_frontmatter(files[skill_path], skill_path)
    name = _text(frontmatter, "name")
    if not name:
        raise InvalidArgumentError(f"{skill_path} 的 frontmatter 缺少 name")
    description = _text(frontmatter, "description")
    if not description:
        raise InvalidArgumentError(
            f"{skill_path} 的 frontmatter 缺少 description（模型按它发现 Skill）"
        )

    resources = [(path, content) for path, content in sorted(files.items()) if path != skill_path]
    display_name = _text(frontmatter, "display_name", "displayName") or name
    version = _text(frontmatter, "version") or "1.0.0"
    tool_names = _string_list(frontmatter, "tools", "tool_names", "toolNames")
    validate_skill_declaration(
        name=name,
        description=description,
        instructions=instructions,
        tool_names=tool_names,
        resources=resources,
    )

    return SkillPackage(
        name=name,
        display_name=display_name,
        description=description,
        instructions=instructions,
        version=version,
        tool_names=tool_names,
        resources=resources,
        content_hash=compute_package_hash(
            name=name,
            version=version,
            display_name=display_name,
            description=description,
            tool_names=tool_names,
            instructions=instructions,
            resources=resources,
        ),
        manifest_file=skill_path,
        ignored_files=sorted(ignored),
        metadata={"package": True, "package_manifest": skill_path},
    )


def split_frontmatter(raw: str, origin: str) -> tuple[dict[str, Any], str]:
    """拆出 YAML Frontmatter 与正文；无 frontmatter 视为格式错误。

    frontmatter 是 ``---`` 包围的首段；行格式只支持 ``key: value``（值可为
    标量或 ``[a, b]`` 内联数组）。遇到超出子集的语法按原样当字符串处理，
    解析失败在字段校验阶段显式报错。
    """
    lines = raw.split("\n")
    if not lines or lines[0].strip() != "---":
        raise InvalidArgumentError(f"{origin} 缺少 YAML frontmatter（首行必须是 ---）")
    end = None
    for index in range(1, len(lines)):
        if lines[index].strip() == "---":
            end = index
            break
    if end is None:
        raise InvalidArgumentError(f"{origin} 的 frontmatter 未闭合（缺少结尾 ---）")

    frontmatter: dict[str, Any] = {}
    for line in lines[1:end]:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if ":" not in line:
            raise InvalidArgumentError(
                f"{origin} frontmatter 行不合法（应为 key: value）：{stripped!r}"
            )
        key, _, value = line.partition(":")
        key = key.strip()
        if not key:
            raise InvalidArgumentError(f"{origin} frontmatter 出现空键：{line!r}")
        frontmatter[key] = _parse_scalar(value.strip())
    instructions = "\n".join(lines[end + 1 :]).strip()
    return frontmatter, instructions


def compute_package_hash(
    *,
    name: str,
    version: str,
    display_name: str,
    description: str,
    tool_names: list[str],
    instructions: str,
    resources: list[tuple[str, str]],
) -> str:
    """按规范化内容计算 SHA-256；同名同版本的包内容一致则摘要一致。

    覆盖完整 manifest（display_name / description / tool_names 在内），
    改描述或工具推荐也会改变摘要——它是包完整性锚点，不只是正文摘要。
    """
    digest = hashlib.sha256()
    for scalar in (name, version, display_name, description):
        digest.update(scalar.encode("utf-8"))
        digest.update(b"\x00")
    for tool_name in tool_names:
        digest.update(tool_name.encode("utf-8"))
        digest.update(b"\x00")
    digest.update(instructions.encode("utf-8"))
    for path, content in sorted(resources):
        digest.update(b"\x00")
        digest.update(path.encode("utf-8"))
        digest.update(b"\x00")
        digest.update(content.encode("utf-8"))
    return digest.hexdigest()


def _safe_entry_name(info: zipfile.ZipInfo) -> str | None:
    """规范化条目名；目录、危险路径与符号链接返回 None 跳过（或抛错）。"""
    raw = info.filename.replace("\\", "/")
    if info.is_dir() or not raw.strip():
        return None
    if (info.external_attr >> 16) & 0o170000 == 0o120000:
        raise InvalidArgumentError(f"Skill 包包含符号链接 {info.filename}，不允许")
    if raw.startswith("/") or (len(raw) > 1 and raw[1] == ":"):
        raise InvalidArgumentError(f"Skill 包包含绝对路径 {info.filename}，不允许")
    segments = [segment for segment in raw.split("/") if segment not in ("", ".")]
    if any(segment == ".." for segment in segments):
        raise InvalidArgumentError(f"Skill 包包含越级路径 {info.filename}，不允许")
    normalized = "/".join(segments)
    # 解析阶段的路径校验与管理 API 的读取校验共用同一条规则。
    validate_resource_path(normalized) if normalized.lower() != SKILL_ENTRY_NAME else None
    return normalized


def _is_text_entry(name: str) -> bool:
    """第一版只收文本资源；扩展名白名单外的文件忽略并记录。"""
    text_exts = (
        ".md",
        ".markdown",
        ".txt",
        ".json",
        ".yaml",
        ".yml",
        ".csv",
        ".py",
        ".sh",
        ".sql",
        ".xml",
        ".html",
    )
    return name.lower().endswith(text_exts)


def _find_skill_entry(files: dict[str, str]) -> str | None:
    """定位 SKILL.md：根目录优先，其次唯一顶层目录里层级最浅的一个。"""
    matches = [path for path in files if path.lower().rsplit("/", 1)[-1] == SKILL_ENTRY_NAME]
    if not matches:
        return None
    matches.sort(key=lambda path: (path.count("/"), path))
    return matches[0]


def _text(payload: dict[str, Any], *keys: str) -> str:
    for key in keys:
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def _string_list(payload: dict[str, Any], *keys: str) -> list[str]:
    for key in keys:
        value = payload.get(key)
        if isinstance(value, list):
            items = [str(item).strip() for item in value if str(item).strip()]
            if items:
                return items
    return []


def _parse_scalar(raw: str) -> Any:
    """解析 frontmatter 标量：内联数组 / 布尔 / 数字 / 字符串。"""
    if raw.startswith("[") and raw.endswith("]"):
        inner = raw[1:-1].strip()
        if not inner:
            return []
        return [item.strip().strip("'\"") for item in inner.split(",") if item.strip()]
    if raw.lower() in ("true", "false"):
        return raw.lower() == "true"
    if raw.startswith(('"', "'")) and raw.endswith(raw[0]) and len(raw) >= 2:
        return raw[1:-1]
    try:
        return int(raw)
    except ValueError:
        return raw
