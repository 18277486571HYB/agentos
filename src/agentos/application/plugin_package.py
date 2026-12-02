"""插件包（zip）解析：把上传的压缩包还原成一份可直接入库的插件清单。

包结构约定（两者都接受，`plugin.json` 与 `manifest.json` 等价）：

    my-plugin.zip
    ├── plugin.json          # 清单：name / version / entry_endpoint / tools ...
    └── tools/
        ├── echo.reply.json  # 可选：单工具定义（对象或对象数组）
        └── echo.ping.json

`plugin.json` 允许出现在压缩包根目录，或唯一的顶层目录里（从 GitHub
下载的包通常带一层 `my-plugin-main/`）。

设计规则：
- **只解析、不执行**：包里的代码一律不运行。AgentOS 的插件是可调用能力的
  声明（工具 schema + 运行时端点），执行发生在 `inprocess://` 或外部
  MCP 服务里，不在解析进程内。
- **不落盘**：整个解析在内存完成，解析结果交给 PluginService 入库；压缩包
  本身不保存。
- **输入不可信**：限制条目数与解压后大小（防 zip bomb），拒绝绝对路径、
  ``..`` 段与符号链接（防路径穿越），只读取 JSON 文件。

清单字段同时接受 snake_case 与 camelCase，写包的人不必猜是哪一种。
"""

from __future__ import annotations

import io
import json
import zipfile
from dataclasses import dataclass, field
from typing import Any

from agentos.domain.errors import InvalidArgumentError
from agentos.domain.tool import RiskLevel

# 上传与解压上限：插件包是声明文件，几 MB 已经非常宽裕。
MAX_PACKAGE_BYTES = 5 * 1024 * 1024
MAX_ENTRIES = 256
MAX_ENTRY_BYTES = 1024 * 1024

_MANIFEST_NAMES = ("plugin.json", "manifest.json")
_TOOL_NAME_KEYS = ("name", "tool_name", "toolName")
_RISK_LEVELS = {level.value for level in RiskLevel}


@dataclass(frozen=True, slots=True)
class PluginPackage:
    """解析后的插件包内容：字段与上传接口的请求体一一对应。"""

    manifest_name: str
    display_name: str
    version: str
    description: str
    entry_endpoint: str
    required_permissions: list[str]
    tools: list[dict[str, Any]]
    manifest_file: str
    ignored_files: list[str] = field(default_factory=list)

    def tool_names(self) -> list[str]:
        return [str(tool["name"]) for tool in self.tools]


def parse_plugin_package(data: bytes) -> PluginPackage:
    """解析 zip 字节流；任何不合规都抛 ``InvalidArgumentError``（含可读原因）。"""
    if not data:
        raise InvalidArgumentError("插件包为空")
    if len(data) > MAX_PACKAGE_BYTES:
        raise InvalidArgumentError(
            f"插件包过大（{len(data)} 字节），上限为 {MAX_PACKAGE_BYTES} 字节"
        )

    try:
        archive = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        raise InvalidArgumentError("不是有效的 zip 包，请检查文件是否损坏") from None

    with archive:
        infos = archive.infolist()
        if len(infos) > MAX_ENTRIES:
            raise InvalidArgumentError(
                f"插件包条目过多（{len(infos)} 个），上限为 {MAX_ENTRIES} 个"
            )
        files: dict[str, bytes] = {}
        ignored: list[str] = []
        for info in infos:
            name = _safe_entry_name(info)
            if name is None:
                continue
            if info.file_size > MAX_ENTRY_BYTES:
                raise InvalidArgumentError(
                    f"包内文件 {name} 过大（{info.file_size} 字节），单文件上限 "
                    f"{MAX_ENTRY_BYTES} 字节"
                )
            if not name.lower().endswith(".json"):
                ignored.append(name)
                continue
            with archive.open(info) as handle:
                files[name] = handle.read(MAX_ENTRY_BYTES + 1)

    manifest_path = _find_manifest(files)
    if manifest_path is None:
        raise InvalidArgumentError(
            "插件包缺少 plugin.json（或 manifest.json）；请把它放在压缩包根目录或唯一的顶层目录里"
        )

    manifest = _load_json(files[manifest_path], manifest_path)
    if not isinstance(manifest, dict):
        raise InvalidArgumentError(f"{manifest_path} 必须是 JSON 对象")

    name = _text(manifest, "name", "manifest_name", "manifestName")
    if not name:
        raise InvalidArgumentError(f"{manifest_path} 缺少插件标识 name（反向域名格式）")
    entry_endpoint = _text(manifest, "entry_endpoint", "entryEndpoint", "endpoint")
    if not entry_endpoint:
        raise InvalidArgumentError(
            f"{manifest_path} 缺少 entry_endpoint；内置工具写 inprocess://name，"
            "外部 MCP 插件写 https://host/path"
        )

    tools = _merge_tools(manifest, files, manifest_path)
    if not tools:
        raise InvalidArgumentError(
            f"{manifest_path} 未声明任何工具；请在 tools 字段里列出，"
            "或在 tools/ 目录下放每个工具的 JSON"
        )

    return PluginPackage(
        manifest_name=name,
        display_name=_text(manifest, "display_name", "displayName") or name,
        version=_text(manifest, "version") or "1.0.0",
        description=_text(manifest, "description"),
        entry_endpoint=entry_endpoint,
        required_permissions=_string_list(manifest, "required_permissions", "requiredPermissions"),
        tools=tools,
        manifest_file=manifest_path,
        ignored_files=sorted(ignored),
    )


def _safe_entry_name(info: zipfile.ZipInfo) -> str | None:
    """规范化条目名；目录、危险路径与符号链接返回 None 跳过。"""
    raw = info.filename.replace("\\", "/")
    if info.is_dir() or not raw.strip():
        return None
    # 符号链接的压缩属性高 16 位是 Unix mode，0o120000 即 symlink。
    if (info.external_attr >> 16) & 0o170000 == 0o120000:
        raise InvalidArgumentError(f"插件包包含符号链接 {info.filename}，不允许")
    if raw.startswith("/") or (len(raw) > 1 and raw[1] == ":"):
        raise InvalidArgumentError(f"插件包包含绝对路径 {info.filename}，不允许")
    segments = [segment for segment in raw.split("/") if segment not in ("", ".")]
    if any(segment == ".." for segment in segments):
        raise InvalidArgumentError(f"插件包包含越级路径 {info.filename}，不允许")
    return "/".join(segments)


def _find_manifest(files: dict[str, bytes]) -> str | None:
    """定位清单文件：根目录优先，其次层级最浅的一个。"""
    matches = [path for path in files if path.rsplit("/", 1)[-1] in _MANIFEST_NAMES]
    if not matches:
        return None
    matches.sort(key=lambda path: (path.count("/"), path))
    return matches[0]


def _load_json(raw: bytes, path: str) -> Any:
    try:
        return json.loads(raw.decode("utf-8-sig"))
    except UnicodeDecodeError:
        raise InvalidArgumentError(f"{path} 不是 UTF-8 编码") from None
    except json.JSONDecodeError as exc:
        raise InvalidArgumentError(
            f"{path} 不是合法 JSON（第 {exc.lineno} 行：{exc.msg}）"
        ) from None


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
            return [str(item).strip() for item in value if str(item).strip()]
    return []


def _merge_tools(
    manifest: dict[str, Any], files: dict[str, bytes], manifest_path: str
) -> list[dict[str, Any]]:
    """清单内联的 tools 与 tools/*.json 合并；同名以清单内联为准。"""
    raw_tools = manifest.get("tools")
    merged: dict[str, dict[str, Any]] = {}

    if isinstance(raw_tools, list):
        for item in raw_tools:
            tool = _normalize_tool(item, f"{manifest_path} 的 tools")
            if tool is not None:
                merged[tool["name"]] = tool
    elif raw_tools is not None:
        raise InvalidArgumentError(f"{manifest_path} 的 tools 必须是数组")

    for path in sorted(files):
        if not path.lower().endswith(".json"):
            continue
        if path.rsplit("/", 1)[-1] in _MANIFEST_NAMES:
            continue
        if "/tools/" not in f"/{path}":
            continue
        payload = _load_json(files[path], path)
        items = payload if isinstance(payload, list) else [payload]
        for item in items:
            tool = _normalize_tool(item, path)
            if tool is not None and tool["name"] not in merged:
                merged[tool["name"]] = tool

    return list(merged.values())


def _normalize_tool(raw: Any, origin: str) -> dict[str, Any] | None:
    if not isinstance(raw, dict):
        raise InvalidArgumentError(f"{origin} 里的工具定义必须是 JSON 对象")
    name = ""
    for key in _TOOL_NAME_KEYS:
        value = raw.get(key)
        if isinstance(value, str) and value.strip():
            name = value.strip()
            break
    if not name:
        raise InvalidArgumentError(f"{origin} 里有工具缺少 name")

    schema = raw.get("input_schema", raw.get("inputSchema"))
    if schema is None:
        schema = {}
    if not isinstance(schema, dict):
        raise InvalidArgumentError(f"工具 {name} 的 input_schema 必须是 JSON 对象")

    risk = str(raw.get("risk_level", raw.get("riskLevel", "")) or "").strip().lower()
    return {
        "name": name,
        "description": str(raw.get("description") or ""),
        "input_schema": schema,
        "risk_level": risk if risk in _RISK_LEVELS else RiskLevel.LOW.value,
    }
