"""插件包（zip）解析单元测试。

覆盖：
1. 合法包：根目录清单 + tools/ 目录下的单工具文件合并。
2. 清单文件包裹在唯一顶层目录（GitHub 下载包）时也能定位。
3. 字段同时接受 snake_case 与 camelCase；风险等级非法时回落 low。
4. 清单内联工具与 tools/*.json 同名时，以内联为准。
5. 非 JSON 文件（README 等）记入 ignored_files，不报错。
6. 各类非法输入给出可读原因：空包、非 zip、缺清单、坏 JSON、无工具。
7. 安全边界：包大小、条目数、单文件大小、绝对路径、``..``、符号链接。

全部在内存构造 zip，不落盘、不连数据库。
"""

from __future__ import annotations

import io
import json
import zipfile
from typing import Any

import pytest

from agentos.application.plugin_package import (
    MAX_ENTRIES,
    MAX_ENTRY_BYTES,
    MAX_PACKAGE_BYTES,
    parse_plugin_package,
)
from agentos.domain.errors import InvalidArgumentError
from agentos.domain.tool import RiskLevel


def _zip(entries: dict[str, Any], *, symlinks: tuple[str, ...] = ()) -> bytes:
    """按路径→内容构造 zip；dict/list 自动序列化为 JSON。"""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for path, content in entries.items():
            data = content if isinstance(content, bytes) else json.dumps(content).encode()
            archive.writestr(path, data)
        for path in symlinks:
            info = zipfile.ZipInfo(path)
            info.external_attr = (0o120777 & 0xFFFF) << 16
            archive.writestr(info, b"/tmp/target")
    return buffer.getvalue()


def _manifest(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "name": "com.example.demo",
        "display_name": "示例插件",
        "version": "2.1.0",
        "description": "演示用",
        "entry_endpoint": "https://demo:50051",
        "tools": [
            {
                "name": "demo.echo",
                "description": "回显",
                "input_schema": {"type": "object", "properties": {"text": {"type": "string"}}},
                "risk_level": "medium",
            }
        ],
    }
    payload.update(overrides)
    return payload


def test_parses_manifest_and_tools_directory() -> None:
    data = _zip(
        {
            "plugin.json": _manifest(),
            "tools/extra.json": {
                "name": "demo.extra",
                "description": "额外工具",
                "input_schema": {"type": "object"},
            },
            "README.md": b"# demo",
        }
    )

    package = parse_plugin_package(data)

    assert package.manifest_name == "com.example.demo"
    assert package.display_name == "示例插件"
    assert package.version == "2.1.0"
    assert package.entry_endpoint == "https://demo:50051"
    assert package.manifest_file == "plugin.json"
    assert package.tool_names() == ["demo.echo", "demo.extra"]
    assert package.ignored_files == ["README.md"]
    echo = package.tools[0]
    assert echo["risk_level"] == RiskLevel.MEDIUM.value
    assert echo["input_schema"]["properties"]["text"]["type"] == "string"


def test_finds_manifest_inside_single_top_directory() -> None:
    data = _zip({"demo-main/plugin.json": _manifest(name="com.example.nested")})

    package = parse_plugin_package(data)

    assert package.manifest_name == "com.example.nested"
    assert package.manifest_file == "demo-main/plugin.json"


def test_accepts_camel_case_and_manifest_json_name() -> None:
    data = _zip(
        {
            "manifest.json": {
                "manifestName": "com.example.camel",
                "displayName": "驼峰插件",
                "entryEndpoint": "inprocess://camel",
                "requiredScopes": ["demo.read", ""],
                "tools": [
                    {
                        "toolName": "camel.ping",
                        "inputSchema": {"type": "object"},
                        "riskLevel": "bogus",
                    }
                ],
            }
        }
    )

    package = parse_plugin_package(data)

    assert package.manifest_name == "com.example.camel"
    assert package.display_name == "驼峰插件"
    assert package.entry_endpoint == "inprocess://camel"
    assert package.required_scopes == ["demo.read"]
    assert package.tools[0]["name"] == "camel.ping"
    assert package.tools[0]["risk_level"] == RiskLevel.LOW.value


def test_inline_tool_wins_over_tools_directory() -> None:
    data = _zip(
        {
            "plugin.json": _manifest(),
            "tools/echo.json": {"name": "demo.echo", "description": "目录里的版本"},
            "tools/ping.json": {"name": "demo.ping"},
        }
    )

    package = parse_plugin_package(data)

    by_name = {tool["name"]: tool for tool in package.tools}
    assert by_name["demo.echo"]["description"] == "回显"
    assert "demo.ping" in by_name


def test_tools_file_may_be_an_array() -> None:
    data = _zip(
        {
            "plugin.json": _manifest(tools=[]),
            "tools/all.json": [{"name": "demo.a"}, {"name": "demo.b"}],
        }
    )

    assert parse_plugin_package(data).tool_names() == ["demo.a", "demo.b"]


def test_empty_package_rejected() -> None:
    with pytest.raises(InvalidArgumentError, match="为空"):
        parse_plugin_package(b"")


def test_non_zip_rejected() -> None:
    with pytest.raises(InvalidArgumentError, match="不是有效的 zip"):
        parse_plugin_package(b"plain text, not a zip")


def test_missing_manifest_rejected() -> None:
    with pytest.raises(InvalidArgumentError, match="缺少 plugin.json"):
        parse_plugin_package(_zip({"README.md": b"hi"}))


def test_invalid_json_reports_path_and_line() -> None:
    data = _zip({"plugin.json": b'{\n  "name": "x",\n}'})

    with pytest.raises(InvalidArgumentError, match=r"plugin\.json 不是合法 JSON（第 3 行"):
        parse_plugin_package(data)


def test_manifest_without_tools_rejected() -> None:
    with pytest.raises(InvalidArgumentError, match="未声明任何工具"):
        parse_plugin_package(_zip({"plugin.json": _manifest(tools=[])}))


def test_manifest_missing_entry_endpoint_rejected() -> None:
    payload = _manifest()
    payload.pop("entry_endpoint")

    with pytest.raises(InvalidArgumentError, match="缺少 entry_endpoint"):
        parse_plugin_package(_zip({"plugin.json": payload}))


def test_oversized_package_rejected() -> None:
    with pytest.raises(InvalidArgumentError, match="插件包过大"):
        parse_plugin_package(b"x" * (MAX_PACKAGE_BYTES + 1))


def test_too_many_entries_rejected() -> None:
    entries = {"plugin.json": _manifest()}
    entries.update(
        {f"tools/t{index}.json": {"name": f"demo.t{index}"} for index in range(MAX_ENTRIES)}
    )

    with pytest.raises(InvalidArgumentError, match="条目过多"):
        parse_plugin_package(_zip(entries))


def test_oversized_entry_rejected() -> None:
    payload = _manifest()
    payload["description"] = "x" * (MAX_ENTRY_BYTES + 1)

    with pytest.raises(InvalidArgumentError, match="单文件上限"):
        parse_plugin_package(_zip({"plugin.json": payload}))


def test_path_traversal_rejected() -> None:
    with pytest.raises(InvalidArgumentError, match="越级路径"):
        parse_plugin_package(_zip({"plugin.json": _manifest(), "../../evil.json": {}}))


def test_absolute_path_rejected() -> None:
    with pytest.raises(InvalidArgumentError, match="绝对路径"):
        parse_plugin_package(_zip({"plugin.json": _manifest(), "/etc/evil.json": {}}))


def test_symlink_rejected() -> None:
    with pytest.raises(InvalidArgumentError, match="符号链接"):
        parse_plugin_package(_zip({"plugin.json": _manifest()}, symlinks=("tools/link.json",)))
