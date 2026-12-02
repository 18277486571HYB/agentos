"""插件生产级治理：端点准入、声明上限与清单完整性校验。

为什么需要这一层：插件上传是平台管理员动作，但 `entry_endpoint` 由上传方
任意声明。若不校验，一个 `https://127.0.0.1:6379` 或云元数据地址就能让
Worker 去连接内网服务（SSRF / 内网横向）；一个外部插件声明 `inprocess://`
还可能和内置工具发生名称碰撞、借道基座能力执行。这里把「什么端点算合法」
收敛成一条可测试的规则，而不是散落在路由与服务里。

治理项：

1. **端点 scheme 白名单**：只接受 ``inprocess://`` / ``http://`` / ``https://``。
   外部插件是 MCP Streamable HTTP 服务端，因此只接受 HTTP(S)。
2. **``inprocess://`` 仅限平台租户**：内置工具由代码发布，外部插件不能声明。
3. **外部端点不得指向本机/私网**：除非显式配置在 allowlist 中。
4. **声明上限**：工具数量、名称/描述长度、schema 体积、scope 数量。
5. **清单完整性**：安装时重算 manifest_hash，与上传时记录的值比对。
"""

from __future__ import annotations

import hashlib
import ipaddress
import json
from collections.abc import Collection, Mapping, Sequence
from typing import Any
from urllib.parse import urlsplit

from agentos.domain.errors import InvalidArgumentError

# 声明上限：插件是「能力声明」，不是数据仓库。上限取足够覆盖真实插件、
# 又明显低于可造成资源事故的规模。
MAX_PLUGIN_TOOLS = 64
MAX_TOOL_NAME_CHARS = 128
MAX_TOOL_DESCRIPTION_CHARS = 2_000
MAX_TOOL_SCHEMA_BYTES = 32 * 1024
MAX_REQUIRED_SCOPES = 64
MAX_SCOPE_CHARS = 200
MAX_MANIFEST_NAME_CHARS = 200
MAX_ENTRY_ENDPOINT_CHARS = 512

_ALLOWED_SCHEMES = frozenset({"inprocess", "http", "https"})
_PLATFORM_TENANT_ID = "__platform__"
_LOCAL_HOSTNAMES = frozenset({"localhost", "localhost.localdomain", "ip6-localhost"})


def compute_manifest_hash(
    *,
    manifest_name: str,
    version: str,
    tool_definitions: Sequence[Mapping[str, Any]],
    entry_endpoint: str,
) -> str:
    """与上传时一致的方式计算清单摘要；安装时用它验证声明未被篡改。"""
    payload = json.dumps(
        {
            "name": manifest_name,
            "version": version,
            "tools": list(tool_definitions),
            "entry_endpoint": entry_endpoint,
        },
        sort_keys=True,
    ).encode()
    return hashlib.sha256(payload).hexdigest()


def validate_plugin_declaration(
    *,
    tenant_id: str,
    manifest_name: str,
    entry_endpoint: str,
    tool_definitions: Sequence[Mapping[str, Any]],
    required_permissions: Sequence[str],
    endpoint_allowlist: Collection[str] = (),
) -> None:
    """校验一次插件上传的全部声明；不合法时抛 ``InvalidArgumentError``。"""
    if not manifest_name.strip():
        raise InvalidArgumentError("插件标识 manifest_name 不能为空")
    if len(manifest_name) > MAX_MANIFEST_NAME_CHARS:
        raise InvalidArgumentError(
            f"插件标识过长（{len(manifest_name)} 字符），上限 {MAX_MANIFEST_NAME_CHARS}"
        )

    validate_entry_endpoint(
        entry_endpoint,
        tenant_id=tenant_id,
        endpoint_allowlist=endpoint_allowlist,
    )

    # 外部 MCP 插件的工具清单在安装时由服务端 tools/list 提供，上传阶段可以
    # 完全不声明工具；inprocess:// 由代码发布，必须显式声明。
    if not tool_definitions and urlsplit(entry_endpoint).scheme.lower() == "inprocess":
        raise InvalidArgumentError("内置插件必须声明至少一个工具")
    if len(tool_definitions) > MAX_PLUGIN_TOOLS:
        raise InvalidArgumentError(
            f"插件声明的工具过多（{len(tool_definitions)} 个），上限 {MAX_PLUGIN_TOOLS} 个"
        )

    seen: set[str] = set()
    for tool in tool_definitions:
        name = str(tool.get("name") or "").strip()
        if not name:
            raise InvalidArgumentError("工具定义缺少 name")
        if name in seen:
            raise InvalidArgumentError(f"插件内工具名重复：{name}")
        seen.add(name)
        if len(name) > MAX_TOOL_NAME_CHARS:
            raise InvalidArgumentError(
                f"工具名过长（{len(name)} 字符），上限 {MAX_TOOL_NAME_CHARS}：{name[:32]}…"
            )
        description = str(tool.get("description") or "")
        if len(description) > MAX_TOOL_DESCRIPTION_CHARS:
            raise InvalidArgumentError(
                f"工具 {name} 的描述过长（{len(description)} 字符），"
                f"上限 {MAX_TOOL_DESCRIPTION_CHARS}"
            )
        schema = tool.get("input_schema") or {}
        if not isinstance(schema, Mapping):
            raise InvalidArgumentError(f"工具 {name} 的 input_schema 必须是 JSON 对象")
        schema_size = len(json.dumps(schema, ensure_ascii=False))
        if schema_size > MAX_TOOL_SCHEMA_BYTES:
            raise InvalidArgumentError(
                f"工具 {name} 的 input_schema 过大（{schema_size} 字节），"
                f"上限 {MAX_TOOL_SCHEMA_BYTES} 字节"
            )

    if len(required_permissions) > MAX_REQUIRED_SCOPES:
        raise InvalidArgumentError(
            f"required_permissions 过多（{len(required_permissions)} 个），"
            f"上限 {MAX_REQUIRED_SCOPES} 个"
        )
    for permission in required_permissions:
        if len(permission) > MAX_SCOPE_CHARS:
            raise InvalidArgumentError(f"required_permissions 中的权限码过长：{permission[:32]}…")


def validate_entry_endpoint(
    endpoint: str,
    *,
    tenant_id: str,
    endpoint_allowlist: Collection[str] = (),
) -> None:
    """校验插件运行时端点；规则见模块文档。"""
    value = (endpoint or "").strip()
    if not value:
        raise InvalidArgumentError("entry_endpoint 不能为空")
    if len(value) > MAX_ENTRY_ENDPOINT_CHARS:
        raise InvalidArgumentError(
            f"entry_endpoint 过长（{len(value)} 字符），上限 {MAX_ENTRY_ENDPOINT_CHARS}"
        )

    parts = urlsplit(value)
    scheme = parts.scheme.lower()
    if not scheme:
        raise InvalidArgumentError(
            "entry_endpoint 必须带协议前缀：内置工具用 inprocess://，外部 MCP 插件用 https://"
        )
    if scheme not in _ALLOWED_SCHEMES:
        allowed = "、".join(f"{item}://" for item in sorted(_ALLOWED_SCHEMES))
        raise InvalidArgumentError(f"entry_endpoint 协议 {scheme}:// 不受支持；允许：{allowed}")

    if scheme == "inprocess":
        if tenant_id != _PLATFORM_TENANT_ID:
            raise InvalidArgumentError(
                "外部插件不能声明 inprocess:// 端点：它会在基座进程内执行，"
                "可能与内置工具同名并借用基座能力"
            )
        if not parts.netloc and not parts.path.strip("/"):
            raise InvalidArgumentError("inprocess:// 端点缺少目标标识")
        return

    host = parts.hostname
    if not host:
        raise InvalidArgumentError(f"entry_endpoint 缺少主机名：{value}")

    allow_all = "*" in endpoint_allowlist
    if allow_all or _host_allowed(host, endpoint_allowlist):
        return
    if _is_internal_host(host):
        raise InvalidArgumentError(
            f"entry_endpoint 指向本机或私网地址（{host}），默认禁止；"
            "如确需连接内网服务，请把它加入 AGENTOS_PLUGIN_ENDPOINT_ALLOWLIST"
        )


def _host_allowed(host: str, allowlist: Collection[str]) -> bool:
    """精确匹配主机名，或 allowlist 中 ``*.example.com`` 匹配其子域。"""
    lowered = host.lower().rstrip(".")
    for raw in allowlist:
        entry = raw.strip().lower().rstrip(".")
        if not entry or entry == "*":
            continue
        if entry.startswith("*."):
            suffix = entry[1:]  # ".example.com"
            if lowered.endswith(suffix) and len(lowered) > len(suffix):
                return True
        elif entry == lowered:
            return True
    return False


def _is_internal_host(host: str) -> bool:
    """判断主机是否为本机/私网/链路本地等不应被插件访问的目标。"""
    lowered = host.lower().rstrip(".")
    if lowered in _LOCAL_HOSTNAMES:
        return True
    try:
        address = ipaddress.ip_address(lowered.strip("[]"))
    except ValueError:
        # 域名：无法在解析前判断，交给 allowlist / 网络层；这里只拦明显的本机名。
        return False
    return (
        address.is_private
        or address.is_loopback
        or address.is_link_local
        or address.is_reserved
        or address.is_multicast
        or address.is_unspecified
    )


def verify_manifest_integrity(plugin: Any) -> None:
    """安装前重算 manifest_hash；与上传时记录不一致说明声明被改动过。"""
    expected = compute_manifest_hash(
        manifest_name=plugin.manifest.name,
        version=plugin.manifest.version,
        tool_definitions=plugin.manifest.tool_definitions,
        entry_endpoint=plugin.manifest.entry_endpoint,
    )
    if plugin.manifest.manifest_hash and expected != plugin.manifest.manifest_hash:
        raise InvalidArgumentError(
            f"插件 {plugin.manifest.name} 的清单与上传时不一致（manifest_hash 校验失败），"
            "拒绝安装；请重新上传该插件版本"
        )
