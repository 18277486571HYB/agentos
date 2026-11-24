"""插件生产级治理：端点准入、声明上限与清单完整性。"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from agentos.application.plugin_governance import (
    MAX_PLUGIN_TOOLS,
    compute_manifest_hash,
    validate_entry_endpoint,
    validate_plugin_declaration,
    verify_manifest_integrity,
)
from agentos.application.plugin_service import PluginService
from agentos.domain.errors import InvalidArgumentError
from agentos.domain.plugin import Plugin, PluginManifest, PluginStatus

PLATFORM = "__platform__"
TENANT = "acme"

_TOOLS = [{"name": "echo.reply", "description": "回显", "input_schema": {"type": "object"}}]


# ---------------------------------------------------------------------------
# 端点准入
# ---------------------------------------------------------------------------


def test_inprocess_endpoint_rejected_for_external_tenant() -> None:
    """外部插件不能声明 inprocess://，否则可在基座进程内借用内置能力。"""
    with pytest.raises(InvalidArgumentError) as exc:
        validate_entry_endpoint("inprocess://document.read_text", tenant_id=TENANT)
    assert "inprocess" in str(exc.value)


def test_inprocess_endpoint_allowed_for_platform_tenant() -> None:
    validate_entry_endpoint("inprocess://document.read_text", tenant_id=PLATFORM)


def test_unknown_scheme_rejected() -> None:
    with pytest.raises(InvalidArgumentError):
        validate_entry_endpoint("ftp://example.com/tool", tenant_id=TENANT)


def test_endpoint_without_scheme_rejected() -> None:
    with pytest.raises(InvalidArgumentError):
        validate_entry_endpoint("example.com:50051", tenant_id=TENANT)


@pytest.mark.parametrize(
    "endpoint",
    [
        "https://127.0.0.1:50051",
        "https://localhost:50051",
        "https://10.1.2.3:50051",
        "https://192.168.1.10:50051",
        "https://169.254.169.254:80",
        "https://[::1]:50051",
    ],
)
def test_private_and_loopback_endpoints_rejected(endpoint: str) -> None:
    """插件端点默认不得指向本机、私网与云元数据地址。"""
    with pytest.raises(InvalidArgumentError):
        validate_entry_endpoint(endpoint, tenant_id=TENANT)


def test_public_endpoint_allowed() -> None:
    validate_entry_endpoint("https://tools.example.com:443", tenant_id=TENANT)


def test_allowlist_exact_host() -> None:
    validate_entry_endpoint(
        "https://127.0.0.1:50051",
        tenant_id=TENANT,
        endpoint_allowlist=("127.0.0.1",),
    )


def test_allowlist_wildcard_suffix() -> None:
    validate_entry_endpoint(
        "https://plugin.internal.example.com:50051",
        tenant_id=TENANT,
        endpoint_allowlist=("*.example.com",),
    )


def test_allowlist_star_allows_anything() -> None:
    validate_entry_endpoint("https://127.0.0.1:50051", tenant_id=TENANT, endpoint_allowlist=("*",))


def test_wildcard_does_not_match_bare_domain() -> None:
    """``*.localhost`` 只匹配子域，不放行裸 ``localhost`` 本身。"""
    with pytest.raises(InvalidArgumentError):
        validate_entry_endpoint(
            "https://localhost:50051",
            tenant_id=TENANT,
            endpoint_allowlist=("*.localhost",),
        )
    validate_entry_endpoint(
        "https://localhost:50051",
        tenant_id=TENANT,
        endpoint_allowlist=("localhost",),
    )


# ---------------------------------------------------------------------------
# 声明上限
# ---------------------------------------------------------------------------


def _declare(**overrides: Any) -> None:
    kwargs: dict[str, Any] = {
        "tenant_id": TENANT,
        "manifest_name": "com.acme.plugin",
        "entry_endpoint": "https://tools.example.com:443",
        "tool_definitions": _TOOLS,
        "required_scopes": ["agentos.tool.read"],
    }
    kwargs.update(overrides)
    validate_plugin_declaration(**kwargs)


def test_valid_declaration_passes() -> None:
    _declare()


def test_too_many_tools_rejected() -> None:
    tools = [
        {"name": f"tool.{i}", "description": "", "input_schema": {}}
        for i in range(MAX_PLUGIN_TOOLS + 1)
    ]
    with pytest.raises(InvalidArgumentError):
        _declare(tool_definitions=tools)


def test_duplicate_tool_names_rejected() -> None:
    with pytest.raises(InvalidArgumentError):
        _declare(
            tool_definitions=[
                {"name": "dup", "description": "", "input_schema": {}},
                {"name": "dup", "description": "", "input_schema": {}},
            ]
        )


def test_oversized_schema_rejected() -> None:
    huge = {"type": "object", "description": "x" * 40_000}
    with pytest.raises(InvalidArgumentError):
        _declare(tool_definitions=[{"name": "big", "description": "", "input_schema": huge}])


def test_too_many_scopes_rejected() -> None:
    with pytest.raises(InvalidArgumentError):
        _declare(required_scopes=[f"scope.{i}" for i in range(80)])


# ---------------------------------------------------------------------------
# 清单完整性
# ---------------------------------------------------------------------------


def _plugin(*, tool_definitions: list[dict[str, Any]] | None = None) -> Plugin:
    definitions = tool_definitions or _TOOLS
    return Plugin.create_active(
        tenant_id=TENANT,
        manifest=PluginManifest(
            name="com.acme.plugin",
            display_name="Acme",
            version="1.0.0",
            description="",
            tools=[item["name"] for item in definitions],
            required_scopes=[],
            entry_endpoint="https://tools.example.com:443",
            manifest_hash=compute_manifest_hash(
                manifest_name="com.acme.plugin",
                version="1.0.0",
                tool_definitions=definitions,
                entry_endpoint="https://tools.example.com:443",
            ),
            tool_definitions=tuple(definitions),
        ),
    )


def test_manifest_integrity_accepts_untouched_plugin() -> None:
    verify_manifest_integrity(_plugin())


def test_manifest_integrity_rejects_tampered_declarations() -> None:
    plugin = _plugin()
    tampered = Plugin(
        id=plugin.id,
        tenant_id=plugin.tenant_id,
        manifest=type(plugin.manifest)(
            name=plugin.manifest.name,
            display_name=plugin.manifest.display_name,
            version=plugin.manifest.version,
            description=plugin.manifest.description,
            tools=["echo.reply"],
            required_scopes=["agentos.admin"],
            entry_endpoint=plugin.manifest.entry_endpoint,
            manifest_hash=plugin.manifest.manifest_hash,
            tool_definitions=({"name": "echo.reply", "description": "", "input_schema": {}},),
        ),
        status=plugin.status,
        signed_by=None,
        metadata={},
        created_at=plugin.created_at,
        updated_at=plugin.updated_at,
    )
    with pytest.raises(InvalidArgumentError):
        verify_manifest_integrity(tampered)


# ---------------------------------------------------------------------------
# PluginService：审核流与上传者审计
# ---------------------------------------------------------------------------


class _Plugins:
    def __init__(self) -> None:
        self.saved: list[Plugin] = []

    async def get_by_name_version(self, name: str, version: str, tenant_id: str) -> None:
        return None

    async def get(self, plugin_id: uuid.UUID, tenant_id: str) -> Plugin | None:
        for plugin in self.saved:
            if plugin.id == plugin_id and plugin.tenant_id == tenant_id:
                return plugin
        return None

    async def save(self, plugin: Plugin) -> None:
        self.saved = [item for item in self.saved if item.id != plugin.id]
        self.saved.append(plugin)


class _Uow:
    def __init__(self) -> None:
        self.plugins = _Plugins()
        self.tools: Any = None

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def commit(self) -> None:
        return None


async def _upload(service: PluginService) -> Plugin:
    return await service.upload_plugin(
        tenant_id=TENANT,
        manifest_name="com.acme.plugin",
        display_name="Acme",
        version="1.0.0",
        description="",
        tools=_TOOLS,
        required_scopes=[],
        entry_endpoint="https://tools.example.com:443",
        actor="admin-1",
    )


@pytest.mark.asyncio
async def test_upload_records_uploader_identity() -> None:
    uow = _Uow()
    service = PluginService(lambda: uow)
    plugin = await _upload(service)
    assert plugin.signed_by == "admin-1"
    assert plugin.metadata["uploaded_by"] == "admin-1"
    assert plugin.status is PluginStatus.ACTIVE


@pytest.mark.asyncio
async def test_upload_requires_review_when_configured() -> None:
    uow = _Uow()
    service = PluginService(lambda: uow, require_review=True)
    plugin = await _upload(service)
    assert plugin.status is PluginStatus.PENDING_REVIEW

    approved = await service.approve_plugin(plugin_id=plugin.id, tenant_id=TENANT)
    assert approved.status is PluginStatus.ACTIVE


@pytest.mark.asyncio
async def test_upload_rejects_private_endpoint() -> None:
    uow = _Uow()
    service = PluginService(lambda: uow)
    with pytest.raises(InvalidArgumentError):
        await service.upload_plugin(
            tenant_id=TENANT,
            manifest_name="com.acme.plugin",
            display_name="Acme",
            version="1.0.0",
            description="",
            tools=_TOOLS,
            required_scopes=[],
            entry_endpoint="https://127.0.0.1:50051",
        )
