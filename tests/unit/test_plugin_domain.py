"""插件领域规则：内置插件的判定口径。

只保护随代码发布的 ``com.chatmov.builtin.*``；平台租户里允许存在管理员
上传的第三方插件，它们必须可以卸载。
"""

from __future__ import annotations

from agentos.domain.plugin import Plugin, PluginManifest


def _plugin(tenant_id: str, name: str) -> Plugin:
    manifest = PluginManifest(
        name=name,
        display_name="测试插件",
        version="1.0.0",
        description="",
        tools=["demo.tool"],
        required_scopes=[],
        entry_endpoint="inprocess://demo",
        manifest_hash="0" * 64,
    )
    return Plugin.create_active(tenant_id=tenant_id, manifest=manifest)


def test_builtin_manifest_is_protected() -> None:
    assert _plugin("__platform__", "com.chatmov.builtin.demo").builtin


def test_platform_tenant_upload_is_not_builtin() -> None:
    assert not _plugin("__platform__", "com.example.demo").builtin


def test_tenant_plugin_is_not_builtin() -> None:
    assert not _plugin("tenant-demo", "com.chatmov.builtin.demo").builtin
