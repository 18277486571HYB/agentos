"""SettingsApplicationService：可变设置的读取与写入用例。

规则：
- 只依赖领域 Ports、设置注册表与 Catalog；不直接访问数据库、Redis 或 FastAPI。
- 写入顺序：规范化 → 校验（Catalog 上界）→ 乐观并发 upsert（含审计，同事务）
  → 提交 → 失效本进程缓存 → 广播其他进程失效。
- 授权与租户范围在 Interface 层由认证与 principal.tenant_id 承担；本服务只做用例编排。
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from agentos.application.ports.settings_invalidation import SettingsInvalidationBus
from agentos.application.settings_registry import (
    SETTING_DESCRIPTORS,
    SettingDescriptor,
    SettingsKey,
    SettingValidationError,
    parse_value,
    validate_value,
)
from agentos.capability.attachment_catalog import AttachmentCatalog
from agentos.domain.errors import InvalidArgumentError, NotFoundError
from agentos.domain.ports import UnitOfWork
from agentos.domain.ports_settings import SettingsResolver
from agentos.domain.setting import GLOBAL_TENANT_ID, SettingRecord

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ResolvedSetting:
    """单条设置的对外视图：显式存储值或文件默认，附带来源与版本。"""

    key: str
    value: Any
    source: str  # "tenant" | "global" | "default"
    version: int  # 显式存储时的版本；来自文件默认时为 0


class SettingsApplicationService:
    """可变设置的读取与写入；由路由层通过容器组装。"""

    def __init__(
        self,
        *,
        uow_factory: Any,
        resolver: SettingsResolver,
        catalog: AttachmentCatalog,
        invalidation_bus: SettingsInvalidationBus | None = None,
        descriptors: Mapping[str, SettingDescriptor] | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._resolver = resolver
        self._catalog = catalog
        self._bus = invalidation_bus
        # 未注入时回落到模块级代码默认；组合根会注入来自 .env 的文件默认。
        self._descriptors: Mapping[str, SettingDescriptor] = (
            descriptors if descriptors is not None else SETTING_DESCRIPTORS
        )

    async def list_settings(self, tenant_id: str) -> list[ResolvedSetting]:
        """列出全部已知设置键的当前有效值（租户覆盖 / 全局默认 / 文件默认）。"""
        uow: UnitOfWork = self._uow_factory()
        async with uow:
            override = {r.key: r for r in await uow.settings.list_by_tenant(tenant_id)}
            globals_ = {r.key: r for r in await uow.settings.list_by_tenant(GLOBAL_TENANT_ID)}
        result: list[ResolvedSetting] = []
        for key, descriptor in self._descriptors.items():
            if key in override:
                record = override[key]
                result.append(ResolvedSetting(key, record.value, "tenant", record.version))
            elif key in globals_:
                record = globals_[key]
                result.append(ResolvedSetting(key, record.value, "global", record.version))
            else:
                result.append(
                    ResolvedSetting(
                        key,
                        _file_default(descriptor, self._catalog),
                        "default",
                        0,
                    )
                )
        return result

    async def get_setting(self, tenant_id: str, key: str) -> ResolvedSetting:
        """读取单个设置的有效值；键不属于注册表时抛出 NotFoundError。"""
        if key not in self._descriptors:
            raise NotFoundError("Setting", key)
        for resolved in await self.list_settings(tenant_id):
            if resolved.key == key:
                return resolved
        raise NotFoundError("Setting", key)  # pragma: no cover - 注册表保证可达

    async def update_setting(
        self,
        *,
        tenant_id: str,
        key: str,
        value: Any,
        actor: str,
        expected_version: int | None,
    ) -> ResolvedSetting:
        """写入设置：规范化 → 校验 → 乐观并发 upsert（含审计）→ 失效广播。"""
        descriptor = self._descriptors.get(key)
        if descriptor is None:
            raise NotFoundError("Setting", key)
        try:
            normalized = parse_value(descriptor, value)
            validate_value(key, normalized, self._catalog)
        except SettingValidationError as exc:
            raise InvalidArgumentError(str(exc), field=key) from exc

        uow: UnitOfWork = self._uow_factory()
        async with uow:
            record: SettingRecord = await uow.settings.upsert(
                tenant_id=tenant_id,
                key=key,
                value=_storage_form(normalized),
                actor=actor,
                expected_version=expected_version,
            )
            await uow.commit()

        self._resolver.invalidate(tenant_id)
        if self._bus is not None:
            await self._bus.publish(tenant_id=tenant_id)
        LOGGER.info(
            "设置已更新",
            extra={"tenant_id": tenant_id, "key": key, "actor": actor},
        )
        return ResolvedSetting(key, record.value, _source_of(tenant_id), record.version)


def _file_default(descriptor: SettingDescriptor, catalog: AttachmentCatalog) -> Any:
    """文件默认值的实体形式：数据库无对应行时的有效值。

    `attachment.allowed_extensions` 的 default 为 None 时表示「未配置」，有效值回落
    Catalog 全集；配置了值时按 Catalog 上界收紧。对外必须回报实体值（与运行期解析器
    一致），否则接口与运行时不一致、客户端会误判为「不允许任何附件」。
    """
    if descriptor.key == SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS:
        if descriptor.default is None:
            return sorted(catalog.extensions())
        return sorted(frozenset(descriptor.default) & catalog.extensions())
    return descriptor.default


def _storage_form(value: Any) -> Any:
    """把规范化值转成可 JSON 序列化的存储形式（元组 → 列表）。"""
    if isinstance(value, tuple):
        return list(value)
    return value


def _source_of(tenant_id: str) -> str:
    return "global" if tenant_id == GLOBAL_TENANT_ID else "tenant"
