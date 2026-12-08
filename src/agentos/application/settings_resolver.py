"""SettingsResolver 的进程内缓存实现。

规则：
- 只依赖领域 Ports、设置注册表与 Catalog；不直接接触 asyncpg/Redis。
- 解析顺序：租户覆盖 → 全局默认（tenant_id='*'）→ 文件默认（`.env`，缺省即代码默认）。
- 命中缓存时零额外查询；Redis 广播失效由外部调用 invalidate，另有 TTL 兜底。
- 非法（越界/非 Catalog 子集）的存储值不污染缓存：回落到下一级默认并告警。
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Mapping
from typing import Any

from agentos.application.settings_registry import (
    SETTING_DESCRIPTORS,
    SettingDescriptor,
    SettingsKey,
    SettingValidationError,
    parse_value,
)
from agentos.capability.attachment_catalog import AttachmentCatalog
from agentos.domain.ports import UnitOfWork
from agentos.domain.ports_settings import SettingsSnapshot
from agentos.domain.setting import GLOBAL_TENANT_ID, SettingRecord

LOGGER = logging.getLogger(__name__)

_DEFAULT_TTL_SECONDS = 60.0


class CachedSettingsResolver:
    """带进程内缓存与 TTL 的设置解析器。"""

    def __init__(
        self,
        *,
        uow_factory: Callable[[], UnitOfWork],
        catalog: AttachmentCatalog,
        ttl_seconds: float = _DEFAULT_TTL_SECONDS,
        descriptors: Mapping[str, SettingDescriptor] | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._catalog = catalog
        self._ttl = ttl_seconds
        # 未注入时回落到模块级代码默认；组合根会注入来自 .env 的文件默认。
        self._descriptors: Mapping[str, SettingDescriptor] = (
            descriptors if descriptors is not None else SETTING_DESCRIPTORS
        )
        self._cache: dict[str, tuple[float, SettingsSnapshot]] = {}

    async def resolve(self, tenant_id: str) -> SettingsSnapshot:
        """解析租户设置；命中未过期缓存时直接返回。"""
        now = time.monotonic()
        cached = self._cache.get(tenant_id)
        if cached is not None and now - cached[0] < self._ttl:
            return cached[1]

        snapshot = await self._load(tenant_id)
        self._cache[tenant_id] = (time.monotonic(), snapshot)
        return snapshot

    def invalidate(self, tenant_id: str | None = None) -> None:
        """失效某租户（None 表示全部）的缓存。"""
        if tenant_id is None:
            self._cache.clear()
        else:
            self._cache.pop(tenant_id, None)
            # 租户覆盖的变更也可能影响全局默认的收敛，一并清掉更安全。
        LOGGER.info("设置缓存已失效", extra={"tenant_id": tenant_id or "*"})

    async def _load(self, tenant_id: str) -> SettingsSnapshot:
        uow = self._uow_factory()
        async with uow:
            override = await uow.settings.list_by_tenant(tenant_id)
            global_defaults = await uow.settings.list_by_tenant(GLOBAL_TENANT_ID)
        return self._build(override, global_defaults)

    def _build(
        self,
        override: list[SettingRecord],
        global_defaults: list[SettingRecord],
    ) -> SettingsSnapshot:
        override_map = {record.key: record.value for record in override}
        global_map = {record.key: record.value for record in global_defaults}

        max_bytes = int(self._pick(SettingsKey.ATTACHMENT_MAX_BYTES, override_map, global_map))
        native_images = bool(
            self._pick(SettingsKey.ATTACHMENT_NATIVE_IMAGES_ENABLED, override_map, global_map)
        )
        quota_tokens = int(
            self._pick(SettingsKey.QUOTA_TOKEN_LIMIT_PER_HOUR, override_map, global_map)
        )
        quota_tool_calls = int(
            self._pick(SettingsKey.QUOTA_TOOL_CALLS_LIMIT_PER_HOUR, override_map, global_map)
        )
        quota_inflight = int(
            self._pick(SettingsKey.QUOTA_MAX_INFLIGHT_TASKS, override_map, global_map)
        )
        approval_policy = str(self._pick(SettingsKey.APPROVAL_POLICY, override_map, global_map))
        approval_timeout = int(
            self._pick(SettingsKey.APPROVAL_TIMEOUT_SECONDS, override_map, global_map)
        )
        raw_runtime_policy = self._pick(
            SettingsKey.RUNTIME_DEFAULT_POLICY, override_map, global_map
        )
        runtime_default_policy = (
            dict(raw_runtime_policy) if isinstance(raw_runtime_policy, dict) else {}
        )

        configured = self._pick(SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS, override_map, global_map)
        if configured is None:
            allowed = self._catalog.extensions()
        else:
            # 防御性收紧：即便存储值来自旧版本/异常写入，也绝不超出 Catalog 上界。
            chosen = frozenset(configured)
            allowed = chosen & self._catalog.extensions()
            if allowed != chosen:
                LOGGER.warning(
                    "已配置的附件扩展名超出 Catalog，已按上界收紧",
                    extra={"dropped": sorted(chosen - allowed)},
                )
        return SettingsSnapshot(
            max_bytes=max_bytes,
            allowed_extensions=allowed,
            native_images_enabled=native_images,
            quota_token_limit_per_hour=quota_tokens,
            quota_tool_calls_limit_per_hour=quota_tool_calls,
            quota_max_inflight_tasks=quota_inflight,
            approval_policy=approval_policy,
            approval_timeout_seconds=approval_timeout,
            runtime_default_policy=runtime_default_policy,
        )

    def _pick(
        self,
        key: str,
        override_map: dict[str, Any],
        global_map: dict[str, Any],
    ) -> Any:
        """按「租户 → 全局 → 文件默认」取值；非法值只跳过该级并告警。"""
        descriptor: SettingDescriptor = self._descriptors[key]
        for source in (override_map, global_map):
            if key not in source:
                continue
            try:
                return parse_value(descriptor, source[key])
            except SettingValidationError:
                LOGGER.warning(
                    "存储的设置值非法，回落到下一级默认",
                    extra={"key": key},
                )
        return descriptor.default
