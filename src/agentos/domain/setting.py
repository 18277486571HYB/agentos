"""Setting 领域类型：可变设置的持久化值对象与平台默认租户键。

规则：只依赖 stdlib 和纯类型，禁止引入框架、SQL 或基础设施依赖。
可变设置（Settings）与代码内 Catalog 的区别：Catalog 是平台「能做什么」的
只读上界，Setting 是运行期「允许什么」的可变数据，存于数据库。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

# 平台级默认设置的租户键；任何真实租户 ID 都不会等于该值。
GLOBAL_TENANT_ID = "*"


@dataclass(frozen=True, slots=True)
class SettingRecord:
    """一条已持久化的设置记录；value 为已解码的 Python 对象。"""

    tenant_id: str
    key: str
    value: Any
    version: int
    updated_by: str
