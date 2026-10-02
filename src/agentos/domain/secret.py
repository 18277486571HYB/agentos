"""SecretRef：Secret 安全引用机制，防止密钥进入 Prompt 和日志。

规则：
- Secret 的实际值只在执行边界（Tool Worker）内解析，不进入 AgentContext。
- Prompt 和日志中只出现 SecretRef（引用符号），不出现实际值。
- CredentialBroker 负责将 SecretRef 解析为实际值，并在 Execution Capability 边界内使用。
- 不允许把解析后的 Secret 写入 EventStore、日志或任何持久化存储。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class SecretProvider(StrEnum):
    """Secret 存储后端类型。"""

    ENV = "env"           # 环境变量（本地开发）
    VAULT = "vault"       # HashiCorp Vault 或兼容实现（生产）
    KMS = "kms"           # 云 KMS（AWS / GCP / Azure）


@dataclass(frozen=True, slots=True)
class SecretRef:
    """Secret 的不透明引用，不含实际值。

    在 AgentContext、Prompt 和事件记录中只传递 SecretRef，
    实际值仅在 CredentialBroker.resolve() 返回后在执行边界内短暂存在。
    """

    ref_id: str                  # 唯一引用 ID（如 "openai_api_key"）
    tenant_id: str               # 所属租户
    provider: SecretProvider     # 后端类型，决定解析方式
    path: str                    # 后端中的路径或环境变量名
    description: str             # 描述用途，禁止包含值的任何部分
    scope: str                   # 允许使用此 Secret 的工具/能力范围

    def __repr__(self) -> str:
        """确保任何打印输出都不包含 Secret 值。"""
        return f"SecretRef(ref_id={self.ref_id!r}, tenant={self.tenant_id!r})"

    def __str__(self) -> str:
        return f"[SecretRef:{self.ref_id}]"


class CredentialBroker:
    """在执行边界内将 SecretRef 解析为实际值。

    安全约束：
    - resolve() 返回的值严禁写入日志、Prompt 或 EventStore。
    - 解析失败时抛出 CredentialResolutionError，不泄露任何内部细节。
    - 生产环境实现需接入 Vault/KMS，此处为接口定义和本地开发 stub。
    """

    def __init__(self, env_prefix: str = "AGENTOS_SECRET_") -> None:
        self._env_prefix = env_prefix

    def resolve(self, ref: SecretRef) -> str:
        """解析 SecretRef 为实际值；失败时抛出 CredentialResolutionError。

        返回值严禁进入日志、Prompt 或事件记录。
        """
        if ref.provider == SecretProvider.ENV:
            return self._resolve_env(ref)
        raise CredentialResolutionError(
            f"暂不支持的 Secret 后端：{ref.provider}，请配置 Vault/KMS 适配器"
        )

    def _resolve_env(self, ref: SecretRef) -> str:
        """从环境变量解析 Secret（仅限本地开发）。"""
        import os

        key = ref.path if ref.path.startswith(self._env_prefix) else self._env_prefix + ref.path
        value = os.environ.get(key)
        if value is None:
            raise CredentialResolutionError(
                f"环境变量 {key!r} 未设置，无法解析 SecretRef {ref.ref_id!r}"
            )
        return value


class CredentialResolutionError(Exception):
    """SecretRef 解析失败时抛出；错误信息不含 Secret 值。"""
