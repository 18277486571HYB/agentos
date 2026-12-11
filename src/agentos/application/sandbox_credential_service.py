"""租户加密托管凭证应用服务。

职责：
- 接收明文凭证并经信封加密端口（AES-256-GCM）加密后落库（明文绝不进日志与返回 DTO）；
- 管理凭证白名单域名、吊销状态与审计摘要查询；
- 仅面向可信沙箱执行引擎解封内存凭证绑定（外层不得直接返回给模型或 HTTP 接口）。
"""

from __future__ import annotations

import logging
import re
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from agentos.domain.errors import ForbiddenError, InvalidArgumentError, NotFoundError
from agentos.domain.sandbox import (
    MAX_ALLOWED_HOSTS,
    MAX_CREDENTIAL_NAME_CHARS,
    CredentialInjectionMode,
    TenantCredential,
)

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

UowFactory = Callable[[], "UnitOfWork"]

_CREDENTIAL_NAME_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$")
_HOST_PATTERN_RE = re.compile(r"^(\*\.)?[a-zA-Z0-9-]+(\.[a-zA-Z0-9-]+)*$")


@runtime_checkable
class EncryptedSecretPayload(Protocol):
    """信封加密端口返回的密文与包裹 DEK 结构协议。"""

    @property
    def ciphertext(self) -> bytes: ...

    @property
    def nonce(self) -> bytes: ...

    @property
    def wrapped_dek(self) -> bytes: ...

    @property
    def dek_nonce(self) -> bytes: ...

    @property
    def key_version(self) -> int: ...


@runtime_checkable
class CredentialCipherPort(Protocol):
    """凭证信封加解密端口（解耦具体加密实现与 BYOK KMS）。"""

    async def encrypt_secret(
        self,
        *,
        tenant_id: str,
        purpose: str,
        entity_id: str,
        plaintext: bytes,
    ) -> EncryptedSecretPayload: ...

    async def decrypt_secret(
        self,
        *,
        tenant_id: str,
        purpose: str,
        entity_id: str,
        ciphertext: bytes,
        nonce: bytes,
        wrapped_dek: bytes,
        dek_nonce: bytes,
        key_version: int,
    ) -> bytearray: ...


@dataclass(frozen=True, slots=True)
class DecryptedCredentialBinding:
    """供可信沙箱 Egress Proxy 在单次执行期间持有的内存凭证绑定。"""

    name: str
    allowed_hosts: tuple[str, ...]
    injection_mode: CredentialInjectionMode
    header_name: str
    secret_bytes: bytearray


def _validate_hosts(raw_hosts: Iterable[str]) -> tuple[str, ...]:
    cleaned: list[str] = []
    for raw in raw_hosts:
        item = str(raw).strip().lower().rstrip(".")
        if not item:
            continue
        if len(item) > 253 or not _HOST_PATTERN_RE.match(item):
            raise InvalidArgumentError(
                f"白名单域名格式不合法：{raw!r}（仅支持精确域名或 *.domain.com）",
                field="allowed_hosts",
            )
        if item in {"*", "*.*", "localhost", "127.0.0.1"}:
            raise InvalidArgumentError(
                f"拒绝过宽或内网危险域名白名单：{item!r}",
                field="allowed_hosts",
            )
        cleaned.append(item)
    unique = tuple(dict.fromkeys(cleaned))
    if not unique:
        raise InvalidArgumentError(
            "allowed_hosts 至少需要包含一个合法公网域名", field="allowed_hosts"
        )
    if len(unique) > MAX_ALLOWED_HOSTS:
        raise InvalidArgumentError(
            f"allowed_hosts 最多允许 {MAX_ALLOWED_HOSTS} 个域名",
            field="allowed_hosts",
        )
    return unique


class SandboxCredentialService:
    """租户加密凭证治理与内部安全解封服务。"""

    def __init__(self, uow_factory: UowFactory, cipher: CredentialCipherPort) -> None:
        self._uow_factory = uow_factory
        self._cipher = cipher

    async def upsert_credential(
        self,
        *,
        tenant_id: str,
        name: str,
        secret: str,
        allowed_hosts: Iterable[str],
        injection_mode: CredentialInjectionMode | str = CredentialInjectionMode.BEARER,
        header_name: str = "Authorization",
        description: str = "",
        actor: str = "",
    ) -> TenantCredential:
        """加密保存或轮换租户托管凭证（明文立即转换为 bytes 加密，不落库、不入日志）。"""
        clean_name = name.strip()
        if (
            not clean_name
            or len(clean_name) > MAX_CREDENTIAL_NAME_CHARS
            or not _CREDENTIAL_NAME_RE.match(clean_name)
        ):
            raise InvalidArgumentError(
                "凭证名称只能包含字母、数字及 ._- 且长度为 1..128 字符",
                field="name",
            )
        if not secret or not secret.strip():
            raise InvalidArgumentError("凭证密钥内容（secret）不能为空", field="secret")
        hosts = _validate_hosts(allowed_hosts)
        try:
            mode = (
                injection_mode
                if isinstance(injection_mode, CredentialInjectionMode)
                else CredentialInjectionMode(str(injection_mode))
            )
        except ValueError as exc:
            raise InvalidArgumentError(
                f"不支持的注入模式：{injection_mode}",
                field="injection_mode",
            ) from exc

        clean_header = header_name.strip() or (
            "api_key" if mode is CredentialInjectionMode.QUERY else "Authorization"
        )
        secret_buf = bytearray(secret.encode("utf-8"))
        try:
            encrypted = await self._cipher.encrypt_secret(
                tenant_id=tenant_id,
                purpose="sandbox.credential",
                entity_id=clean_name,
                plaintext=bytes(secret_buf),
            )
        finally:
            for idx in range(len(secret_buf)):
                secret_buf[idx] = 0

        entity = TenantCredential.create(
            tenant_id=tenant_id,
            name=clean_name,
            description=description,
            allowed_hosts=hosts,
            injection_mode=mode,
            header_name=clean_header,
            ciphertext=encrypted.ciphertext,
            nonce=encrypted.nonce,
            wrapped_dek=encrypted.wrapped_dek,
            dek_nonce=encrypted.dek_nonce,
            key_version=encrypted.key_version,
            created_by=actor,
        )
        async with self._uow_factory() as uow:
            persisted = await uow.credentials.upsert(entity)
            await uow.commit()
        LOGGER.info(
            "租户加密沙箱凭证已保存/轮换",
            extra={
                "tenant_id": tenant_id,
                "credential_name": clean_name,
                "allowed_hosts_count": len(hosts),
                "injection_mode": mode.value,
            },
        )
        return persisted

    async def list_credentials(
        self, *, tenant_id: str, include_revoked: bool = False
    ) -> list[TenantCredential]:
        """列出租户凭证元数据（不含任何明文密钥）。"""
        async with self._uow_factory() as uow:
            return await uow.credentials.list_by_tenant(tenant_id, include_revoked=include_revoked)

    async def revoke_credential(self, *, tenant_id: str, credential_id: uuid.UUID) -> None:
        """吊销租户加密凭证；不存在时抛 NotFoundError。"""
        async with self._uow_factory() as uow:
            ok = await uow.credentials.revoke(
                credential_id, tenant_id, updated_at=datetime.now(UTC)
            )
            if not ok:
                existing = await uow.credentials.get_by_id(credential_id, tenant_id)
                if existing is None:
                    raise NotFoundError("TenantCredential", str(credential_id))
            await uow.commit()

    async def resolve_bindings_for_execution(
        self,
        *,
        tenant_id: str,
        credential_names: Iterable[str],
    ) -> list[DecryptedCredentialBinding]:
        """仅限内部沙箱 Egress Proxy 调用：解封并校验租户可用凭证。"""
        names = tuple(dict.fromkeys(str(n).strip() for n in credential_names if str(n).strip()))
        if not names:
            return []

        records: list[TenantCredential] = []
        async with self._uow_factory() as uow:
            for cred_name in names:
                rec = await uow.credentials.get_by_name(tenant_id, cred_name)
                if rec is None:
                    raise NotFoundError("TenantCredential", cred_name)
                if not rec.is_active:
                    raise ForbiddenError(f"沙箱凭证 {cred_name!r} 已被吊销，禁止使用")
                records.append(rec)

        bindings: list[DecryptedCredentialBinding] = []
        try:
            for rec in records:
                secret_buf = await self._cipher.decrypt_secret(
                    tenant_id=tenant_id,
                    purpose="sandbox.credential",
                    entity_id=rec.name,
                    ciphertext=rec.ciphertext,
                    nonce=rec.nonce,
                    wrapped_dek=rec.wrapped_dek,
                    dek_nonce=rec.dek_nonce,
                    key_version=rec.key_version,
                )
                bindings.append(
                    DecryptedCredentialBinding(
                        name=rec.name,
                        allowed_hosts=rec.allowed_hosts,
                        injection_mode=rec.injection_mode,
                        header_name=rec.header_name,
                        secret_bytes=secret_buf,
                    )
                )
            return bindings
        except Exception:
            for binding in bindings:
                for idx in range(len(binding.secret_bytes)):
                    binding.secret_bytes[idx] = 0
            raise
