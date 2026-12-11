"""AES-256-GCM 信封加密（Envelope Encryption）与 BYOK 主密钥管理。

设计要点：
- 每条租户凭证生成独立的 256-bit 随机 DEK（数据加密密钥）加密明文；
- DEK 由租户 KEK（主密钥 / BYOK KMS 密钥）包裹后分别存储 ciphertext 与 wrapped_dek；
- 加解密全程绑定 AAD（tenant_id | purpose | entity_id），防止跨租户密文移植攻击；
- 解密后的 DEK 缓冲区在 ``finally`` 块中原地清零，缩短敏感密钥在内存中的驻留窗口。
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import os
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

_NONCE_LEN = 12
_KEY_LEN = 32
_LOCAL_DEV_SEED = b"agentos-local-sandbox-dev-master-key-do-not-use-in-prod"


def zero_bytearray(buf: bytearray) -> None:
    """原地将可变字节缓冲区覆写为全零。"""
    for i in range(len(buf)):
        buf[i] = 0


def derive_master_key(raw_key: str, *, environment: str) -> bytes:
    """从环境变量解析或派生 32 字节（256-bit）主密钥（KEK）。

    - 生产/非本地环境未配置时直接拒绝启动（fail-closed），绝不回落默认值；
    - 支持 64 位十六进制（32 字节）、标准/URL-safe base64（32 字节）或任意非空口令
      经 HKDF-SHA256 派生。
    """
    clean = raw_key.strip()
    if not clean:
        if environment.strip().lower() in {"local", "test", "testing"}:
            return hashlib.sha256(_LOCAL_DEV_SEED).digest()
        raise RuntimeError(
            "生产环境必须配置 AGENTOS_SANDBOX_MASTER_KEY 才能启用加密沙箱（拒绝使用默认密钥）"
        )

    if len(clean) == 64:
        try:
            decoded_hex = bytes.fromhex(clean)
            if len(decoded_hex) == _KEY_LEN:
                return decoded_hex
        except ValueError:
            pass

    for decoder in (base64.b64decode, base64.urlsafe_b64decode):
        try:
            decoded = decoder(clean.encode("ascii"))
            if len(decoded) == _KEY_LEN:
                return decoded
        except (binascii.Error, ValueError, UnicodeEncodeError):
            pass

    hkdf = HKDF(
        algorithm=hashes.SHA256(),
        length=_KEY_LEN,
        salt=b"agentos.sandbox.kek.v1",
        info=b"tenant-credential-envelope",
    )
    return hkdf.derive(clean.encode("utf-8"))


@dataclass(frozen=True, slots=True)
class EnvelopeCiphertext:
    """信封加密结果：业务密文 + 被 KEK 包裹的 DEK。"""

    ciphertext: bytes
    nonce: bytes
    wrapped_dek: bytes
    dek_nonce: bytes
    key_version: int


@runtime_checkable
class KekProvider(Protocol):
    """租户主密钥提供者协议（默认使用平台 KEK，后续可无缝对接客户 BYOK KMS）。"""

    async def resolve_kek(self, *, tenant_id: str, key_version: int) -> bytes:
        """返回指定租户与版本的 32 字节 AES-256 KEK。"""
        ...


class StaticMasterKekProvider:
    """基于进程级主密钥按租户 HKDF 派生独立 KEK（零跨租户共享同一 KEK）。"""

    def __init__(self, master_key: bytes, *, current_version: int = 1) -> None:
        if len(master_key) != _KEY_LEN:
            raise ValueError(f"master_key 必须为 {_KEY_LEN} 字节")
        self._master_key = master_key
        self.current_version = max(1, int(current_version))

    async def resolve_kek(self, *, tenant_id: str, key_version: int) -> bytes:
        hkdf = HKDF(
            algorithm=hashes.SHA256(),
            length=_KEY_LEN,
            salt=f"agentos:tenant:{tenant_id}:v{key_version}".encode(),
            info=b"sandbox-tenant-kek",
        )
        return hkdf.derive(self._master_key)


class _UnconfiguredKekProvider:
    """非本地环境未配置主密钥时的 fail-closed 占位实现（仅在使用凭证时拦截）。"""

    async def resolve_kek(self, *, tenant_id: str, key_version: int) -> bytes:
        del tenant_id, key_version
        raise RuntimeError("未配置 AGENTOS_SANDBOX_MASTER_KEY，生产环境禁止加解密沙箱凭证")


def build_sandbox_cipher(*, raw_master_key: str, environment: str) -> EnvelopeCipher:
    """根据进程配置构建信封加密器；非本地环境缺省主密钥时延迟到使用时 fail-closed。"""
    if raw_master_key.strip() or environment.strip().lower() in {"local", "test", "testing"}:
        master_key = derive_master_key(raw_master_key, environment=environment)
        return EnvelopeCipher(StaticMasterKekProvider(master_key))
    return EnvelopeCipher(_UnconfiguredKekProvider())


class EnvelopeCipher:
    """AES-256-GCM 信封加解密器。"""

    def __init__(self, kek_provider: KekProvider, *, current_version: int = 1) -> None:
        self._kek_provider = kek_provider
        self._current_version = max(1, int(current_version))

    @staticmethod
    def _aad(*, tenant_id: str, purpose: str, entity_id: str) -> bytes:
        return f"{tenant_id}|{purpose}|{entity_id}".encode()

    async def encrypt_secret(
        self,
        *,
        tenant_id: str,
        purpose: str,
        entity_id: str,
        plaintext: bytes,
    ) -> EnvelopeCiphertext:
        """使用随机 256-bit DEK 加密明文，并用租户 KEK 包裹 DEK。"""
        kek = await self._kek_provider.resolve_kek(
            tenant_id=tenant_id, key_version=self._current_version
        )
        dek = bytearray(os.urandom(_KEY_LEN))
        try:
            aad = self._aad(tenant_id=tenant_id, purpose=purpose, entity_id=entity_id)
            nonce = os.urandom(_NONCE_LEN)
            ciphertext = AESGCM(bytes(dek)).encrypt(nonce, plaintext, aad)

            dek_nonce = os.urandom(_NONCE_LEN)
            wrapped_dek = AESGCM(kek).encrypt(dek_nonce, bytes(dek), aad)
            return EnvelopeCiphertext(
                ciphertext=ciphertext,
                nonce=nonce,
                wrapped_dek=wrapped_dek,
                dek_nonce=dek_nonce,
                key_version=self._current_version,
            )
        finally:
            zero_bytearray(dek)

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
    ) -> bytearray:
        """解包 DEK 并解密返回可变 ``bytearray``（调用方用毕须调用 ``zero_bytearray``）。"""
        kek = await self._kek_provider.resolve_kek(tenant_id=tenant_id, key_version=key_version)
        aad = self._aad(tenant_id=tenant_id, purpose=purpose, entity_id=entity_id)
        dek = bytearray()
        try:
            dek = bytearray(AESGCM(kek).decrypt(dek_nonce, wrapped_dek, aad))
            plaintext = AESGCM(bytes(dek)).decrypt(nonce, ciphertext, aad)
            return bytearray(plaintext)
        except InvalidTag as exc:
            raise ValueError(
                "信封密文或认证标签校验失败，拒绝解密（密钥不匹配或数据被篡改）"
            ) from exc
        finally:
            zero_bytearray(dek)
