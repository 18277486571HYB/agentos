"""企业级加密执行沙箱领域模型：凭证、资源限制、执行请求/结果与审计记录。

规则：
- 只依赖标准库与 domain 纯类型，不引入任何加密 SDK、网络库或数据库实现。
- ``TenantCredential`` 仅存储信封加密密文与被包裹的数据密钥（wrapped_dek），
  Domain 层绝不持有或暴露明文密钥。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum

from agentos.domain.inline_attachment import InlineAttachment

MAX_CREDENTIAL_NAME_CHARS = 128
MAX_ALLOWED_HOSTS = 32
MAX_SANDBOX_CODE_CHARS = 128_000


class SandboxRuntimeKind(StrEnum):
    """沙箱底层隔离运行时类型（可插拔）。"""

    SUBPROCESS = "subprocess"
    DOCKER = "docker"
    GVISOR = "gvisor"
    FIRECRACKER = "firecracker"


class CredentialInjectionMode(StrEnum):
    """Egress Proxy 向受信任目标域名注入凭证的方式。"""

    BEARER = "bearer"
    HEADER = "header"
    BASIC = "basic"
    QUERY = "query"


class CredentialStatus(StrEnum):
    """租户加密凭证生命周期状态。"""

    ACTIVE = "active"
    REVOKED = "revoked"


def _host_matches_pattern(host: str, pattern: str) -> bool:
    """精确主机名或 ``*.domain.com`` 通配匹配（统一小写，不含端口）。"""
    clean_host = host.strip().lower().rstrip(".")
    clean_pattern = pattern.strip().lower().rstrip(".")
    if not clean_host or not clean_pattern:
        return False
    if clean_pattern.startswith("*."):
        suffix = clean_pattern[1:]  # 保留前导点号，要求必须为子域名
        return clean_host.endswith(suffix) and len(clean_host) > len(suffix)
    return clean_host == clean_pattern


@dataclass(frozen=True, slots=True)
class SandboxResourceLimits:
    """单次沙箱执行的资源与时间硬配额。"""

    timeout_seconds: int = 30
    memory_mb: int = 512
    cpu_quota: float = 1.0
    max_output_chars: int = 16_000
    max_workspace_bytes: int = 64 * 1024 * 1024

    def __post_init__(self) -> None:
        if isinstance(self.timeout_seconds, bool) or not (1 <= self.timeout_seconds <= 300):
            raise ValueError(
                f"timeout_seconds 必须在 1..300 秒范围内，当前值：{self.timeout_seconds}"
            )
        if isinstance(self.memory_mb, bool) or not (64 <= self.memory_mb <= 4096):
            raise ValueError(f"memory_mb 必须在 64..4096 MB 范围内，当前值：{self.memory_mb}")
        if isinstance(self.cpu_quota, bool) or not (0.1 <= self.cpu_quota <= 4.0):
            raise ValueError(f"cpu_quota 必须在 0.1..4.0 范围内，当前值：{self.cpu_quota}")
        if isinstance(self.max_output_chars, bool) or not (256 <= self.max_output_chars <= 65_536):
            raise ValueError(
                f"max_output_chars 必须在 256..65536 范围内，当前值：{self.max_output_chars}"
            )
        if isinstance(self.max_workspace_bytes, bool) or self.max_workspace_bytes < 1024:
            raise ValueError(
                f"max_workspace_bytes 不能小于 1024，当前值：{self.max_workspace_bytes}"
            )


@dataclass(frozen=True, slots=True)
class TenantCredential:
    """租户托管凭证实体（信封加密密文存储，绝不持有明文）。"""

    id: uuid.UUID
    tenant_id: str
    name: str
    description: str
    allowed_hosts: tuple[str, ...]
    injection_mode: CredentialInjectionMode
    header_name: str
    ciphertext: bytes
    nonce: bytes
    wrapped_dek: bytes
    dek_nonce: bytes
    key_version: int
    status: CredentialStatus
    created_by: str
    created_at: datetime
    updated_at: datetime

    def matches_host(self, host: str) -> bool:
        """检查目标主机是否落在当前凭证允许访问的白名单内。"""
        return any(_host_matches_pattern(host, pattern) for pattern in self.allowed_hosts)

    @property
    def is_active(self) -> bool:
        return self.status is CredentialStatus.ACTIVE

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        name: str,
        description: str = "",
        allowed_hosts: tuple[str, ...] | list[str],
        injection_mode: CredentialInjectionMode | str = CredentialInjectionMode.BEARER,
        header_name: str = "Authorization",
        ciphertext: bytes,
        nonce: bytes,
        wrapped_dek: bytes,
        dek_nonce: bytes,
        key_version: int = 1,
        created_by: str = "",
    ) -> TenantCredential:
        clean_name = name.strip()
        if not clean_name or len(clean_name) > MAX_CREDENTIAL_NAME_CHARS:
            raise ValueError(f"凭证名称长度必须在 1..{MAX_CREDENTIAL_NAME_CHARS} 字符之间")
        clean_hosts = tuple(
            dict.fromkeys(h.strip().lower() for h in allowed_hosts if h and h.strip())
        )
        if not clean_hosts:
            raise ValueError("凭证必须至少声明一个允许访问的白名单域名（allowed_hosts）")
        if len(clean_hosts) > MAX_ALLOWED_HOSTS:
            raise ValueError(f"allowed_hosts 最多支持 {MAX_ALLOWED_HOSTS} 个域名")
        resolved_mode = (
            injection_mode
            if isinstance(injection_mode, CredentialInjectionMode)
            else CredentialInjectionMode(str(injection_mode))
        )
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            name=clean_name,
            description=description.strip(),
            allowed_hosts=clean_hosts,
            injection_mode=resolved_mode,
            header_name=header_name.strip() or "Authorization",
            ciphertext=ciphertext,
            nonce=nonce,
            wrapped_dek=wrapped_dek,
            dek_nonce=dek_nonce,
            key_version=max(1, int(key_version)),
            status=CredentialStatus.ACTIVE,
            created_by=created_by.strip(),
            created_at=now,
            updated_at=now,
        )


@dataclass(frozen=True, slots=True)
class SandboxExecRequest:
    """提交给沙箱引擎的单次代码/附件隔离执行请求。"""

    tenant_id: str
    execution_id: uuid.UUID
    code: str
    user_id: str | None = None
    session_id: uuid.UUID | None = None
    task_id: uuid.UUID | None = None
    language: str = "python"
    attachments: tuple[InlineAttachment, ...] = ()
    credential_names: tuple[str, ...] = ()
    redact_output: bool = True
    limits: SandboxResourceLimits = field(default_factory=SandboxResourceLimits)

    def __post_init__(self) -> None:
        if not self.code.strip():
            raise ValueError("沙箱执行代码不能为空")
        if len(self.code) > MAX_SANDBOX_CODE_CHARS:
            raise ValueError(f"沙箱执行代码长度超出限制（{MAX_SANDBOX_CODE_CHARS} 字符）")
        if self.language != "python":
            raise ValueError(f"第一阶段沙箱仅支持 python 语言，当前传入：{self.language}")


@dataclass(frozen=True, slots=True)
class SandboxExecResult:
    """沙箱执行返回（已脱敏、已完成加密擦除且不含任何明文凭证）。"""

    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool
    redacted_count: int
    redacted_categories: tuple[str, ...]
    egress_hosts: tuple[str, ...]
    duration_ms: int
    shredded: bool
    runtime_kind: SandboxRuntimeKind


@dataclass(frozen=True, slots=True)
class SandboxExecutionAudit:
    """沙箱每次执行的持久化安全审计事件。"""

    id: uuid.UUID
    tenant_id: str
    user_id: str | None
    session_id: uuid.UUID | None
    task_id: uuid.UUID | None
    execution_id: uuid.UUID
    runtime_kind: SandboxRuntimeKind
    credential_names: tuple[str, ...]
    egress_hosts: tuple[str, ...]
    attachment_count: int
    redacted_count: int
    exit_code: int
    timed_out: bool
    shredded: bool
    duration_ms: int
    created_at: datetime

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        user_id: str | None,
        session_id: uuid.UUID | None,
        task_id: uuid.UUID | None,
        execution_id: uuid.UUID,
        runtime_kind: SandboxRuntimeKind,
        credential_names: tuple[str, ...],
        egress_hosts: tuple[str, ...],
        attachment_count: int,
        redacted_count: int,
        exit_code: int,
        timed_out: bool,
        shredded: bool,
        duration_ms: int,
    ) -> SandboxExecutionAudit:
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            user_id=user_id,
            session_id=session_id,
            task_id=task_id,
            execution_id=execution_id,
            runtime_kind=runtime_kind,
            credential_names=credential_names,
            egress_hosts=egress_hosts,
            attachment_count=attachment_count,
            redacted_count=redacted_count,
            exit_code=exit_code,
            timed_out=timed_out,
            shredded=shredded,
            duration_ms=max(0, int(duration_ms)),
            created_at=datetime.now(UTC),
        )
