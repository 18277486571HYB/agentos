"""企业级加密执行沙箱应用服务：编排凭证解封、隔离执行、加密擦除与审计落库。"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from agentos.application.sandbox_credential_service import (
    DecryptedCredentialBinding,
    SandboxCredentialService,
)
from agentos.domain.sandbox import (
    SandboxExecRequest,
    SandboxExecResult,
    SandboxExecutionAudit,
)

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

UowFactory = Callable[[], "UnitOfWork"]


@runtime_checkable
class SandboxEnginePort(Protocol):
    """沙箱物理执行引擎端口（由 infrastructure.sandbox.engine 实现）。"""

    async def run_isolated(
        self,
        request: SandboxExecRequest,
        *,
        bindings: list[DecryptedCredentialBinding],
    ) -> SandboxExecResult:
        """创建加密工作区与代理、运行代码、脱敏输出并保证 Crypto-Shredding 销毁。"""
        ...

    async def cancel(self, execution_id: uuid.UUID) -> bool:
        """硬终止运行中的沙箱实例。"""
        ...


class SandboxService:
    """沙箱安全执行的唯一应用层编排入口。"""

    def __init__(
        self,
        *,
        uow_factory: UowFactory,
        credential_service: SandboxCredentialService,
        engine: SandboxEnginePort,
    ) -> None:
        self._uow_factory = uow_factory
        self._credential_service = credential_service
        self._engine = engine

    async def execute(self, request: SandboxExecRequest) -> SandboxExecResult:
        """在租户隔离沙箱内执行任务、回收密钥并写入安全审计记录。"""
        bindings: list[DecryptedCredentialBinding] = []
        if request.credential_names:
            bindings = await self._credential_service.resolve_bindings_for_execution(
                tenant_id=request.tenant_id,
                credential_names=request.credential_names,
            )

        try:
            result = await self._engine.run_isolated(request, bindings=bindings)
        finally:
            for item in bindings:
                for idx in range(len(item.secret_bytes)):
                    item.secret_bytes[idx] = 0

        audit = SandboxExecutionAudit.create(
            tenant_id=request.tenant_id,
            user_id=request.user_id,
            session_id=request.session_id,
            task_id=request.task_id,
            execution_id=request.execution_id,
            runtime_kind=result.runtime_kind,
            credential_names=request.credential_names,
            egress_hosts=result.egress_hosts,
            attachment_count=len(request.attachments),
            redacted_count=result.redacted_count,
            exit_code=result.exit_code,
            timed_out=result.timed_out,
            shredded=result.shredded,
            duration_ms=result.duration_ms,
        )
        try:
            async with self._uow_factory() as uow:
                await uow.sandbox_audits.record(audit)
                await uow.commit()
        except Exception:
            LOGGER.exception(
                "写入沙箱执行安全审计记录失败",
                extra={"tenant_id": request.tenant_id, "execution_id": str(request.execution_id)},
            )
        return result

    async def cancel(self, execution_id: uuid.UUID) -> bool:
        """硬终止运行中的沙箱执行。"""
        return await self._engine.cancel(execution_id)

    async def list_audits(
        self, *, tenant_id: str, limit: int = 50, offset: int = 0
    ) -> list[SandboxExecutionAudit]:
        """分页查询租户下的沙箱安全审计记录。"""
        async with self._uow_factory() as uow:
            return await uow.sandbox_audits.list_by_tenant(tenant_id, limit=limit, offset=offset)
