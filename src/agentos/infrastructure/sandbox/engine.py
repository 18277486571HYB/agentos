"""SandboxExecutionEngine：组合加密工作区、Egress Proxy、输出脱敏与隔离运行时。"""

from __future__ import annotations

import uuid
from dataclasses import replace

from agentos.application.sandbox_credential_service import DecryptedCredentialBinding
from agentos.domain.sandbox import (
    SandboxExecRequest,
    SandboxExecResult,
    SandboxRuntimeKind,
)
from agentos.infrastructure.sandbox.egress_proxy import (
    ProxyCredentialBinding,
    SandboxEgressProxy,
)
from agentos.infrastructure.sandbox.encrypted_workspace import EncryptedEphemeralWorkspace
from agentos.infrastructure.sandbox.redactor import OutputRedactor
from agentos.infrastructure.sandbox.runner import SandboxRunner


class SandboxExecutionEngine:
    """基础设施层沙箱隔离引擎（实现 Application SandboxEnginePort）。"""

    def __init__(
        self,
        *,
        runner: SandboxRunner,
        workspace_base_dir: str | None = None,
    ) -> None:
        self._runner = runner
        self._workspace_base_dir = workspace_base_dir

    async def run_isolated(
        self,
        request: SandboxExecRequest,
        *,
        bindings: list[DecryptedCredentialBinding],
    ) -> SandboxExecResult:
        proxy_bindings = [
            ProxyCredentialBinding(
                name=b.name,
                allowed_hosts=b.allowed_hosts,
                injection_mode=b.injection_mode,
                header_name=b.header_name,
                secret_bytes=b.secret_bytes,
            )
            for b in bindings
        ]
        redactor = OutputRedactor(known_secrets=[b.secret_bytes for b in bindings])
        is_container = self._runner.runtime_kind is not SandboxRuntimeKind.SUBPROCESS
        bind_host = "0.0.0.0" if is_container and proxy_bindings else "127.0.0.1"

        ws = EncryptedEphemeralWorkspace(
            tenant_id=request.tenant_id,
            execution_id=request.execution_id,
            max_workspace_bytes=request.limits.max_workspace_bytes,
            base_dir=self._workspace_base_dir,
        )
        egress_hosts: tuple[str, ...] = ()
        async with ws:
            for att in request.attachments:
                ws.materialize_attachment(att)

            if proxy_bindings:
                async with SandboxEgressProxy(proxy_bindings, bind_host=bind_host) as proxy:
                    proxy_url = proxy.base_url(
                        host_override="host.docker.internal" if is_container else None
                    )
                    exec_res = await self._runner.execute(
                        request,
                        workspace=ws,
                        redactor=redactor,
                        proxy_url=proxy_url,
                        proxy_token=proxy.token,
                    )
                    egress_hosts = tuple(proxy.recorded_hosts)
            else:
                exec_res = await self._runner.execute(
                    request,
                    workspace=ws,
                    redactor=redactor,
                )

        shredded = ws.shredded
        return replace(
            exec_res,
            egress_hosts=egress_hosts,
            shredded=shredded,
        )

    async def cancel(self, execution_id: uuid.UUID) -> bool:
        return await self._runner.cancel(execution_id)
