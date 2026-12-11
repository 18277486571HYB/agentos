"""Sandbox Execution Backend：对接 durable ExecutionMode.PROCESS 生命周期。"""

from __future__ import annotations

import json
import uuid
from typing import Any

from agentos.application.execution_backends.base import (
    ExecutionResult,
    load_execution_attachments,
)
from agentos.application.ports.execution import ExecutionArtifactStore
from agentos.application.sandbox_service import SandboxService
from agentos.domain.execution import Execution
from agentos.domain.sandbox import SandboxExecRequest, SandboxResourceLimits


class SandboxExecutionBackend:
    """将 ``ExecutionMode.PROCESS`` 请求路由到企业级加密沙箱运行。"""

    def __init__(
        self,
        *,
        sandbox_service: SandboxService,
        artifact_store: ExecutionArtifactStore | None = None,
        default_timeout_seconds: int = 30,
        default_memory_mb: int = 512,
    ) -> None:
        self._sandbox_service = sandbox_service
        self._artifact_store = artifact_store
        self._default_timeout = default_timeout_seconds
        self._default_memory_mb = default_memory_mb

    async def execute(self, execution: Execution) -> ExecutionResult:
        raw_args: Any = execution.progress.get("tool_args")
        args: dict[str, Any] = dict(raw_args) if isinstance(raw_args, dict) else {}
        attachments = await load_execution_attachments(
            execution,
            artifact_store=self._artifact_store,
        )
        code = str(args.get("code") or "")
        raw_creds = args.get("credential_names") or ()
        cred_names = tuple(
            str(item).strip()
            for item in (raw_creds if isinstance(raw_creds, (list, tuple)) else ())
            if str(item).strip()
        )
        redact_output = bool(args.get("redact_output", True))
        raw_timeout = (
            args.get("timeout_seconds") or execution.timeout_seconds or self._default_timeout
        )
        timeout_seconds = max(1, min(int(raw_timeout), 300))

        request = SandboxExecRequest(
            tenant_id=execution.tenant_id,
            execution_id=execution.id,
            code=code,
            user_id=execution.user_id,
            task_id=execution.task_id,
            attachments=tuple(attachments),
            credential_names=cred_names,
            redact_output=redact_output,
            limits=SandboxResourceLimits(
                timeout_seconds=timeout_seconds,
                memory_mb=self._default_memory_mb,
            ),
        )
        res = await self._sandbox_service.execute(request)
        payload = json.dumps(
            {
                "exit_code": res.exit_code,
                "timed_out": res.timed_out,
                "stdout": res.stdout,
                "stderr": res.stderr,
                "redacted_count": res.redacted_count,
                "redacted_categories": list(res.redacted_categories),
                "egress_hosts": list(res.egress_hosts),
                "shredded": res.shredded,
                "runtime": res.runtime_kind.value,
                "duration_ms": res.duration_ms,
            },
            ensure_ascii=False,
        )
        error = (
            None if (res.exit_code == 0 and not res.timed_out) else (res.stderr or "沙箱执行失败")
        )
        return ExecutionResult(output=payload, error=error)

    async def cancel(self, execution_id: uuid.UUID) -> bool:
        return await self._sandbox_service.cancel(execution_id)
