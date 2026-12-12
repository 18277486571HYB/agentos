"""企业级加密执行沙箱与 S3 对象存储产物真实 PostgreSQL 集成测试。"""

from __future__ import annotations

import json
import uuid
from typing import cast

import asyncpg  # type: ignore[import-untyped]
import httpx
import pytest

from agentos.application.artifact_service import ArtifactApplicationService
from agentos.application.sandbox_credential_service import SandboxCredentialService
from agentos.application.sandbox_service import SandboxService
from agentos.domain.artifact import ArtifactType
from agentos.domain.errors import NotFoundError
from agentos.domain.ports import UnitOfWork
from agentos.domain.sandbox import (
    CredentialInjectionMode,
    SandboxExecRequest,
    SandboxResourceLimits,
)
from agentos.domain.session import Session
from agentos.domain.task import Task
from agentos.infrastructure.postgres.tenant_context import tenant_scope
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork
from agentos.infrastructure.sandbox.engine import SandboxExecutionEngine
from agentos.infrastructure.sandbox.envelope_crypto import build_sandbox_cipher
from agentos.infrastructure.sandbox.runner import SubprocessSandboxRunner
from agentos.infrastructure.storage.s3_artifact_store import (
    CompositeArtifactBlobReader,
    S3ArtifactSinkFactory,
    S3ExecutionArtifactStore,
    S3ObjectClient,
    S3StorageConfig,
)

_TENANT_A = "tenant-sbx-a"
_TENANT_B = "tenant-sbx-b"


@pytest.mark.asyncio
async def test_sandbox_credentials_rls_rotation_execution_and_audit(
    postgres_pool: asyncpg.Pool,
) -> None:
    """验证 0030 迁移表：凭证加密落库/轮换、跨租户隔离、沙箱隔离执行与安全审计查询。"""

    def _uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    cipher = build_sandbox_cipher(raw_master_key="", environment="test")
    cred_svc = SandboxCredentialService(uow_factory=_uow_factory, cipher=cipher)  # type: ignore[arg-type]
    engine = SandboxExecutionEngine(runner=SubprocessSandboxRunner())
    sbx_svc = SandboxService(
        uow_factory=_uow_factory,  # type: ignore[arg-type]
        credential_service=cred_svc,
        engine=engine,
    )

    with tenant_scope(_TENANT_A):
        v1 = await cred_svc.upsert_credential(
            tenant_id=_TENANT_A,
            name="crm_api",
            secret="sk-crm-secret-v1-value",
            allowed_hosts=["api.crm.example.com"],
            injection_mode=CredentialInjectionMode.BEARER,
            actor="admin-a",
        )
        assert v1.key_version == 1

        # 同一名称轮换后返回活跃最新密钥
        v2 = await cred_svc.upsert_credential(
            tenant_id=_TENANT_A,
            name="crm_api",
            secret="sk-crm-secret-v2-value",
            allowed_hosts=["api.crm.example.com"],
            injection_mode=CredentialInjectionMode.BEARER,
            actor="admin-a",
        )
        assert v2.id == v1.id
        listed = await cred_svc.list_credentials(tenant_id=_TENANT_A)
        assert len(listed) == 1 and listed[0].name == "crm_api"

        exec_id = uuid.uuid4()
        res = await sbx_svc.execute(
            SandboxExecRequest(
                tenant_id=_TENANT_A,
                execution_id=exec_id,
                code=(
                    "print('OK:', 21 * 2)\n"
                    "print('LEAK_TEST:', 'sk-crm-secret-v2-value', '13800138000')\n"
                ),
                credential_names=("crm_api",),
                user_id="user-a",
                limits=SandboxResourceLimits(timeout_seconds=10),
            )
        )
        assert res.exit_code == 0
        assert res.shredded is True
        assert "OK: 42" in res.stdout
        assert "sk-crm-secret-v2-value" not in res.stdout
        assert "13800138000" not in res.stdout
        assert res.redacted_count >= 2

        audits = await sbx_svc.list_audits(tenant_id=_TENANT_A)
        assert len(audits) == 1
        assert audits[0].execution_id == exec_id
        assert audits[0].shredded is True
        assert audits[0].redacted_count >= 2
        assert audits[0].credential_names == ("crm_api",)

    # 租户 B 看不到租户 A 的凭证和审计记录
    with tenant_scope(_TENANT_B):
        assert await cred_svc.list_credentials(tenant_id=_TENANT_B) == []
        assert await sbx_svc.list_audits(tenant_id=_TENANT_B) == []

    # 吊销后再列出不可见（include_revoked=False）
    with tenant_scope(_TENANT_A):
        await cred_svc.revoke_credential(tenant_id=_TENANT_A, credential_id=v2.id)
        assert await cred_svc.list_credentials(tenant_id=_TENANT_A) == []
        assert len(await cred_svc.list_credentials(tenant_id=_TENANT_A, include_revoked=True)) == 1


@pytest.mark.asyncio
async def test_s3_artifact_store_and_application_service_integration(
    postgres_pool: asyncpg.Pool,
) -> None:
    """验证 S3ArtifactSink 与 ArtifactApplicationService 真实 PG 闭环。"""
    bucket_data: dict[str, bytes] = {}

    async def _mock_s3(request: httpx.Request) -> httpx.Response:
        path = request.url.path.lstrip("/")
        if request.method == "PUT":
            bucket_data[path] = await request.aread()
            return httpx.Response(200)
        if request.method == "GET":
            if path not in bucket_data:
                return httpx.Response(404)
            return httpx.Response(200, content=bucket_data[path])
        if request.method == "DELETE":
            bucket_data.pop(path, None)
            return httpx.Response(204)
        return httpx.Response(405)

    client = S3ObjectClient(
        S3StorageConfig(
            endpoint_url="http://minio.local:9000",
            public_endpoint_url="https://cdn.example.com",
            bucket="prod-artifacts",
            region="us-east-1",
            access_key_id="ak-int",
            secret_access_key="sk-int",
            key_prefix="agentos",
            use_path_style=True,
        ),
        transport=httpx.MockTransport(_mock_s3),
    )

    def _uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    try:
        session = Session.create(tenant_id=_TENANT_A, config={}, user_id="user-a")
        task = Task.create(tenant_id=_TENANT_A, session_id=session.id, input_message="生成分析表")
        with tenant_scope(_TENANT_A):
            async with _uow_factory() as uow:
                await uow.sessions.save(session)
                await uow.tasks.save(task)
                await uow.commit()

            sink_factory = S3ArtifactSinkFactory(
                client=client,
                uow_factory=_uow_factory,  # type: ignore[arg-type]
            )
            sink = sink_factory.build(
                tenant_id=_TENANT_A,
                session_id=str(session.id),
                task_id=str(task.id),
                run_id=str(uuid.uuid4()),
                step_id=None,
            )
            assert sink is not None
            written = await sink.write(
                display_name="summary.json",
                content=json.dumps({"total": 100}).encode("utf-8"),
                mime_type="application/json",
                artifact_type=ArtifactType.DATA,
            )

            exec_store = S3ExecutionArtifactStore(
                client=client,
                uow_factory=_uow_factory,  # type: ignore[arg-type]
            )
            exec_art = await exec_store.write_bytes(
                tenant_id=_TENANT_A,
                task_id=task.id,
                run_id=None,
                display_name="stdout.log",
                content=b"execution-log-line",
                mime_type="text/plain",
                artifact_type=ArtifactType.TEXT,
            )

            blob_reader = CompositeArtifactBlobReader(s3_client=client)
            app_svc_list = ArtifactApplicationService(
                cast(UnitOfWork, _uow_factory()), blob_reader=blob_reader
            )
            listed = await app_svc_list.list_by_task(
                tenant_id=_TENANT_A,
                session_id=session.id,
                task_id=task.id,
            )
            assert len(listed) == 2

            app_svc_read = ArtifactApplicationService(
                cast(UnitOfWork, _uow_factory()), blob_reader=blob_reader
            )
            art, raw_bytes = await app_svc_read.read_content(
                tenant_id=_TENANT_A,
                session_id=session.id,
                artifact_id=uuid.UUID(written.artifact_id),
            )
            assert art.display_name == "summary.json"
            assert json.loads(raw_bytes.decode("utf-8")) == {"total": 100}

            app_svc_url = ArtifactApplicationService(
                cast(UnitOfWork, _uow_factory()), blob_reader=blob_reader
            )
            _, presigned = await app_svc_url.get_download_url(
                tenant_id=_TENANT_A,
                session_id=session.id,
                artifact_id=exec_art.id,
                expires_seconds=120,
                download=True,
            )
            assert presigned is not None
            assert presigned.startswith("https://cdn.example.com/prod-artifacts/agentos/")

        # 跨租户不可读取（统一 404）
        with tenant_scope(_TENANT_B):
            app_svc_other = ArtifactApplicationService(
                cast(UnitOfWork, _uow_factory()),
                blob_reader=CompositeArtifactBlobReader(s3_client=client),
            )
            with pytest.raises(NotFoundError):
                await app_svc_other.read_content(
                    tenant_id=_TENANT_B,
                    session_id=session.id,
                    artifact_id=uuid.UUID(written.artifact_id),
                )
    finally:
        await client.aclose()
