"""S3 / MinIO / OSS 兼容对象存储适配器单元测试。"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from agentos.bootstrap.config import AppConfig, ConfigurationError
from agentos.domain.artifact import Artifact, ArtifactType
from agentos.domain.errors import NotFoundError, PolicyViolationError
from agentos.infrastructure.storage.local_artifact_store import ArtifactStorageError
from agentos.infrastructure.storage.s3_artifact_store import (
    CompositeArtifactBlobReader,
    S3ArtifactSink,
    S3ArtifactSinkFactory,
    S3ExecutionArtifactStore,
    S3ObjectClient,
    S3StorageConfig,
)


class _FakeMemoryS3:
    """用内存字典模拟 S3 对象桶的 httpx MockTransport。"""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.requests: list[httpx.Request] = []

    def transport(self) -> httpx.MockTransport:
        async def _handler(request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            path = request.url.path.lstrip("/")
            if request.method == "PUT":
                self.objects[path] = await request.aread()
                return httpx.Response(200)
            if request.method == "GET":
                if path not in self.objects:
                    return httpx.Response(404)
                return httpx.Response(200, content=self.objects[path])
            if request.method == "DELETE":
                self.objects.pop(path, None)
                return httpx.Response(204)
            return httpx.Response(405)

        return httpx.MockTransport(_handler)


class _FakeArtifactsRepo:
    def __init__(self, *, fail_save: bool = False) -> None:
        self.saved: dict[tuple[str, uuid.UUID], Artifact] = {}
        self._fail_save = fail_save

    async def save(self, artifact: Artifact) -> None:
        if self._fail_save:
            raise RuntimeError("模拟数据库落库失败")
        self.saved[(artifact.tenant_id, artifact.id)] = artifact

    async def get(self, artifact_id: uuid.UUID, tenant_id: str) -> Artifact | None:
        return self.saved.get((tenant_id, artifact_id))


class _FakeUow:
    def __init__(self, repo: _FakeArtifactsRepo) -> None:
        self.artifacts = repo
        self.committed = False

    async def __aenter__(self) -> _FakeUow:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    async def commit(self) -> None:
        self.committed = True


def _s3_config(*, use_path_style: bool = True, public_endpoint_url: str = "") -> S3StorageConfig:
    return S3StorageConfig(
        endpoint_url="http://minio.internal:9000",
        public_endpoint_url=public_endpoint_url,
        bucket="agentos-prod",
        region="cn-hangzhou",
        access_key_id="AKIA_TEST_KEY",
        secret_access_key="super-secret-signing-key",
        key_prefix="artifacts",
        use_path_style=use_path_style,
    )


@pytest.mark.asyncio
async def test_s3_client_sigv4_put_get_delete_and_presign() -> None:
    """验证 AWS SigV4 请求头签名、对象存取以及 path/virtual-hosted 预签名 URL。"""
    s3 = _FakeMemoryS3()
    client = S3ObjectClient(_s3_config(), transport=s3.transport())
    try:
        key = "artifacts/t1/task-1/report.pdf"
        await client.put_object(key=key, content=b"%PDF-1.4-test", content_type="application/pdf")

        # 校验 SigV4 Authorization 与必需头
        put_req = s3.requests[0]
        auth = put_req.headers["Authorization"]
        assert auth.startswith("AWS4-HMAC-SHA256 Credential=AKIA_TEST_KEY/")
        assert "SignedHeaders=" in auth
        assert "Signature=" in auth
        assert "x-amz-date" in put_req.headers

        loaded = await client.get_object(key=key)
        assert loaded == b"%PDF-1.4-test"

        await client.delete_object(key=key)
        with pytest.raises(NotFoundError):
            await client.get_object(key=key)

        # path-style vs virtual-hosted-style + public_endpoint_url 覆盖
        pub_client = S3ObjectClient(
            _s3_config(
                use_path_style=False,
                public_endpoint_url="https://oss.example.com",
            ),
            transport=s3.transport(),
        )
        try:
            url = pub_client.generate_presigned_get_url(
                key=key,
                expires_seconds=600,
                display_name="月度报告.pdf",
                download=True,
                now=datetime(2026, 12, 12, 6, 0, 0, tzinfo=UTC),
            )
            parsed = urlparse(url)
            assert parsed.scheme == "https"
            assert parsed.netloc == "agentos-prod.oss.example.com"
            qs = parse_qs(parsed.query)
            assert qs["X-Amz-Algorithm"] == ["AWS4-HMAC-SHA256"]
            assert qs["X-Amz-Expires"] == ["600"]
            assert qs["X-Amz-SignedHeaders"] == ["host"]
            assert "X-Amz-Signature" in qs
            assert "attachment;" in qs["response-content-disposition"][0]
        finally:
            await pub_client.aclose()
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_s3_sink_uploads_and_rolls_back_orphan_on_db_failure() -> None:
    """验证 S3ArtifactSink 正常写入路径消毒，且 DB 失败时自动 DELETE 孤儿对象。"""
    s3 = _FakeMemoryS3()
    client = S3ObjectClient(_s3_config(), transport=s3.transport())
    try:
        # 1. 正常写入
        ok_repo = _FakeArtifactsRepo()
        factory = S3ArtifactSinkFactory(client=client, uow_factory=lambda: _FakeUow(ok_repo))  # type: ignore[arg-type, return-value]
        task_id = str(uuid.uuid4())
        sink = factory.build(
            tenant_id="tenant-a",
            session_id=str(uuid.uuid4()),
            task_id=task_id,
            run_id=str(uuid.uuid4()),
            step_id="call_1",
        )
        assert isinstance(sink, S3ArtifactSink)
        written = await sink.write(
            display_name="../../evil\\财务报表.xlsx",
            content=b"excel-bytes",
            mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            artifact_type=ArtifactType.DOCUMENT,
        )
        assert written.display_name == "财务报表.xlsx"
        saved = ok_repo.saved[("tenant-a", uuid.UUID(written.artifact_id))]
        assert saved.storage_uri.startswith(
            f"s3://agentos-prod/artifacts/tenant-a/{task_id}/{written.artifact_id}.xlsx"
        )
        assert len(s3.objects) == 1

        # 2. DB 登记失败时必须回滚删除 S3 对象，不留孤儿
        fail_repo = _FakeArtifactsRepo(fail_save=True)
        fail_factory = S3ArtifactSinkFactory(
            client=client,
            uow_factory=lambda: _FakeUow(fail_repo),  # type: ignore[arg-type, return-value]
        )
        fail_sink = fail_factory.build(
            tenant_id="tenant-a",
            session_id=None,
            task_id=task_id,
            run_id=None,
            step_id=None,
        )
        assert fail_sink is not None
        with pytest.raises(ArtifactStorageError, match="产物登记失败"):
            await fail_sink.write(
                display_name="bad.txt",
                content=b"orphan",
                mime_type="text/plain",
                artifact_type=ArtifactType.TEXT,
            )
        # 原来只保留第 1 个合法对象，失败的孤儿对象已被删除
        assert len(s3.objects) == 1
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_composite_reader_and_execution_store_enforce_tenant_boundaries(
    tmp_path: Path,
) -> None:
    """验证 CompositeArtifactBlobReader 双协议兼容（s3:// + file://）及跨租户/篡改拦截。"""
    s3 = _FakeMemoryS3()
    client = S3ObjectClient(_s3_config(), transport=s3.transport())
    repo = _FakeArtifactsRepo()
    store = S3ExecutionArtifactStore(
        client=client,
        uow_factory=lambda: _FakeUow(repo),  # type: ignore[arg-type, return-value]
        local_fallback_root=tmp_path,
    )
    reader = CompositeArtifactBlobReader(s3_client=client, local_root=tmp_path)
    try:
        tid = uuid.uuid4()
        art = await store.write_bytes(
            tenant_id="t1",
            task_id=tid,
            run_id=None,
            display_name="output.txt",
            content=b"hello-s3",
            mime_type="text/plain",
            artifact_type=ArtifactType.TEXT,
        )
        loaded = await store.read_bytes(tenant_id="t1", artifact_id=art.id)
        assert loaded is not None and loaded[1] == b"hello-s3"
        assert await store.read_bytes(tenant_id="t2", artifact_id=art.id) is None
        assert await reader.read_bytes(art) == b"hello-s3"
        assert reader.generate_presigned_url(art) is not None

        # 篡改 storage_uri 试图跨租户或跨桶读取必须被拒绝
        tampered = Artifact(
            id=art.id,
            tenant_id="t2",
            task_id=art.task_id,
            run_id=art.run_id,
            step_id=art.step_id,
            artifact_type=art.artifact_type,
            display_name=art.display_name,
            storage_uri=art.storage_uri,  # 仍是 t1 前缀，但声称 tenant_id=t2
            mime_type=art.mime_type,
            size_bytes=art.size_bytes,
            status=art.status,
            metadata=art.metadata,
            created_at=art.created_at,
            updated_at=art.updated_at,
        )
        with pytest.raises(PolicyViolationError, match="受管前缀"):
            await reader.read_bytes(tampered)

        # 历史 file:// 兼容读取与目录越界拦截
        legacy_file = tmp_path / "legacy.txt"
        legacy_file.write_bytes(b"legacy-disk")
        legacy_art = Artifact(
            id=uuid.uuid4(),
            tenant_id="t1",
            task_id=tid,
            run_id=uuid.uuid4(),
            step_id=None,
            artifact_type=ArtifactType.TEXT,
            display_name="legacy.txt",
            storage_uri=legacy_file.resolve().as_uri(),
            mime_type="text/plain",
            size_bytes=11,
            status=art.status,
            metadata={},
            created_at=art.created_at,
            updated_at=art.updated_at,
        )
        assert await reader.read_bytes(legacy_art) == b"legacy-disk"
        assert reader.generate_presigned_url(legacy_art) is None

        outside = Artifact(
            id=uuid.uuid4(),
            tenant_id="t1",
            task_id=tid,
            run_id=uuid.uuid4(),
            step_id=None,
            artifact_type=ArtifactType.TEXT,
            display_name="secret.txt",
            storage_uri=(tmp_path.parent / "outside.txt").resolve().as_uri(),
            mime_type="text/plain",
            size_bytes=1,
            status=art.status,
            metadata={},
            created_at=art.created_at,
            updated_at=art.updated_at,
        )
        with pytest.raises(PolicyViolationError, match="受管目录"):
            await reader.read_bytes(outside)
    finally:
        await client.aclose()


def test_app_config_validates_s3_backend_fields() -> None:
    """验证启用 AGENTOS_ARTIFACT_STORAGE_BACKEND=s3 时校验必填项。"""
    with pytest.raises(ConfigurationError, match="AGENTOS_S3_BUCKET"):
        AppConfig.from_env(
            {
                "AGENTOS_ARTIFACT_STORAGE_BACKEND": "s3",
                "AGENTOS_S3_ENDPOINT_URL": "http://127.0.0.1:9000",
                "AGENTOS_S3_ACCESS_KEY_ID": "ak",
                "AGENTOS_S3_SECRET_ACCESS_KEY": "sk",
            }
        )
    cfg = AppConfig.from_env(
        {
            "AGENTOS_ARTIFACT_STORAGE_BACKEND": "s3",
            "AGENTOS_S3_ENDPOINT_URL": "http://127.0.0.1:9000",
            "AGENTOS_S3_BUCKET": "bucket",
            "AGENTOS_S3_ACCESS_KEY_ID": "ak",
            "AGENTOS_S3_SECRET_ACCESS_KEY": "sk",
            "AGENTOS_S3_USE_PATH_STYLE": "false",
        }
    )
    assert cfg.artifact_storage_backend == "s3"
    assert cfg.s3_use_path_style is False
