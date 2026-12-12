"""S3 / MinIO / 阿里云 OSS 兼容对象存储适配器（纯 httpx + 标准库 SigV4，零额外 SDK 依赖）。

设计要点：
- 实现标准的 AWS Signature Version 4（AWS4-HMAC-SHA256）请求头签名与 URL 预签名，
  兼容 AWS S3、MinIO、阿里云 OSS（S3 兼容端点）、腾讯云 COS 与 Ceph RGW。
- 支持 path-style（MinIO / 自建网关常用）与 virtual-hosted-style（阿里云 OSS / AWS 常用）。
- 支持 ``public_endpoint_url`` 分离内网上传端点与浏览器公网预签名下载端点。
- 与 ``LocalArtifactSink`` / ``LocalExecutionArtifactStore`` 保持完全一致的边界约束：
  对象键固定为 ``{prefix}/{tenant_id}/{task_id}/{artifact_id}[.{ext}]``，先传对象再登记数据库，
  数据库登记失败自动 DELETE 清理孤儿对象。
- ``CompositeArtifactBlobReader`` 同时兼容 ``s3://`` 与历史 ``file://``，支持多副本平滑迁移。
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import os
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote, unquote, urlparse
from urllib.request import url2pathname

import httpx

from agentos.domain.artifact import Artifact, ArtifactType
from agentos.domain.errors import NotFoundError, PolicyViolationError
from agentos.domain.ports import UnitOfWork
from agentos.infrastructure.storage.local_artifact_store import (
    ArtifactStorageError,
    sanitize_display_name,
)
from agentos.infrastructure.tools.tool_context import (
    ArtifactSink,
    ArtifactSinkFactory,
    WrittenArtifact,
)

LOGGER = logging.getLogger(__name__)

_MAX_FILE_BYTES = 32 * 1024 * 1024
_EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


@dataclass(frozen=True, slots=True)
class S3StorageConfig:
    """S3 兼容对象存储连接配置；凭据只存内存不进入日志或异常。"""

    endpoint_url: str
    bucket: str
    access_key_id: str
    secret_access_key: str
    region: str = "us-east-1"
    key_prefix: str = "artifacts"
    use_path_style: bool = True
    timeout_seconds: float = 30.0
    presign_expires_seconds: int = 300
    public_endpoint_url: str = ""

    def normalized_prefix(self) -> str:
        """规整化对象前缀（去除首尾斜杠）。"""
        return "/".join(seg for seg in self.key_prefix.strip().split("/") if seg)


def _hmac_sha256(key: bytes, message: str) -> bytes:
    return hmac.new(key, message.encode("utf-8"), hashlib.sha256).digest()


def _signing_key(secret_key: str, date_stamp: str, region: str, service: str = "s3") -> bytes:
    k_date = _hmac_sha256(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, service)
    return _hmac_sha256(k_service, "aws4_request")


def _encode_uri_path(path: str) -> str:
    """遵循 SigV4 规范编码 URI 路径（保留正斜杠与未保留字符）。"""
    return quote(path if path.startswith("/") else "/" + path, safe="/-_.~")


def _canonical_query(params: dict[str, str]) -> str:
    encoded_pairs = [(quote(k, safe="-_.~"), quote(v, safe="-_.~")) for k, v in params.items()]
    encoded_pairs.sort()
    return "&".join(f"{k}={v}" for k, v in encoded_pairs)


def _content_disposition_value(display_name: str, *, download: bool) -> str:
    disposition = "attachment" if download else "inline"
    ascii_name = display_name.encode("ascii", "replace").decode("ascii").replace('"', "_")
    encoded_name = quote(display_name, safe="")
    return f"{disposition}; filename=\"{ascii_name}\"; filename*=UTF-8''{encoded_name}"


class S3ObjectClient:
    """基于 httpx 与 AWS SigV4 的轻量级异步 S3 对象读写客户端。"""

    def __init__(
        self,
        config: S3StorageConfig,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if not config.endpoint_url.strip():
            raise ArtifactStorageError("S3 endpoint_url 不能为空")
        if not config.bucket.strip():
            raise ArtifactStorageError("S3 bucket 不能为空")
        if not config.access_key_id.strip() or not config.secret_access_key.strip():
            raise ArtifactStorageError("S3 access_key_id 与 secret_access_key 不能为空")
        self._config = config
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(config.timeout_seconds),
            transport=transport,
        )

    @property
    def config(self) -> S3StorageConfig:
        return self._config

    async def aclose(self) -> None:
        """释放底层 HTTP 连接池。"""
        await self._client.aclose()

    def build_object_key(
        self,
        *,
        tenant_id: str,
        task_id: str,
        artifact_id: uuid.UUID,
        extension: str,
    ) -> str:
        """按租户/任务/产物 ID 生成服务端受控对象键。"""
        file_name = f"{artifact_id}.{extension}" if extension else str(artifact_id)
        prefix = self._config.normalized_prefix()
        if prefix:
            return f"{prefix}/{tenant_id}/{task_id}/{file_name}"
        return f"{tenant_id}/{task_id}/{file_name}"

    def _resolve_target(
        self,
        key: str,
        *,
        for_presign: bool = False,
        bucket_override: str | None = None,
    ) -> tuple[str, str, str]:
        """计算目标（origin, host_header, canonical_path）。"""
        raw_endpoint = (
            self._config.public_endpoint_url.strip()
            if for_presign and self._config.public_endpoint_url.strip()
            else self._config.endpoint_url.strip()
        )
        parsed = urlparse(raw_endpoint)
        if not parsed.scheme or not parsed.netloc:
            raise ArtifactStorageError("S3 端点 URL 必须包含协议与主机名")
        bucket = bucket_override or self._config.bucket
        base_path = parsed.path.rstrip("/")
        clean_key = key.lstrip("/")
        if self._config.use_path_style:
            host = parsed.netloc
            canonical_path = _encode_uri_path(f"{base_path}/{bucket}/{clean_key}")
            origin = f"{parsed.scheme}://{host}"
        else:
            host = f"{bucket}.{parsed.netloc}"
            canonical_path = _encode_uri_path(f"{base_path}/{clean_key}")
            origin = f"{parsed.scheme}://{host}"
        return origin, host, canonical_path

    def _sign_headers(
        self,
        *,
        method: str,
        host: str,
        canonical_path: str,
        payload_sha256: str,
        extra_headers: dict[str, str] | None = None,
        now: datetime | None = None,
    ) -> dict[str, str]:
        current = now or datetime.now(UTC)
        amz_date = current.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = current.strftime("%Y%m%d")

        headers: dict[str, str] = {
            "host": host,
            "x-amz-content-sha256": payload_sha256,
            "x-amz-date": amz_date,
        }
        if extra_headers:
            for k, v in extra_headers.items():
                headers[k.lower()] = v.strip()

        sorted_keys = sorted(headers.keys())
        canonical_headers = "".join(f"{k}:{headers[k]}\n" for k in sorted_keys)
        signed_headers = ";".join(sorted_keys)

        canonical_request = "\n".join(
            [
                method.upper(),
                canonical_path,
                "",
                canonical_headers,
                signed_headers,
                payload_sha256,
            ]
        )
        credential_scope = f"{date_stamp}/{self._config.region}/s3/aws4_request"
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                credential_scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )
        signing_key = _signing_key(
            self._config.secret_access_key,
            date_stamp,
            self._config.region,
        )
        signature = hmac.new(
            signing_key, string_to_sign.encode("utf-8"), hashlib.sha256
        ).hexdigest()
        auth_header = (
            f"AWS4-HMAC-SHA256 Credential={self._config.access_key_id}/{credential_scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        )

        outgoing = {k: v for k, v in headers.items() if k != "host"}
        outgoing["Authorization"] = auth_header
        return outgoing

    async def put_object(
        self,
        *,
        key: str,
        content: bytes,
        content_type: str,
    ) -> None:
        """上传对象字节到受管 Bucket。"""
        origin, host, canonical_path = self._resolve_target(key)
        payload_hash = hashlib.sha256(content).hexdigest()
        headers = self._sign_headers(
            method="PUT",
            host=host,
            canonical_path=canonical_path,
            payload_sha256=payload_hash,
            extra_headers={"content-type": content_type or "application/octet-stream"},
        )
        url = f"{origin}{canonical_path}"
        try:
            resp = await self._client.put(url, content=content, headers=headers)
        except httpx.HTTPError as exc:
            raise ArtifactStorageError(f"上传对象存储失败：{exc}") from exc
        if resp.status_code not in (200, 201, 204):
            raise ArtifactStorageError(
                f"对象存储 PUT 返回异常状态码 {resp.status_code}（bucket={self._config.bucket}）"
            )

    async def get_object(
        self,
        *,
        key: str,
        bucket: str | None = None,
    ) -> bytes:
        """从对象存储读取完整字节；404 时抛 NotFoundError。"""
        origin, host, canonical_path = self._resolve_target(key, bucket_override=bucket)
        headers = self._sign_headers(
            method="GET",
            host=host,
            canonical_path=canonical_path,
            payload_sha256=_EMPTY_SHA256,
        )
        url = f"{origin}{canonical_path}"
        try:
            resp = await self._client.get(url, headers=headers)
        except httpx.HTTPError as exc:
            raise ArtifactStorageError(f"读取对象存储失败：{exc}") from exc
        if resp.status_code == 404:
            raise NotFoundError("ArtifactObject", key)
        if resp.status_code != 200:
            target_bucket = bucket or self._config.bucket
            raise ArtifactStorageError(
                f"对象存储 GET 返回异常状态码 {resp.status_code}（bucket={target_bucket}）"
            )
        return resp.content

    async def delete_object(self, *, key: str, bucket: str | None = None) -> None:
        """清理孤儿对象；失败仅记日志不抛二次异常，避免掩盖主错误。"""
        origin, host, canonical_path = self._resolve_target(key, bucket_override=bucket)
        headers = self._sign_headers(
            method="DELETE",
            host=host,
            canonical_path=canonical_path,
            payload_sha256=_EMPTY_SHA256,
        )
        url = f"{origin}{canonical_path}"
        try:
            await self._client.delete(url, headers=headers)
        except httpx.HTTPError:
            LOGGER.warning("回滚清理 S3 孤儿对象失败", extra={"key": key})

    def generate_presigned_get_url(
        self,
        *,
        key: str,
        expires_seconds: int = 300,
        display_name: str | None = None,
        download: bool = False,
        bucket: str | None = None,
        now: datetime | None = None,
    ) -> str:
        """生成 AWS SigV4 预签名 GET URL。"""
        ttl = max(10, min(int(expires_seconds), 86_400))
        origin, host, canonical_path = self._resolve_target(
            key, for_presign=True, bucket_override=bucket
        )
        current = now or datetime.now(UTC)
        amz_date = current.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = current.strftime("%Y%m%d")
        credential_scope = f"{date_stamp}/{self._config.region}/s3/aws4_request"

        query_params: dict[str, str] = {
            "X-Amz-Algorithm": "AWS4-HMAC-SHA256",
            "X-Amz-Credential": f"{self._config.access_key_id}/{credential_scope}",
            "X-Amz-Date": amz_date,
            "X-Amz-Expires": str(ttl),
            "X-Amz-SignedHeaders": "host",
        }
        if display_name:
            query_params["response-content-disposition"] = _content_disposition_value(
                display_name, download=download
            )

        canonical_qs = _canonical_query(query_params)
        canonical_request = "\n".join(
            [
                "GET",
                canonical_path,
                canonical_qs,
                f"host:{host}\n",
                "host",
                "UNSIGNED-PAYLOAD",
            ]
        )
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                credential_scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )
        signing_key = _signing_key(
            self._config.secret_access_key,
            date_stamp,
            self._config.region,
        )
        signature = hmac.new(
            signing_key, string_to_sign.encode("utf-8"), hashlib.sha256
        ).hexdigest()
        return f"{origin}{canonical_path}?{canonical_qs}&X-Amz-Signature={signature}"


def _optional_uuid(raw: str | None) -> uuid.UUID | None:
    if not raw:
        return None
    try:
        return uuid.UUID(str(raw))
    except (ValueError, TypeError, AttributeError):
        return None


def _with_storage_uri(artifact: Artifact, *, storage_uri: str) -> Artifact:
    return Artifact(
        id=artifact.id,
        tenant_id=artifact.tenant_id,
        task_id=artifact.task_id,
        run_id=artifact.run_id,
        step_id=artifact.step_id,
        artifact_type=artifact.artifact_type,
        display_name=artifact.display_name,
        storage_uri=storage_uri,
        mime_type=artifact.mime_type,
        size_bytes=artifact.size_bytes,
        status=artifact.status,
        metadata=artifact.metadata,
        created_at=artifact.created_at,
        updated_at=artifact.updated_at,
    )


def _parse_s3_uri_for_tenant(
    artifact: Artifact,
    *,
    expected_bucket: str,
    expected_prefix: str,
) -> tuple[str, str]:
    """解析并校验 s3://bucket/key，防止数据库 URI 被篡改跨桶/跨租户读取。"""
    parsed = urlparse(artifact.storage_uri)
    if parsed.scheme != "s3":
        raise PolicyViolationError("产物存储协议不是 s3://")
    bucket = parsed.netloc.strip()
    key = unquote(parsed.path).lstrip("/")
    if not bucket or not key or bucket != expected_bucket:
        raise PolicyViolationError("产物所属 Bucket 与系统配置不一致，拒绝读取")
    prefix = expected_prefix.strip("/")
    tenant_prefix = f"{prefix}/{artifact.tenant_id}/" if prefix else f"{artifact.tenant_id}/"
    if ".." in key.split("/") or not key.startswith(tenant_prefix):
        raise PolicyViolationError("产物对象键不在当前租户受管前缀内，拒绝读取")
    return bucket, key


def _read_local_file_checked(storage_uri: str, local_root: Path, artifact_id: str) -> bytes:
    """在工作线程中校验受管根目录边界并读取历史 file:// 产物字节。"""
    parsed = urlparse(storage_uri)
    root = local_root.resolve()
    try:
        path = Path(url2pathname(unquote(parsed.path))).resolve()
    except (OSError, ValueError) as exc:
        raise NotFoundError("Artifact", artifact_id) from exc
    if root != path and root not in path.parents:
        raise PolicyViolationError("产物路径不在受管目录内")
    try:
        return path.read_bytes()
    except OSError as exc:
        raise NotFoundError("Artifact", artifact_id) from exc


class S3ArtifactSink(ArtifactSink):
    """将工具生成的产物字节上传至 S3 兼容对象存储并登记 READY 行。"""

    def __init__(
        self,
        *,
        client: S3ObjectClient,
        uow_factory: Callable[[], UnitOfWork],
        tenant_id: str,
        session_id: str | None,
        task_id: str | None,
        run_id: str | None,
        step_id: str | None,
    ) -> None:
        self._client = client
        self._uow_factory = uow_factory
        self._tenant_id = tenant_id
        self._session_id = session_id
        self._task_id = task_id
        self._run_id = run_id
        self._step_id = step_id

    async def write(
        self,
        *,
        display_name: str,
        content: bytes,
        mime_type: str,
        artifact_type: ArtifactType,
        metadata: dict[str, object] | None = None,
    ) -> WrittenArtifact:
        if len(content) > _MAX_FILE_BYTES:
            raise ArtifactStorageError(
                f"产物超过 {_MAX_FILE_BYTES // (1024 * 1024)} MiB 上限，请拆分后重试"
            )
        if not content:
            raise ArtifactStorageError("产物内容为空，未写入")

        safe_name = sanitize_display_name(display_name)
        extension = safe_name.rpartition(".")[2].lower() if "." in safe_name else ""
        artifact = Artifact.create(
            tenant_id=self._tenant_id,
            task_id=uuid.UUID(str(self._task_id)) if self._task_id else uuid.uuid4(),
            run_id=uuid.UUID(str(self._run_id)) if self._run_id else uuid.uuid4(),
            step_id=_optional_uuid(self._step_id),
            artifact_type=artifact_type,
            display_name=safe_name,
            storage_uri="",
            mime_type=mime_type,
            metadata={"session_id": self._session_id, **(metadata or {})},
        )
        key = self._client.build_object_key(
            tenant_id=self._tenant_id,
            task_id=str(self._task_id or "no-task"),
            artifact_id=artifact.id,
            extension=extension,
        )
        await self._client.put_object(key=key, content=content, content_type=mime_type)

        bucket = self._client.config.bucket
        ready_artifact = _with_storage_uri(
            artifact.mark_ready(size_bytes=len(content)),
            storage_uri=f"s3://{bucket}/{key}",
        )
        try:
            uow = self._uow_factory()
            async with uow as u:
                await u.artifacts.save(ready_artifact)
                await u.commit()
        except Exception as exc:
            await self._client.delete_object(key=key, bucket=bucket)
            raise ArtifactStorageError(f"产物登记失败：{exc}") from exc

        return WrittenArtifact(
            artifact_id=str(ready_artifact.id),
            display_name=safe_name,
            mime_type=mime_type,
            size_bytes=len(content),
            artifact_type=artifact_type,
        )


class S3ArtifactSinkFactory(ArtifactSinkFactory):
    """按调用上下文构建 S3ArtifactSink；缺少租户或合法 task_id 时返回 None。"""

    def __init__(
        self,
        *,
        client: S3ObjectClient,
        uow_factory: Callable[[], UnitOfWork],
    ) -> None:
        self._client = client
        self._uow_factory = uow_factory

    def build(
        self,
        *,
        tenant_id: str,
        session_id: str | None,
        task_id: str | None,
        run_id: str | None,
        step_id: str | None,
    ) -> ArtifactSink | None:
        if not tenant_id or not task_id:
            return None
        try:
            uuid.UUID(str(task_id))
        except (ValueError, TypeError):
            return None
        return S3ArtifactSink(
            client=self._client,
            uow_factory=self._uow_factory,
            tenant_id=tenant_id,
            session_id=session_id,
            task_id=task_id,
            run_id=run_id,
            step_id=step_id,
        )


class S3ExecutionArtifactStore:
    """Durable Execution 附件与大结果的对象存储实现，兼容读取历史 file:// 产物。"""

    def __init__(
        self,
        *,
        client: S3ObjectClient,
        uow_factory: Callable[[], UnitOfWork],
        local_fallback_root: str | os.PathLike[str] | None = None,
    ) -> None:
        self._client = client
        self._uow_factory = uow_factory
        self._local_fallback_root = (
            Path(local_fallback_root).expanduser()
            if local_fallback_root and str(local_fallback_root).strip()
            else None
        )

    async def write_bytes(
        self,
        *,
        tenant_id: str,
        task_id: uuid.UUID,
        run_id: uuid.UUID | None,
        display_name: str,
        content: bytes,
        mime_type: str,
        artifact_type: ArtifactType,
        metadata: dict[str, object] | None = None,
    ) -> Artifact:
        if len(content) > _MAX_FILE_BYTES:
            raise ArtifactStorageError(
                f"执行产物超过 {_MAX_FILE_BYTES // (1024 * 1024)} MiB 上限，拒绝写入"
            )
        if not content:
            raise ArtifactStorageError("执行产物内容为空，未写入")

        safe_name = sanitize_display_name(display_name)
        extension = safe_name.rpartition(".")[2].lower() if "." in safe_name else ""
        artifact = Artifact.create(
            tenant_id=tenant_id,
            task_id=task_id,
            run_id=run_id or uuid.uuid4(),
            step_id=None,
            artifact_type=artifact_type,
            display_name=safe_name,
            storage_uri="",
            mime_type=mime_type,
            metadata=dict(metadata or {}),
        )
        key = self._client.build_object_key(
            tenant_id=tenant_id,
            task_id=str(task_id),
            artifact_id=artifact.id,
            extension=extension,
        )
        await self._client.put_object(key=key, content=content, content_type=mime_type)
        bucket = self._client.config.bucket
        ready_artifact = _with_storage_uri(
            artifact.mark_ready(size_bytes=len(content)),
            storage_uri=f"s3://{bucket}/{key}",
        )
        try:
            uow = self._uow_factory()
            async with uow as u:
                await u.artifacts.save(ready_artifact)
                await u.commit()
        except Exception as exc:
            await self._client.delete_object(key=key, bucket=bucket)
            raise ArtifactStorageError(f"执行产物登记失败：{exc}") from exc
        return ready_artifact

    async def read_bytes(
        self,
        *,
        tenant_id: str,
        artifact_id: uuid.UUID,
    ) -> tuple[Artifact, bytes] | None:
        uow = self._uow_factory()
        async with uow as u:
            artifact = await u.artifacts.get(artifact_id, tenant_id)
        if artifact is None:
            return None

        parsed = urlparse(artifact.storage_uri)
        if parsed.scheme == "s3":
            try:
                bucket, key = _parse_s3_uri_for_tenant(
                    artifact,
                    expected_bucket=self._client.config.bucket,
                    expected_prefix=self._client.config.normalized_prefix(),
                )
                content = await self._client.get_object(key=key, bucket=bucket)
            except (PolicyViolationError, NotFoundError, ArtifactStorageError):
                return None
            return artifact, content

        if parsed.scheme == "file" and self._local_fallback_root is not None:
            try:
                content = await asyncio.to_thread(
                    _read_local_file_checked,
                    artifact.storage_uri,
                    self._local_fallback_root,
                    str(artifact.id),
                )
            except (PolicyViolationError, NotFoundError):
                return None
            return artifact, content
        return None


class CompositeArtifactBlobReader:
    """支持 s3:// 与 file:// 的统一产物读取器，保障切换对象存储后历史文件仍可读。"""

    def __init__(
        self,
        *,
        s3_client: S3ObjectClient | None = None,
        local_root: str | os.PathLike[str] | None = None,
    ) -> None:
        self._s3_client = s3_client
        self._local_root = (
            Path(local_root).expanduser().resolve()
            if local_root and str(local_root).strip()
            else None
        )

    async def read_bytes(self, artifact: Artifact) -> bytes:
        parsed = urlparse(artifact.storage_uri)
        if parsed.scheme == "s3":
            if self._s3_client is None:
                raise PolicyViolationError("当前实例未配置 S3 对象存储读取能力")
            bucket, key = _parse_s3_uri_for_tenant(
                artifact,
                expected_bucket=self._s3_client.config.bucket,
                expected_prefix=self._s3_client.config.normalized_prefix(),
            )
            try:
                return await self._s3_client.get_object(key=key, bucket=bucket)
            except NotFoundError as exc:
                raise NotFoundError("Artifact", str(artifact.id)) from exc

        if parsed.scheme == "file":
            if self._local_root is None:
                raise PolicyViolationError("当前实例未配置本地产物读取根目录")
            return await asyncio.to_thread(
                _read_local_file_checked,
                artifact.storage_uri,
                self._local_root,
                str(artifact.id),
            )

        raise PolicyViolationError("产物存储方式不支持在线读取")

    def generate_presigned_url(
        self,
        artifact: Artifact,
        *,
        expires_seconds: int = 300,
        download: bool = False,
    ) -> str | None:
        parsed = urlparse(artifact.storage_uri)
        if parsed.scheme != "s3" or self._s3_client is None:
            return None
        bucket, key = _parse_s3_uri_for_tenant(
            artifact,
            expected_bucket=self._s3_client.config.bucket,
            expected_prefix=self._s3_client.config.normalized_prefix(),
        )
        return self._s3_client.generate_presigned_get_url(
            key=key,
            bucket=bucket,
            expires_seconds=expires_seconds,
            display_name=artifact.display_name,
            download=download,
        )
