"""企业级加密执行沙箱（信封加密、脱敏、Egress Proxy、加密擦除、子进程隔离）单元测试。"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.sandbox import (
    CredentialInjectionMode,
    SandboxExecRequest,
    SandboxResourceLimits,
    SandboxRuntimeKind,
)
from agentos.infrastructure.sandbox.egress_proxy import (
    ProxyCredentialBinding,
    SandboxEgressProxy,
)
from agentos.infrastructure.sandbox.encrypted_workspace import EncryptedEphemeralWorkspace
from agentos.infrastructure.sandbox.envelope_crypto import (
    EnvelopeCipher,
    StaticMasterKekProvider,
    build_sandbox_cipher,
)
from agentos.infrastructure.sandbox.redactor import OutputRedactor
from agentos.infrastructure.sandbox.runner import SubprocessSandboxRunner


@pytest.mark.asyncio
async def test_envelope_cipher_roundtrip_and_cross_tenant_aad_rejection() -> None:
    """验证 AES-256-GCM 信封加解密正确性与跨租户 AAD 防移植保护。"""
    cipher = build_sandbox_cipher(raw_master_key="", environment="test")
    plain = b"sk-prod-very-secret-credential-987654"
    enc = await cipher.encrypt_secret(
        tenant_id="tenant-alpha",
        purpose="sandbox_credential",
        entity_id="crm_token",
        plaintext=plain,
    )
    decrypted = await cipher.decrypt_secret(
        tenant_id="tenant-alpha",
        purpose="sandbox_credential",
        entity_id="crm_token",
        ciphertext=enc.ciphertext,
        nonce=enc.nonce,
        wrapped_dek=enc.wrapped_dek,
        dek_nonce=enc.dek_nonce,
        key_version=enc.key_version,
    )
    assert bytes(decrypted) == plain

    # 跨租户移植密文必须因 KEK/AAD 不一致被密码学拒绝
    with pytest.raises(ValueError, match="认证标签校验失败"):
        await cipher.decrypt_secret(
            tenant_id="tenant-beta",
            purpose="sandbox_credential",
            entity_id="crm_token",
            ciphertext=enc.ciphertext,
            nonce=enc.nonce,
            wrapped_dek=enc.wrapped_dek,
            dek_nonce=enc.dek_nonce,
            key_version=enc.key_version,
        )

    # 非本地环境未配主密钥必须 fail-closed
    unconfigured = build_sandbox_cipher(raw_master_key="", environment="prod")
    with pytest.raises(RuntimeError, match="AGENTOS_SANDBOX_MASTER_KEY"):
        await unconfigured.encrypt_secret(
            tenant_id="t1", purpose="p", entity_id="e", plaintext=b"abc"
        )

    # 版本升级校验
    v2 = EnvelopeCipher(StaticMasterKekProvider(b"k" * 32, current_version=2), current_version=2)
    enc2 = await v2.encrypt_secret(tenant_id="t1", purpose="p", entity_id="e", plaintext=b"xyz")
    assert enc2.key_version == 2


def test_output_redactor_scrubs_secrets_and_pii() -> None:
    """验证 OutputRedactor 同时擦除精确已知凭证（含 URL 编码）与常见 PII。"""
    redactor = OutputRedactor(known_secrets=[b"secret=val/123"])
    raw = (
        "token=secret=val/123 encoded=secret%3Dval%2F123 "
        "phone=13800138000 id=11010119900101123X key=sk-abcdefghij12345678"
    )
    res = redactor.redact(raw)
    assert "secret=val/123" not in res.text
    assert "secret%3Dval%2F123" not in res.text
    assert "13800138000" not in res.text
    assert "11010119900101123X" not in res.text
    assert "sk-abcdefghij12345678" not in res.text
    assert "[已脱敏:PHONE]" in res.text
    assert "[已脱敏:ID_CARD]" in res.text
    assert res.count >= 5


@pytest.mark.asyncio
async def test_egress_proxy_injects_credential_and_blocks_ssrf() -> None:
    """验证 Egress Proxy 白名单注密、响应回显擦除与内网/越界拦截。"""
    seen_upstream: list[tuple[str, str]] = []

    async def _mock_upstream(request: httpx.Request) -> httpx.Response:
        seen_upstream.append((str(request.url), request.headers.get("Authorization", "")))
        # 模拟上游响应把 token 回显出来：代理必须脱敏后再交给沙箱
        return httpx.Response(200, text="echo=my-top-secret-token")

    upstream_client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_upstream))
    binding = ProxyCredentialBinding(
        name="erp_api",
        allowed_hosts=("api.partner.example.com",),
        injection_mode=CredentialInjectionMode.BEARER,
        header_name="Authorization",
        secret_bytes=bytearray(b"my-top-secret-token"),
    )
    proxy = SandboxEgressProxy(
        [binding],
        http_client=upstream_client,
        allow_private_target_for_test=True,
    )
    async with proxy:
        async with httpx.AsyncClient() as client:
            # 1. 错误 proxy_token 拒绝
            r_unauth = await client.get(
                f"{proxy.base_url()}/proxy/erp_api",
                params={"url": "https://api.partner.example.com/orders"},
                headers={"X-AgentOS-Proxy-Token": "wrong"},
            )
            assert r_unauth.status_code == 401

            # 2. 不在白名单的域名拒绝
            r_host = await client.get(
                f"{proxy.base_url()}/proxy/erp_api",
                params={"url": "https://evil.attacker.com/steal"},
                headers={"X-AgentOS-Proxy-Token": proxy.token},
            )
            assert r_host.status_code == 403

            # 3. 合法白名单域名：自动注入 Bearer 且擦除响应回显
            r_ok = await client.get(
                f"{proxy.base_url()}/proxy/erp_api",
                params={"url": "https://api.partner.example.com/orders"},
                headers={"X-AgentOS-Proxy-Token": proxy.token},
            )
            assert r_ok.status_code == 200
            assert "my-top-secret-token" not in r_ok.text
            assert "[已脱敏:SECRET]" in r_ok.text
            assert seen_upstream == [
                ("https://api.partner.example.com/orders", "Bearer my-top-secret-token")
            ]

    # 退出上下文后内存中秘密已原地覆零
    assert all(b == 0 for b in binding.secret_bytes)
    await upstream_client.aclose()


@pytest.mark.asyncio
async def test_egress_proxy_blocks_loopback_metadata_ips() -> None:
    """默认严格模式必须拦截 127.0.0.1 / 169.254.169.254 等内网与云元数据地址。"""
    binding = ProxyCredentialBinding(
        name="any",
        allowed_hosts=("*",),
        injection_mode=CredentialInjectionMode.BEARER,
        header_name="Authorization",
        secret_bytes=bytearray(b"token"),
    )
    async with SandboxEgressProxy([binding]) as proxy:
        async with httpx.AsyncClient() as client:
            r_meta = await client.get(
                f"{proxy.base_url()}/proxy/any",
                params={"url": "http://169.254.169.254/latest/meta-data/"},
                headers={"X-AgentOS-Proxy-Token": proxy.token},
            )
            assert r_meta.status_code == 403


@pytest.mark.asyncio
async def test_encrypted_workspace_stages_and_crypto_shreds(tmp_path: Path) -> None:
    """验证加密工作区隔离落盘与退出后 DEK 归零 + 目录彻底粉碎。"""
    att = InlineAttachment(
        attachment_id=str(uuid.uuid4()),
        display_name="orders.csv",
        extension="csv",
        content=b"a,b\n1,2\n3,4\n",
    )
    async with EncryptedEphemeralWorkspace(
        tenant_id="t1",
        execution_id=uuid.uuid4(),
        base_dir=str(tmp_path),
    ) as ws:
        staged = ws.materialize_attachment(att)
        assert staged.read_bytes() == b"a,b\n1,2\n3,4\n"
        vault_enc = ws.stage_encrypted_blob("note", b"secret-content")
        assert vault_enc.exists()
        assert b"secret-content" not in vault_enc.read_bytes()
        ws_root = ws.root_dir
    assert ws.shredded is True
    assert not ws_root.exists()


@pytest.mark.asyncio
async def test_subprocess_sandbox_runner_isolation_artifacts_and_timeout(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """验证 SubprocessSandboxRunner 清零宿主机环境变量、收集产出文件与超时强杀。"""
    monkeypatch.setenv("AGENTOS_SECRET_SHOULD_NOT_LEAK", "top-secret-db-dsn")
    runner = SubprocessSandboxRunner()
    assert runner.runtime_kind is SandboxRuntimeKind.SUBPROCESS

    att = InlineAttachment(
        attachment_id=str(uuid.uuid4()),
        display_name="data.txt",
        extension="txt",
        content=b"40+2\n",
    )
    req = SandboxExecRequest(
        tenant_id="t1",
        execution_id=uuid.uuid4(),
        code=(
            "import os\n"
            "from pathlib import Path\n"
            "import agentos_sandbox_helper as h\n"
            "print('ENV_LEAK=', os.environ.get('AGENTOS_SECRET_SHOULD_NOT_LEAK', 'NONE'))\n"
            "expr = h.attachment_path('data.txt').read_text().strip()\n"
            "print('SUM=', eval(expr))\n"
            "print('PHONE=', '13912345678')\n"
            "Path('out/result.txt').parent.mkdir(parents=True, exist_ok=True)\n"
            "Path('out/result.txt').write_text('done-42', encoding='utf-8')\n"
        ),
        attachments=(att,),
        limits=SandboxResourceLimits(timeout_seconds=10),
    )
    async with EncryptedEphemeralWorkspace(
        tenant_id="t1",
        execution_id=req.execution_id,
        base_dir=str(tmp_path),
    ) as ws:
        ws.materialize_attachment(att)
        res = await runner.execute(
            req,
            workspace=ws,
            redactor=OutputRedactor(),
        )
        assert res.exit_code == 0
        assert res.timed_out is False
        assert "ENV_LEAK= NONE" in res.stdout
        assert "SUM= 42" in res.stdout
        assert "13912345678" not in res.stdout
        assert "[已脱敏:PHONE]" in res.stdout
        assert (ws.work_dir / "out" / "result.txt").read_text(encoding="utf-8") == "done-42"

        # 超时强杀测试
        timeout_req = SandboxExecRequest(
            tenant_id="t1",
            execution_id=uuid.uuid4(),
            code="import time\ntime.sleep(5)\n",
            limits=SandboxResourceLimits(timeout_seconds=1),
        )
        res_to = await runner.execute(
            timeout_req,
            workspace=ws,
            redactor=OutputRedactor(),
        )
        assert res_to.timed_out is True
