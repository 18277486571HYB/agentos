"""可插拔隔离运行时驱动（Subprocess 资源配额隔离 / Docker / gVisor / Firecracker）。

安全隔离原则：
- **彻底清零宿主机环境变量**：不向子进程或容器透传宿主机 `os.environ` 中的数据库 DSN、
  大模型密钥、JWT 密钥等任何敏感配置；
- **内置轻量助手模块 ``agentos_sandbox_helper.py``**：自动注入工作区，沙箱脚本可通过
  ``list_attachments()`` / ``attachment_path(name)`` / ``proxy_request(...)`` 访问授权资源；
- **硬取消语义**：记录 ``execution_id → 进程/容器句柄``，支持真正的进程/容器级硬终止。
"""

from __future__ import annotations

import asyncio
import importlib
import logging
import os
import sys
import time
import uuid
from typing import Any, Protocol, runtime_checkable

from agentos.domain.sandbox import (
    SandboxExecRequest,
    SandboxExecResult,
    SandboxRuntimeKind,
)
from agentos.infrastructure.sandbox.encrypted_workspace import EncryptedEphemeralWorkspace
from agentos.infrastructure.sandbox.redactor import OutputRedactor

LOGGER = logging.getLogger(__name__)

_SANDBOX_HELPER_CODE = '''"""AgentOS 沙箱运行时安全助手（仅提供受控附件读取与 Egress 代理调用）。"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any


def workspace_dir() -> Path:
    return Path(os.environ["AGENTOS_WORKSPACE_DIR"])


def attachments_dir() -> Path:
    return Path(os.environ["AGENTOS_ATTACHMENTS_DIR"])


def list_attachments() -> list[str]:
    root = attachments_dir()
    if not root.exists():
        return []
    return sorted(p.name for p in root.iterdir() if p.is_file())


def attachment_path(name: str) -> Path:
    base = attachments_dir().resolve()
    target = (base / name).resolve()
    if base not in target.parents or not target.is_file():
        raise FileNotFoundError(f"沙箱附件不存在或越权访问：{name}")
    return target


def proxy_request(
    credential_name: str,
    method: str,
    target_url: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes | str | None = None,
    timeout: float = 20.0,
) -> tuple[int, dict[str, str], bytes]:
    proxy_base = os.environ.get("AGENTOS_EGRESS_PROXY_URL", "").strip()
    token = os.environ.get("AGENTOS_PROXY_TOKEN", "").strip()
    if not proxy_base or not token:
        raise RuntimeError("当前沙箱未启用网络凭证代理（无出站权限）")
    qs = urllib.parse.urlencode({"url": target_url})
    url = f"{proxy_base}/proxy/{urllib.parse.quote(credential_name, safe='')}?{qs}"
    payload: bytes | None
    if isinstance(body, str):
        payload = body.encode("utf-8")
    else:
        payload = body
    req_headers = dict(headers or {})
    req_headers["X-AgentOS-Proxy-Token"] = token
    req = urllib.request.Request(url=url, data=payload, headers=req_headers, method=method.upper())
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers.items()), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers.items()) if exc.headers else {}, exc.read()


def proxy_json(
    credential_name: str,
    method: str,
    target_url: str,
    *,
    headers: dict[str, str] | None = None,
    json_body: Any = None,
    timeout: float = 20.0,
) -> tuple[int, Any]:
    merged = {"Content-Type": "application/json", **(headers or {})}
    raw_body = (
        json.dumps(json_body, ensure_ascii=False).encode("utf-8") if json_body is not None else None
    )
    status, _, content = proxy_request(
        credential_name,
        method,
        target_url,
        headers=merged,
        body=raw_body,
        timeout=timeout,
    )
    text = content.decode("utf-8", errors="replace")
    try:
        return status, json.loads(text)
    except ValueError:
        return status, text
'''


@runtime_checkable
class SandboxRunner(Protocol):
    """沙箱执行驱动协议。"""

    @property
    def runtime_kind(self) -> SandboxRuntimeKind:
        """返回驱动对应的隔离类型。"""
        ...

    async def execute(
        self,
        request: SandboxExecRequest,
        *,
        workspace: EncryptedEphemeralWorkspace,
        redactor: OutputRedactor,
        proxy_url: str | None = None,
        proxy_token: str | None = None,
    ) -> SandboxExecResult:
        """在隔离环境中执行代码并经红线脱敏后返回结果。"""
        ...

    async def cancel(self, execution_id: uuid.UUID) -> bool:
        """硬终止运行中的沙箱进程或容器；若已停止返回 False。"""
        ...


def _clip_output(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return text[:limit] + f"\n...[输出超出 {limit} 字符限制已截断]"


_ENTRY_WRAPPER_CODE = (
    "import os, runpy, sys\n"
    "work_dir = os.environ.get('AGENTOS_WORKSPACE_DIR', '').strip()\n"
    "if work_dir and work_dir not in sys.path:\n"
    "    sys.path.insert(0, work_dir)\n"
    "runpy.run_path('main.py', run_name='__main__')\n"
)


def _prepare_entry_scripts(
    *,
    request: SandboxExecRequest,
    workspace: EncryptedEphemeralWorkspace,
) -> str:
    """在工作区写入安全辅助库、隔离入口包装与业务脚本，返回入口文件名。"""
    workspace.write_work_file("agentos_sandbox_helper.py", _SANDBOX_HELPER_CODE)
    workspace.write_work_file("main.py", request.code)
    workspace.write_work_file("_agentos_entry.py", _ENTRY_WRAPPER_CODE)
    return "_agentos_entry.py"


def _minimal_env(
    *,
    work_dir: str,
    attachments_dir: str,
    proxy_url: str | None,
    proxy_token: str | None,
    credential_names: tuple[str, ...],
    extra_path: str | None = None,
) -> dict[str, str]:
    """构造零宿主机密钥泄漏的最小隔离环境变量表。"""
    env: dict[str, str] = {
        "PYTHONIOENCODING": "utf-8",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONUNBUFFERED": "1",
        "AGENTOS_WORKSPACE_DIR": work_dir,
        "AGENTOS_ATTACHMENTS_DIR": attachments_dir,
        "PYTHONPATH": work_dir,
    }
    if extra_path:
        env["PATH"] = extra_path
    if proxy_url and proxy_token:
        env["AGENTOS_EGRESS_PROXY_URL"] = proxy_url
        env["AGENTOS_PROXY_TOKEN"] = proxy_token
        env["AGENTOS_CREDENTIAL_NAMES"] = ",".join(credential_names)
    return env


def _build_posix_preexec(memory_mb: int, cpu_seconds: int) -> Any:
    """Linux/POSIX 下在 fork 后施加 RLIMIT 硬限制；Windows 返回 None。"""
    if sys.platform == "win32" or os.name != "posix":
        return None
    try:
        res: Any = importlib.import_module("resource")
    except ImportError:
        return None

    mem_bytes = memory_mb * 1024 * 1024

    def _apply_limits() -> None:
        res.setrlimit(res.RLIMIT_AS, (mem_bytes, mem_bytes))
        res.setrlimit(res.RLIMIT_CPU, (cpu_seconds, cpu_seconds))
        res.setrlimit(res.RLIMIT_NOFILE, (64, 64))
        res.setrlimit(res.RLIMIT_FSIZE, (32 * 1024 * 1024, 32 * 1024 * 1024))

    return _apply_limits


class SubprocessSandboxRunner:
    """受控隔离 Python 子进程沙箱（清空宿主机 env + POSIX RLIMIT + 可硬杀）。"""

    runtime_kind = SandboxRuntimeKind.SUBPROCESS

    def __init__(self, *, python_executable: str | None = None) -> None:
        self._python = python_executable or sys.executable
        self._active: dict[uuid.UUID, asyncio.subprocess.Process] = {}

    async def execute(
        self,
        request: SandboxExecRequest,
        *,
        workspace: EncryptedEphemeralWorkspace,
        redactor: OutputRedactor,
        proxy_url: str | None = None,
        proxy_token: str | None = None,
    ) -> SandboxExecResult:
        entry = _prepare_entry_scripts(request=request, workspace=workspace)
        env = _minimal_env(
            work_dir=str(workspace.work_dir),
            attachments_dir=str(workspace.attachments_dir),
            proxy_url=proxy_url,
            proxy_token=proxy_token,
            credential_names=request.credential_names,
            extra_path=os.environ.get("PATH"),
        )
        # Windows 子进程运行 Python 需要 SYSTEMROOT 等基本系统库定位环境变量
        if os.name == "nt":
            for win_key in ("SYSTEMROOT", "WINDIR", "COMSPEC"):
                val = os.environ.get(win_key)
                if val:
                    env[win_key] = val

        started = time.monotonic()
        timed_out = False
        preexec = _build_posix_preexec(
            request.limits.memory_mb,
            max(1, int(request.limits.timeout_seconds * request.limits.cpu_quota) + 2),
        )
        proc = await asyncio.create_subprocess_exec(
            self._python,
            "-I",
            "-B",
            entry,
            cwd=str(workspace.work_dir),
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            preexec_fn=preexec,
        )
        self._active[request.execution_id] = proc
        try:
            try:
                raw_out, raw_err = await asyncio.wait_for(
                    proc.communicate(),
                    timeout=float(request.limits.timeout_seconds),
                )
            except TimeoutError:
                timed_out = True
                proc.kill()
                raw_out, raw_err = await proc.communicate()
        finally:
            self._active.pop(request.execution_id, None)

        duration_ms = int((time.monotonic() - started) * 1000)
        stdout_text = raw_out.decode("utf-8", errors="replace")
        stderr_text = raw_err.decode("utf-8", errors="replace")

        out_res = redactor.redact(stdout_text, include_pii=request.redact_output)
        err_res = redactor.redact(stderr_text, include_pii=request.redact_output)
        cats = tuple(dict.fromkeys([*out_res.categories, *err_res.categories]))

        return SandboxExecResult(
            exit_code=-1 if timed_out else int(proc.returncode or 0),
            stdout=_clip_output(out_res.text, request.limits.max_output_chars),
            stderr=_clip_output(err_res.text, request.limits.max_output_chars),
            timed_out=timed_out,
            redacted_count=out_res.count + err_res.count,
            redacted_categories=cats,
            egress_hosts=(),
            duration_ms=duration_ms,
            shredded=False,
            runtime_kind=self.runtime_kind,
        )

    async def cancel(self, execution_id: uuid.UUID) -> bool:
        proc = self._active.get(execution_id)
        if proc is None or proc.returncode is not None:
            return False
        try:
            proc.kill()
            await proc.wait()
            return True
        except ProcessLookupError:
            return False


class ContainerSandboxRunner:
    """容器 / gVisor(runsc) / Firecracker(kata-fc) 强隔离沙箱驱动。"""

    def __init__(
        self,
        *,
        runtime_kind: SandboxRuntimeKind = SandboxRuntimeKind.DOCKER,
        image: str = "python:3.11-slim",
        docker_bin: str = "docker",
    ) -> None:
        if runtime_kind is SandboxRuntimeKind.SUBPROCESS:
            raise ValueError("ContainerSandboxRunner 不接受 subprocess 类型")
        self.runtime_kind: SandboxRuntimeKind = runtime_kind
        self._image = image
        self._docker_bin = docker_bin
        self._active_containers: dict[uuid.UUID, str] = {}

    def build_docker_command(
        self,
        *,
        container_name: str,
        request: SandboxExecRequest,
        workspace: EncryptedEphemeralWorkspace,
        proxy_url: str | None,
        proxy_token: str | None,
    ) -> list[str]:
        """构造加固的容器启动参数（read-only 根文件系统 + drop all caps + 内存/CPU 限额）。"""
        cmd: list[str] = [
            self._docker_bin,
            "run",
            "--rm",
            "--name",
            container_name,
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--pids-limit=64",
            f"--memory={request.limits.memory_mb}m",
            f"--cpus={request.limits.cpu_quota}",
            "--tmpfs",
            "/tmp:rw,noexec,nosuid,size=64m",
            "-v",
            f"{workspace.work_dir}:/sandbox/work:ro",
            "-v",
            f"{workspace.attachments_dir}:/sandbox/attachments:ro",
            "-w",
            "/sandbox/work",
        ]
        if self.runtime_kind is SandboxRuntimeKind.GVISOR:
            cmd.extend(["--runtime=runsc"])
        elif self.runtime_kind is SandboxRuntimeKind.FIRECRACKER:
            cmd.extend(["--runtime=kata-fc"])

        if not proxy_url:
            cmd.extend(["--network=none"])
        else:
            cmd.extend(["--add-host=host.docker.internal:host-gateway"])

        container_env = _minimal_env(
            work_dir="/sandbox/work",
            attachments_dir="/sandbox/attachments",
            proxy_url=proxy_url,
            proxy_token=proxy_token,
            credential_names=request.credential_names,
        )
        for k, v in container_env.items():
            cmd.extend(["-e", f"{k}={v}"])

        cmd.extend([self._image, "python3", "-I", "-B", "/sandbox/work/main.py"])
        return cmd

    async def execute(
        self,
        request: SandboxExecRequest,
        *,
        workspace: EncryptedEphemeralWorkspace,
        redactor: OutputRedactor,
        proxy_url: str | None = None,
        proxy_token: str | None = None,
    ) -> SandboxExecResult:
        _prepare_entry_scripts(request=request, workspace=workspace)
        container_name = f"agentos-sbx-{request.execution_id.hex[:16]}"
        cmd = self.build_docker_command(
            container_name=container_name,
            request=request,
            workspace=workspace,
            proxy_url=proxy_url,
            proxy_token=proxy_token,
        )
        started = time.monotonic()
        timed_out = False
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        self._active_containers[request.execution_id] = container_name
        try:
            try:
                raw_out, raw_err = await asyncio.wait_for(
                    proc.communicate(),
                    timeout=float(request.limits.timeout_seconds),
                )
            except TimeoutError:
                timed_out = True
                await self.cancel(request.execution_id)
                proc.kill()
                raw_out, raw_err = await proc.communicate()
        finally:
            self._active_containers.pop(request.execution_id, None)

        duration_ms = int((time.monotonic() - started) * 1000)
        out_res = redactor.redact(
            raw_out.decode("utf-8", errors="replace"),
            include_pii=request.redact_output,
        )
        err_res = redactor.redact(
            raw_err.decode("utf-8", errors="replace"),
            include_pii=request.redact_output,
        )
        cats = tuple(dict.fromkeys([*out_res.categories, *err_res.categories]))
        return SandboxExecResult(
            exit_code=-1 if timed_out else int(proc.returncode or 0),
            stdout=_clip_output(out_res.text, request.limits.max_output_chars),
            stderr=_clip_output(err_res.text, request.limits.max_output_chars),
            timed_out=timed_out,
            redacted_count=out_res.count + err_res.count,
            redacted_categories=cats,
            egress_hosts=(),
            duration_ms=duration_ms,
            shredded=False,
            runtime_kind=self.runtime_kind,
        )

    async def cancel(self, execution_id: uuid.UUID) -> bool:
        name = self._active_containers.get(execution_id)
        if not name:
            return False
        kill_proc = await asyncio.create_subprocess_exec(
            self._docker_bin,
            "kill",
            name,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        rc = await kill_proc.wait()
        return rc == 0


def build_sandbox_runner(
    *,
    runtime_kind: SandboxRuntimeKind | str,
    docker_image: str = "python:3.11-slim",
) -> SandboxRunner:
    """根据配置构建对应隔离级别的沙箱运行时驱动。"""
    resolved = (
        runtime_kind
        if isinstance(runtime_kind, SandboxRuntimeKind)
        else SandboxRuntimeKind(str(runtime_kind).strip().lower())
    )
    if resolved is SandboxRuntimeKind.SUBPROCESS:
        return SubprocessSandboxRunner()
    return ContainerSandboxRunner(runtime_kind=resolved, image=docker_image)
