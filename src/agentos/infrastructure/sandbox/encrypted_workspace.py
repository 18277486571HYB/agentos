"""加密临时工作区与任务结束「加密擦除」（Crypto-Shredding）。

特性：
- 每次沙箱执行创建独立的隔离目录（`work/`、`attachments/`、`vault/`）与内存中随机 256-bit DEK；
- 敏感字节可经 DEK 使用 AES-256-GCM 加密写入 `vault/`；
- 任务退出时在 ``finally`` 中先将内存 DEK 原地覆写归零（使未删除密文瞬间失去还原能力），
  随后对临时文件覆零截断并递归删除整个工作目录。
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import shutil
import tempfile
import uuid
from pathlib import Path
from types import TracebackType

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from agentos.domain.inline_attachment import InlineAttachment
from agentos.infrastructure.sandbox.envelope_crypto import zero_bytearray

LOGGER = logging.getLogger(__name__)

_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._\-\u4e00-\u9fff]")
_MAX_WIPE_BYTES = 16 * 1024 * 1024


def sanitize_filename(name: str, *, fallback: str = "file.bin") -> str:
    """清洗附件文件名，彻底阻止 ``..`` / 路径分隔符引起的路径穿越。"""
    base = Path(name.strip() or fallback).name
    cleaned = _SAFE_FILENAME_RE.sub("_", base).lstrip(".")
    return cleaned or fallback


class EncryptedEphemeralWorkspace:
    """单次沙箱执行生命周期内的隔离临时工作区。"""

    def __init__(
        self,
        *,
        tenant_id: str,
        execution_id: uuid.UUID,
        max_workspace_bytes: int = 64 * 1024 * 1024,
        base_dir: str | None = None,
    ) -> None:
        self._tenant_id = tenant_id
        self._execution_id = execution_id
        self._max_bytes = max_workspace_bytes
        self._base_dir = base_dir.strip() if base_dir and base_dir.strip() else None
        self._dek = bytearray(os.urandom(32))
        self._root_dir: Path | None = None
        self._staged_bytes = 0
        self.shredded = False

    @property
    def root_dir(self) -> Path:
        if self._root_dir is None:
            raise RuntimeError("沙箱临时工作区尚未初始化")
        return self._root_dir

    @property
    def work_dir(self) -> Path:
        return self.root_dir / "work"

    @property
    def attachments_dir(self) -> Path:
        return self.root_dir / "attachments"

    @property
    def vault_dir(self) -> Path:
        return self.root_dir / "vault"

    def _init_dirs_sync(self) -> Path:
        if self._base_dir is not None:
            Path(self._base_dir).mkdir(parents=True, exist_ok=True)
        created = tempfile.mkdtemp(
            prefix=f"agentos-sbx-{self._execution_id.hex[:12]}-",
            dir=self._base_dir,
        )
        root = Path(created)
        try:
            os.chmod(root, 0o700)
        except OSError:
            pass
        (root / "work").mkdir(mode=0o700, exist_ok=True)
        (root / "attachments").mkdir(mode=0o700, exist_ok=True)
        (root / "vault").mkdir(mode=0o700, exist_ok=True)
        return root

    async def __aenter__(self) -> EncryptedEphemeralWorkspace:
        self._root_dir = await asyncio.to_thread(self._init_dirs_sync)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        del exc_type, exc, tb
        self.shred()

    def stage_encrypted_blob(self, label: str, plaintext: bytes) -> Path:
        """用本次执行专属的临时 DEK 做 AES-256-GCM 加密后落盘至 ``vault/``。"""
        safe_name = sanitize_filename(label, fallback="secret.bin")
        target = self.vault_dir / f"{safe_name}.enc"
        nonce = os.urandom(12)
        aad = f"{self._tenant_id}|{self._execution_id}|{safe_name}".encode()
        encrypted = nonce + AESGCM(bytes(self._dek)).encrypt(nonce, plaintext, aad)
        target.write_bytes(encrypted)
        return target

    def materialize_attachment(self, attachment: InlineAttachment) -> Path:
        """为沙箱脚本挂载受控附件，并在 vault/ 留下当前会话密钥加密备份。"""
        size = len(attachment.content)
        if self._staged_bytes + size > self._max_bytes:
            raise ValueError(
                f"工作区挂载附件总大小超出上限（{self._max_bytes} 字节），拒绝继续挂载"
            )
        self._staged_bytes += size
        raw_name = sanitize_filename(
            attachment.display_name,
            fallback=f"{attachment.attachment_id}.{attachment.extension or 'bin'}",
        )
        # 若有同名冲突则加短前缀
        target = self.attachments_dir / raw_name
        if target.exists():
            target = self.attachments_dir / f"{attachment.attachment_id[:8]}_{raw_name}"

        self.stage_encrypted_blob(target.name, attachment.content)
        target.write_bytes(attachment.content)
        try:
            os.chmod(target, 0o400)
        except OSError:
            pass
        return target

    def write_work_file(self, filename: str, content: str) -> Path:
        """向工作区 ``work/`` 写入受控脚本或辅助模块（防止路径穿越）。"""
        safe_name = sanitize_filename(filename, fallback="script.py")
        target = self.work_dir / safe_name
        target.write_text(content, encoding="utf-8")
        return target

    def shred(self) -> bool:
        """执行 Crypto-Shredding：原地清零 DEK → 覆零暂存文件 → 删除工作区。"""
        zero_bytearray(self._dek)
        root = self._root_dir
        if root is None or not root.exists():
            self.shredded = True
            return True
        ok = True
        try:
            for path in sorted(root.rglob("*"), reverse=True):
                if path.is_symlink():
                    path.unlink(missing_ok=True)
                elif path.is_file():
                    try:
                        os.chmod(path, 0o600)
                    except OSError:
                        pass
                    try:
                        file_size = path.stat().st_size
                        if 0 < file_size <= _MAX_WIPE_BYTES:
                            with path.open("r+b") as fh:
                                fh.write(b"\x00" * file_size)
                                fh.flush()
                    except OSError:
                        pass
                    try:
                        path.unlink(missing_ok=True)
                    except OSError:
                        ok = False
            shutil.rmtree(root, ignore_errors=False)
        except Exception:
            ok = False
            LOGGER.warning(
                "沙箱工作区销毁未完全干净（内存 DEK 已清零）",
                extra={"execution_id": str(self._execution_id), "root_dir": str(root)},
                exc_info=True,
            )
            shutil.rmtree(root, ignore_errors=True)
        self.shredded = ok and not root.exists()
        return self.shredded
