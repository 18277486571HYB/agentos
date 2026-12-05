"""平台 Skill 同步消息的无框架序列化契约。

与 ``EventIndexMessage`` 同一模式：Outbox 只传标识（租户 + Skill 键 +
操作），消费方按标识从控制库重读权威内容再写入目标租户库——消息体
不带正文，Schema 演进不破坏旧消费者。
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

# 操作类型：上传（含 zip 包）、审批、启用、停用。
OPERATION_UPLOAD = "upload"
OPERATION_APPROVE = "approve"
OPERATION_INSTALL = "install"
OPERATION_UNINSTALL = "uninstall"

_VALID_OPERATIONS = {OPERATION_UPLOAD, OPERATION_APPROVE, OPERATION_INSTALL, OPERATION_UNINSTALL}


@dataclass(frozen=True, slots=True)
class SkillSyncMessage:
    """通知 Skill 同步消费者把某租户的一个 Skill 复制到指定租户库。"""

    tenant_id: str  # Skill 归主租户（通常为平台哨兵 __platform__）
    target_tenant_id: str  # 目标租户库
    operation: str
    skill_name: str
    version: str
    schema_version: int = 1
    created_at: datetime | None = None

    @property
    def idempotency_key(self) -> str:
        """同租户同 Skill 同版本的同类操作天然幂等：只保留一条消息。

        ``created_at`` 参与相等性比较但不参与幂等判定——outbox 的
        ON CONFLICT 只看键本身。
        """
        return (
            f"skill-sync:{self.tenant_id}:{self.target_tenant_id}:"
            f"{self.skill_name}:{self.version}:{self.operation}"
        )

    def to_bytes(self) -> bytes:
        """序列化为 JSON bytes，供 Outbox 和 RabbitMQ 使用。"""
        return json.dumps(
            {
                "tenant_id": self.tenant_id,
                "target_tenant_id": self.target_tenant_id,
                "operation": self.operation,
                "skill_name": self.skill_name,
                "version": self.version,
                "schema_version": self.schema_version,
                "created_at": (self.created_at or datetime.now(UTC)).isoformat(),
            },
            ensure_ascii=False,
        ).encode("utf-8")

    @classmethod
    def from_bytes(cls, data: bytes) -> SkillSyncMessage:
        """反序列化消息并校验版本与必填字段。"""
        try:
            raw: dict[str, Any] = json.loads(data.decode("utf-8"))
            version = int(raw.get("schema_version", 1))
            if version > 1:
                raise ValueError(f"Skill 同步消息版本 {version} 超出当前支持版本 1")
            tenant_id = str(raw["tenant_id"])
            target = str(raw["target_tenant_id"])
            operation = str(raw["operation"])
            skill_name = str(raw["skill_name"])
            skill_version = str(raw["version"])
            if not tenant_id.strip() or not target.strip():
                raise ValueError("Skill 同步消息缺少租户标识")
            if operation not in _VALID_OPERATIONS:
                raise ValueError(f"Skill 同步消息操作类型非法：{operation}")
            if not skill_name.strip() or not skill_version.strip():
                raise ValueError("Skill 同步消息缺少 Skill 键")
            created_at_raw = raw.get("created_at")
            created_at = datetime.fromisoformat(created_at_raw) if created_at_raw else None
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise ValueError("Skill 同步消息格式无效") from exc
        return cls(
            tenant_id=tenant_id,
            target_tenant_id=target,
            operation=operation,
            skill_name=skill_name,
            version=skill_version,
            schema_version=version,
            created_at=created_at,
        )
