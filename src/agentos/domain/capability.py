"""ExecutionCapability 领域实体：绑定租户/Run/Step/Tool 的短期执行凭证。

规则：只依赖 stdlib 和纯类型，禁止引入框架或基础设施依赖。
不变量：
  - capability_token 是不透明字符串，颁发后不可修改，到期自动失效。
  - 每个 Capability 只绑定一个 Tool、一次 Run 和一个 operation_id。
  - 禁止将用户原始 JWT 下发给 Tool Worker，必须使用 ExecutionCapability。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime


@dataclass(frozen=True, slots=True)
class ExecutionCapability:
    """短期执行凭证，授权 Tool Worker 执行单次工具调用。

    Tool Worker 收到调用请求时必须校验：
    1. capability_token 签名有效
    2. tenant_id 与请求来源匹配
    3. tool_name 与被调用工具匹配
    4. expires_at 未到期
    5. operation_id 未被重放（幂等校验）
    """

    id: uuid.UUID
    tenant_id: str
    run_id: uuid.UUID
    step_id: str             # AgentStep UUID 字符串，可为 tool_call_id
    tool_name: str
    operation_id: str        # 与 Operation 幂等账本中的 operation_id 一一对应
    capability_token: str    # 不透明签名字符串，不含 JWT 原文
    issued_at: datetime
    expires_at: datetime
    scope: str               # 能力范围描述，如 "tool:video.generate:write"

    @property
    def is_expired(self) -> bool:
        return datetime.now(UTC) >= self.expires_at


class ExecutionCapabilityIssuer:
    """ExecutionCapability 颁发服务（In-process 实现，生产环境可替换为 gRPC 服务）。

    步骤八只提供接口和简单 HMAC 签名实现；生产环境可替换为调用 chat-auth 颁发服务。
    """

    def __init__(self, signing_secret: str, default_ttl_seconds: int = 300) -> None:
        if not signing_secret:
            raise ValueError("signing_secret 不能为空，请从配置注入")
        self._secret = signing_secret
        self._default_ttl = default_ttl_seconds

    def issue(
        self,
        *,
        tenant_id: str,
        run_id: uuid.UUID,
        step_id: str,
        tool_name: str,
        operation_id: str,
        ttl_seconds: int | None = None,
    ) -> ExecutionCapability:
        """颁发短期执行凭证。"""
        import hashlib
        import hmac

        now = datetime.now(UTC)
        cap_id = uuid.uuid4()
        ttl = ttl_seconds or self._default_ttl
        expires_at = datetime.fromtimestamp(now.timestamp() + ttl, tz=UTC)
        scope = f"tool:{tool_name}:execute"

        # HMAC-SHA256 签名（tenant_id + run_id + operation_id + expires_at）
        payload = f"{tenant_id}:{run_id}:{operation_id}:{expires_at.isoformat()}"
        token = hmac.new(
            self._secret.encode("utf-8"),
            payload.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

        return ExecutionCapability(
            id=cap_id,
            tenant_id=tenant_id,
            run_id=run_id,
            step_id=step_id,
            tool_name=tool_name,
            operation_id=operation_id,
            capability_token=f"{cap_id.hex}:{token}",
            issued_at=now,
            expires_at=expires_at,
            scope=scope,
        )

    def verify(
        self,
        *,
        capability: ExecutionCapability,
        tenant_id: str,
        tool_name: str,
    ) -> bool:
        """校验 Capability 合法性（签名、租户、工具、有效期）。"""
        import hashlib
        import hmac

        if capability.is_expired:
            return False
        if capability.tenant_id != tenant_id:
            return False
        if capability.tool_name != tool_name:
            return False

        payload = (
            f"{capability.tenant_id}:{capability.run_id}:"
            f"{capability.operation_id}:{capability.expires_at.isoformat()}"
        )
        parts = capability.capability_token.split(":")
        if len(parts) != 2:
            return False
        expected = hmac.new(
            self._secret.encode("utf-8"),
            payload.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        return hmac.compare_digest(parts[1], expected)
