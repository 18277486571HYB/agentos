"""本地开发用认证 Stub，禁止部署到任何非 local 环境。

Stub 从 Authorization 请求头读取 Bearer Token，格式为：
    Bearer {tenant_id}:{user_id}

示例：Bearer tenant-demo:user-001
"""

from __future__ import annotations

import logging

from agentos.security.ports import AuthenticationError, Principal, TokenVerifier

LOGGER = logging.getLogger(__name__)

_ALLOWED_ENVIRONMENTS = {"local", "test"}


class LocalDevTokenVerifier:
    """仅供本地开发和单元测试使用的轻量认证实现。

    不验证签名、不调用 chat-auth，仅解析固定格式 Token。
    构造时传入当前环境名，非 local/test 环境下调用 verify() 将立即拒绝。
    """

    def __init__(self, environment: str) -> None:
        self._environment = environment

    async def verify(self, token: str) -> Principal:
        """解析 Stub Token；格式错误或环境不允许时抛出 AuthenticationError。"""
        if self._environment not in _ALLOWED_ENVIRONMENTS:
            # 防止 Stub 意外跑在生产环境
            raise AuthenticationError(
                f"LocalDevTokenVerifier 不允许在 {self._environment} 环境中运行"
            )
        parts = token.split(":", 1)
        if len(parts) != 2 or not parts[0].strip() or not parts[1].strip():
            raise AuthenticationError("Stub Token 格式无效，期望格式：{tenant_id}:{user_id}")
        tenant_id, user_id = parts[0].strip(), parts[1].strip()
        LOGGER.debug("stub 认证通过", extra={"tenant_id": tenant_id, "user_id": user_id})
        return Principal(tenant_id=tenant_id, user_id=user_id, scopes=frozenset())


# 验证 Stub 实现满足 Protocol（静态类型检查在运行时也会校验）
def _assert_protocol_satisfied() -> None:
    _stub: TokenVerifier = LocalDevTokenVerifier("local")  # type: ignore[assignment]
    assert isinstance(_stub, TokenVerifier)
