"""HTTP 契约测试：路由注册、认证边界与统一错误格式。

这些用例不连数据库（``AGENTOS_DATABASE_URL`` 留空），因此可以直接验证
「路由存在 + 认证/错误映射正确」这一层——恰好是此前完全没有测试覆盖的部分。
真实数据行为由 ``tests/integration`` 承担。

规则：
- 只断言契约，不断言实现细节（不依赖日志文案之外的内部结构）。
- 每个 4xx/5xx 都必须符合 ``{code, message, request_id}`` 统一信封。
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from agentos.bootstrap.api_factory import create_app
from agentos.bootstrap.config import AppConfig
from agentos.interface.platform_auth import PLATFORM_TENANT_ID, TENANT_HEADER
from agentos.security.ports import Principal

_UNIFIED_KEYS = {"code", "message", "request_id"}


class _FakeVerifier:
    """按 Bearer token 内容返回预设身份，不验签（契约测试不关心 JWT 细节）。"""

    def __init__(self, principals: dict[str, Principal]) -> None:
        self._principals = principals

    async def verify(self, token: str) -> Principal:
        try:
            return self._principals[token]
        except KeyError:  # pragma: no cover - 测试配置错误
            raise AssertionError(f"未配置的测试令牌：{token}") from None


def _config() -> AppConfig:
    """无数据库、无限流的配置：lifespan 不会尝试连接任何外部服务。"""
    return AppConfig.from_env(
        {
            "AGENTOS_ENVIRONMENT": "test",
            "AGENTOS_DATABASE_URL": "",
            "AGENTOS_ENABLE_TOKEN_STREAMING": "false",
            "AGENTOS_JWT_ISSUER": "test-issuer",
        }
    )


@pytest.fixture
def client() -> Iterator[TestClient]:
    verifier = _FakeVerifier(
        {
            "tenant-token": Principal(tenant_id="acme", user_id="user-1"),
            "admin-token": Principal(tenant_id=PLATFORM_TENANT_ID, user_id="root"),
        }
    )
    app = create_app(config=_config(), token_verifier=verifier)
    with TestClient(app) as test_client:
        yield test_client


def _auth(token: str = "tenant-token") -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _assert_unified(response) -> dict[str, object]:
    body = response.json()
    assert set(body) >= _UNIFIED_KEYS, f"错误响应不是统一信封：{body}"
    assert isinstance(body["code"], str) and body["code"]
    return body


# ---------------------------------------------------------------------------
# 公开端点
# ---------------------------------------------------------------------------


def test_health_is_public_and_has_expected_fields(client: TestClient) -> None:
    response = client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert {"service_name", "environment", "checked_at"} <= set(body)


def test_openapi_lists_session_and_os_routes(client: TestClient) -> None:
    paths = set(client.get("/openapi.json").json()["paths"])
    assert "/v1/sessions" in paths
    assert "/v1/sessions/{session_id}/tasks" in paths
    assert "/v1/os/tool-grants" in paths
    assert "/v1/tools" in paths
    assert "/v1/usage/summary" in paths
    assert "/v1/usage/records" in paths


# ---------------------------------------------------------------------------
# 认证与租户头
# ---------------------------------------------------------------------------


def test_missing_token_returns_unified_401(client: TestClient) -> None:
    response = client.get("/v1/sessions/00000000-0000-0000-0000-000000000000")
    assert response.status_code == 401
    assert _assert_unified(response)["code"] == "UNAUTHENTICATED"


def test_ordinary_tenant_cannot_use_tenant_header(client: TestClient) -> None:
    """普通租户携带 X-AgentOS-Tenant 一律 403，不静默忽略。"""
    response = client.get("/v1/tools", headers={**_auth(), TENANT_HEADER: "victim"})
    assert response.status_code == 403
    assert _assert_unified(response)["code"] == "FORBIDDEN"


def test_os_permissions_requires_platform_admin(client: TestClient) -> None:
    response = client.get("/v1/os/tool-grants", headers={**_auth(), TENANT_HEADER: "acme"})
    assert response.status_code == 403
    assert _assert_unified(response)["code"] == "FORBIDDEN"


def test_os_permissions_requires_tenant_header_for_admin(client: TestClient) -> None:
    """平台管理员缺租户头 → 400 VALIDATION_ERROR（授权行按租户隔离）。"""
    response = client.get("/v1/os/tool-grants", headers=_auth("admin-token"))
    assert response.status_code == 400
    assert _assert_unified(response)["code"] == "VALIDATION_ERROR"


# ---------------------------------------------------------------------------
# 用量计量接口
# ---------------------------------------------------------------------------


def test_usage_summary_requires_token(client: TestClient) -> None:
    response = client.get("/v1/usage/summary")
    assert response.status_code == 401
    assert _assert_unified(response)["code"] == "UNAUTHENTICATED"


def test_usage_summary_returns_503_without_database(client: TestClient) -> None:
    """未配置数据库时用量服务为 None：503 而不是 500。"""
    response = client.get("/v1/usage/summary", headers=_auth())
    assert response.status_code == 503
    assert _assert_unified(response)["code"] == "SERVICE_UNAVAILABLE"


def test_usage_records_rejects_unknown_category(client: TestClient) -> None:
    """非法 category 必须 400，而不是交给数据库后变成 500。"""
    response = client.get("/v1/usage/records", headers=_auth(), params={"category": "nope"})
    assert response.status_code == 400
    assert _assert_unified(response)["code"] == "VALIDATION_ERROR"


# ---------------------------------------------------------------------------
# 错误格式统一
# ---------------------------------------------------------------------------


def test_route_http_exception_is_wrapped(client: TestClient) -> None:
    """路由里 raise HTTPException(503) 也要返回统一信封，而不是 {"detail": ...}。"""
    response = client.post(
        "/v1/sessions",
        headers=_auth(),
        json={"model_config": {"provider": "new-api", "model": "gpt-5.6-sol"}},
    )
    assert response.status_code == 503
    body = _assert_unified(response)
    assert body["code"] == "SERVICE_UNAVAILABLE"
    assert "detail" not in body


def test_request_validation_error_is_wrapped(client: TestClient) -> None:
    """DTO 校验失败 → 422 VALIDATION_ERROR，且不回显原始输入。"""
    response = client.post(
        "/v1/sessions",
        headers=_auth(),
        json={"tool_names": "not-a-list"},
    )
    assert response.status_code == 422
    body = _assert_unified(response)
    assert body["code"] == "VALIDATION_ERROR"


# ---------------------------------------------------------------------------
# 已移除的能力不再暴露
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "path",
    ["/v1/agents", "/v1/agents/00000000-0000-0000-0000-000000000000"],
)
def test_agent_management_routes_are_gone(client: TestClient, path: str) -> None:
    """产品模型是单一通用 Agent：Agent/AgentVersion 接口已废弃，不应重新出现。"""
    assert client.get(path, headers=_auth()).status_code == 404
