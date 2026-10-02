from __future__ import annotations

from agentos.application.health import HealthService


def test_health_service_returns_transport_neutral_status() -> None:
    result = HealthService(service_name="agentos", environment="test").check()

    assert result.status == "ok"
    assert result.service_name == "agentos"
    assert result.environment == "test"
    assert result.checked_at.tzinfo is not None
    assert result.as_dict()["status"] == "ok"
