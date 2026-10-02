from __future__ import annotations

from agentos.bootstrap.config import AppConfig
from agentos.bootstrap.container import build_container


def test_container_assembles_health_service() -> None:
    config = AppConfig(environment="test")
    container = build_container(config)

    assert container.config == config
    assert container.health_service.check().environment == "test"
