from __future__ import annotations

import pytest

from agentos.bootstrap.config import AppConfig, ConfigurationError


def test_config_uses_safe_local_defaults() -> None:
    config = AppConfig.from_env({})

    assert config.environment == "local"
    assert config.service_name == "agentos"
    assert config.api_port == 8080
    assert config.worker_poll_interval_seconds == 1.0
    assert config.ai_adapter == "new_api"
    assert config.new_api_base_url == "http://127.0.0.1:3000/v1"
    assert config.new_api_timeout_seconds == 120.0
    assert not hasattr(config, "ai_platform_grpc_endpoint")


def test_config_reads_new_api_adapter_settings() -> None:
    config = AppConfig.from_env(
        {
            "AGENTOS_ENVIRONMENT": "test",
            "AGENTOS_AI_ADAPTER": "new-api",
            "AGENTOS_NEW_API_BASE_URL": "http://new-api.test/v1",
            "AGENTOS_NEW_API_API_KEY": "secret-key",
            "AGENTOS_NEW_API_TIMEOUT_SECONDS": "7.5",
        }
    )

    assert config.ai_adapter == "new-api"
    assert config.new_api_base_url == "http://new-api.test/v1"
    assert config.new_api_api_key == "secret-key"
    assert config.new_api_timeout_seconds == 7.5


def test_non_local_config_requires_new_api_api_key() -> None:
    with pytest.raises(ConfigurationError, match="AGENTOS_NEW_API_API_KEY"):
        AppConfig.from_env(
            {
                "AGENTOS_ENVIRONMENT": "production",
                "AGENTOS_CHAT_AUTH_URL": "https://auth.test",
                "AGENTOS_JWT_ISSUER": "https://auth.test",
                "AGENTOS_ES_URL": "http://es.test:9200",
            }
        )
    config = AppConfig.from_env(
        {
            "AGENTOS_ENVIRONMENT": "test",
            "AGENTOS_SERVICE_NAME": "agentos-test",
            "AGENTOS_API_PORT": "18080",
            "AGENTOS_WORKER_POLL_INTERVAL_SECONDS": "0.25",
            "AGENTOS_LOG_LEVEL": "warning",
        }
    )

    assert config.environment == "test"
    assert config.service_name == "agentos-test"
    assert config.api_port == 18080
    assert config.worker_poll_interval_seconds == 0.25
    assert config.log_level == "WARNING"


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("AGENTOS_API_PORT", "0"),
        ("AGENTOS_API_PORT", "70000"),
        ("AGENTOS_API_PORT", "not-a-number"),
        ("AGENTOS_WORKER_POLL_INTERVAL_SECONDS", "0"),
        ("AGENTOS_WORKER_POLL_INTERVAL_SECONDS", "bad"),
        ("AGENTOS_LOG_LEVEL", "TRACE"),
    ],
)
def test_config_rejects_invalid_values(name: str, value: str) -> None:
    with pytest.raises(ConfigurationError):
        AppConfig.from_env({name: value})


def test_config_rejects_empty_required_values() -> None:
    with pytest.raises(ConfigurationError, match="AGENTOS_ENVIRONMENT"):
        AppConfig.from_env({"AGENTOS_ENVIRONMENT": "  "})


def test_attachment_settings_defaults_and_fallback() -> None:
    config = AppConfig.from_env({})
    # 未配置时回落代码默认：20 MiB、无扩展名限制（空元组表示未配置）、开启原生图片。
    assert config.attachment_max_bytes == 20 * 1024 * 1024
    assert config.attachment_allowed_extensions == ()
    assert config.attachment_native_images_enabled is True


def test_attachment_settings_read_from_env() -> None:
    config = AppConfig.from_env(
        {
            "AGENTOS_ATTACHMENT_MAX_BYTES": "10485760",
            "AGENTOS_ATTACHMENT_ALLOWED_EXTENSIONS": " .DOCX , pdf ,txt,docx ",
            "AGENTOS_ATTACHMENT_NATIVE_IMAGES_ENABLED": "false",
        }
    )
    assert config.attachment_max_bytes == 10485760
    # 去点、去空格、小写、去重、排序。
    assert config.attachment_allowed_extensions == ("docx", "pdf", "txt")
    assert config.attachment_native_images_enabled is False


def test_config_rejects_extension_outside_catalog() -> None:
    # 文件层默认也不能扩大平台能力：Catalog 之外的扩展名在启动校验即失败。
    with pytest.raises(ConfigurationError, match="AGENTOS_ATTACHMENT_ALLOWED_EXTENSIONS"):
        AppConfig.from_env({"AGENTOS_ATTACHMENT_ALLOWED_EXTENSIONS": "docx,exe"})
