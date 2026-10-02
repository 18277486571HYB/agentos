"""应用层健康检查用例，用于检查进程是否已准备就绪。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime


@dataclass(frozen=True, slots=True)
class HealthStatus:
    """由应用层负责的可序列化健康检查结果。"""

    status: str
    service_name: str
    environment: str
    checked_at: datetime

    def as_dict(self) -> dict[str, str]:
        """返回与传输协议无关的表示，供未来的接口适配器使用。"""

        return {
            "status": self.status,
            "service_name": self.service_name,
            "environment": self.environment,
            "checked_at": self.checked_at.isoformat(),
        }


class HealthService:
    """执行基础健康检查，不访问外部基础设施。"""

    def __init__(self, *, service_name: str, environment: str) -> None:
        self._service_name = service_name
        self._environment = environment

    def check(self) -> HealthStatus:
        """返回进程启动基线的就绪状态。"""

        return HealthStatus(
            status="ok",
            service_name=self._service_name,
            environment=self._environment,
            checked_at=datetime.now(UTC),
        )
