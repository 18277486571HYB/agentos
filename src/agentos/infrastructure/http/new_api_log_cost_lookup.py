"""按 New API request_id 回查单请求权威费用。

背景：
- 推理响应本身不返回费用，只返回 token 用量。
- New API 会把每次计费的最终 ``quota``（已含分组折扣）写入日志行，并可用
  响应头 ``X-Oneapi-Request-Id`` 回查 ``GET /api/log/self?request_id=``。
- 经典 sk- key 是「token 级」凭据，访问用户级日志会 401；必须使用
  Personal Access Token（``nap_`` 前缀）或后台登录会话。

换算：``micro_usd = round(quota / quota_per_unit * 1_000_000)``，
New API 默认 ``QuotaPerUnit=500000``，即 500000 quota == 1 USD。
"""

from __future__ import annotations

import logging
from typing import Any

from agentos.infrastructure.http.new_api_client import NewApiClient, NewApiError

LOGGER = logging.getLogger(__name__)


class NewApiLogCostLookup:
    """用 request_id 回查 New API 日志行，返回该请求的权威费用（微美元）。"""

    def __init__(
        self,
        client: NewApiClient,
        *,
        quota_per_unit: int,
    ) -> None:
        if quota_per_unit <= 0:
            raise ValueError("quota_per_unit 必须大于 0")
        self._client = client
        self._quota_per_unit = quota_per_unit

    async def lookup_cost_micro_usd(self, request_id: str) -> int | None:
        """返回该 request_id 的费用（微美元）；查不到或接口不可用时返回 None。"""
        if not request_id:
            return None
        try:
            body = await self._client.get_json(
                "/api/log/self",
                params={"request_id": request_id, "page_size": 1, "p": 0},
            )
        except NewApiError as exc:
            LOGGER.warning(
                "回查 New API 费用日志失败",
                extra={"request_id": request_id, "status_code": exc.status_code},
            )
            return None
        return self._extract_cost_micro_usd(body)

    def _extract_cost_micro_usd(self, body: dict[str, Any]) -> int | None:
        data = body.get("data")
        if not isinstance(data, dict):
            return None
        items = data.get("items")
        if not isinstance(items, list) or not items:
            return None
        row = items[0]
        if not isinstance(row, dict):
            return None
        quota = row.get("quota")
        if not isinstance(quota, int):
            return None
        return self._quota_to_micro_usd(quota)

    def _quota_to_micro_usd(self, quota: int) -> int:
        return round(quota / self._quota_per_unit * 1_000_000)
