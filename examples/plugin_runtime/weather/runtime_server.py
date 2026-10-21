"""示例插件运行时：把天气工具以 gRPC 服务暴露给 AgentOS Worker。

AgentOS 的插件包只承载声明；``grpc://`` 端点的工具由这样一个独立进程执行。
Worker 调用的是 chat-common 的 ``CapabilityService.Execute``：

    capability = "tool:weather.current"
    input.args = {"city": "杭州", "units": "celsius"}

本进程据此调用 Open-Meteo 的公开接口（无需 API Key）并返回文本结果。

运行：

    .venv/Scripts/python.exe examples/plugin_runtime/weather/runtime_server.py

注意：这里**不校验** Worker 带来的 capability token。生产插件必须校验
（JWKS 验签 + tenant / operation_id 绑定），否则任何能连到端口的进程都能调用。
"""

from __future__ import annotations

import argparse
import asyncio
import logging
from typing import Any

import grpc
import httpx
from chatmov.platform.capability.v1 import capability_pb2, capability_pb2_grpc
from google.protobuf import struct_pb2
from google.protobuf.json_format import MessageToDict

LOGGER = logging.getLogger("weather-runtime")

GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
AIR_QUALITY_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"

# WMO 天气现象代码 → 中文描述
WEATHER_CODES: dict[int, str] = {
    0: "晴",
    1: "大部晴朗",
    2: "多云",
    3: "阴",
    45: "雾",
    48: "雾凇",
    51: "小毛毛雨",
    53: "毛毛雨",
    55: "浓毛毛雨",
    56: "冻毛毛雨",
    57: "浓冻毛毛雨",
    61: "小雨",
    63: "中雨",
    65: "大雨",
    66: "冻雨",
    67: "强冻雨",
    71: "小雪",
    73: "中雪",
    75: "大雪",
    77: "米雪",
    80: "小阵雨",
    81: "阵雨",
    82: "强阵雨",
    85: "小阵雪",
    86: "强阵雪",
    95: "雷暴",
    96: "雷暴伴小冰雹",
    99: "雷暴伴大冰雹",
}

# 空气质量指数分级（欧洲 AQI 口径）
AQI_LEVELS: tuple[tuple[int, str], ...] = (
    (20, "优"),
    (40, "良"),
    (60, "中等"),
    (80, "较差"),
    (100, "很差"),
    (10_000, "极差"),
)


class CityNotFound(Exception):
    """地理编码没有匹配到城市。"""


class WeatherService:
    """Open-Meteo 的最小异步客户端。"""

    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    async def locate(self, city: str) -> dict[str, Any]:
        response = await self._client.get(
            GEOCODING_URL,
            params={"name": city, "count": 1, "language": "zh", "format": "json"},
        )
        response.raise_for_status()
        results = response.json().get("results") or []
        if not results:
            raise CityNotFound(f"没有找到城市 {city!r}")
        return results[0]

    async def current(self, city: str, units: str) -> str:
        place = await self.locate(city)
        temperature_unit = "fahrenheit" if units == "fahrenheit" else "celsius"
        response = await self._client.get(
            FORECAST_URL,
            params={
                "latitude": place["latitude"],
                "longitude": place["longitude"],
                "current": (
                    "temperature_2m,relative_humidity_2m,apparent_temperature,"
                    "wind_speed_10m,weather_code"
                ),
                "temperature_unit": temperature_unit,
                "wind_speed_unit": "ms",
                "timezone": "auto",
            },
        )
        response.raise_for_status()
        current = response.json()["current"]
        symbol = "°F" if temperature_unit == "fahrenheit" else "°C"
        description = WEATHER_CODES.get(int(current["weather_code"]), "未知天气")
        return (
            f"{_place_label(place)} {current['time']} 当前{description}，"
            f"气温 {current['temperature_2m']}{symbol}，"
            f"体感 {current['apparent_temperature']}{symbol}，"
            f"湿度 {current['relative_humidity_2m']}%，"
            f"风速 {current['wind_speed_10m']} m/s。"
        )

    async def forecast(self, city: str, days: int) -> str:
        place = await self.locate(city)
        days = max(1, min(int(days), 7))
        response = await self._client.get(
            FORECAST_URL,
            params={
                "latitude": place["latitude"],
                "longitude": place["longitude"],
                "daily": (
                    "weather_code,temperature_2m_max,temperature_2m_min,"
                    "precipitation_probability_max"
                ),
                "timezone": "auto",
                "forecast_days": days,
            },
        )
        response.raise_for_status()
        daily = response.json()["daily"]
        lines = [f"{_place_label(place)} 未来 {days} 天预报："]
        for index, date in enumerate(daily["time"]):
            description = WEATHER_CODES.get(int(daily["weather_code"][index]), "未知天气")
            lines.append(
                f"- {date} {description}，{daily['temperature_2m_min'][index]}~"
                f"{daily['temperature_2m_max'][index]}°C，"
                f"降水概率 {daily['precipitation_probability_max'][index]}%"
            )
        return "\n".join(lines)

    async def aqi(self, city: str) -> str:
        place = await self.locate(city)
        response = await self._client.get(
            AIR_QUALITY_URL,
            params={
                "latitude": place["latitude"],
                "longitude": place["longitude"],
                "current": "european_aqi,pm2_5,pm10",
                "timezone": "auto",
            },
        )
        response.raise_for_status()
        current = response.json()["current"]
        aqi_value = current.get("european_aqi")
        if aqi_value is None:
            return f"{_place_label(place)} 暂无空气质量数据。"
        return (
            f"{_place_label(place)} 当前空气质量指数 {aqi_value}"
            f"（{_aqi_level(aqi_value)}），"
            f"PM2.5 {current.get('pm2_5')} µg/m³，PM10 {current.get('pm10')} µg/m³。"
        )

    async def alerts(self, city: str) -> str:
        place = await self.locate(city)
        response = await self._client.get(
            FORECAST_URL,
            params={
                "latitude": place["latitude"],
                "longitude": place["longitude"],
                "daily": (
                    "weather_code,temperature_2m_max,precipitation_probability_max,"
                    "wind_speed_10m_max"
                ),
                "timezone": "auto",
                "forecast_days": 3,
            },
        )
        response.raise_for_status()
        daily = response.json()["daily"]
        notices: list[str] = []
        for index, date in enumerate(daily["time"]):
            if daily["temperature_2m_max"][index] >= 35:
                notices.append(f"{date} 高温 {daily['temperature_2m_max'][index]}°C")
            if daily["precipitation_probability_max"][index] >= 70:
                notices.append(f"{date} 降水概率 {daily['precipitation_probability_max'][index]}%")
            if daily["wind_speed_10m_max"][index] >= 39:  # 6 级风下限
                notices.append(f"{date} 最大风速 {daily['wind_speed_10m_max'][index]} km/h")
        if not notices:
            return f"{_place_label(place)} 未来三天没有达到阈值的高温、强降水或大风。"
        return f"{_place_label(place)} 未来三天阈值提示（非官方预警）：\n" + "\n".join(
            f"- {item}" for item in notices
        )


def _place_label(place: dict[str, Any]) -> str:
    parts = [place.get("name"), place.get("admin1"), place.get("country")]
    return " ".join(str(part) for part in parts if part)


def _aqi_level(value: float) -> str:
    for threshold, label in AQI_LEVELS:
        if value <= threshold:
            return label
    return "极差"


class CapabilityServicer(capability_pb2_grpc.CapabilityServiceServicer):
    """只实现 Execute：其余方法由基类返回 UNIMPLEMENTED。"""

    def __init__(self, weather: WeatherService) -> None:
        self._weather = weather

    async def Execute(
        self,
        request: capability_pb2.ExecuteRequest,  # noqa: N802 - gRPC 生成的方法名
        context: grpc.aio.ServicerContext,
    ) -> capability_pb2.ExecuteResponse:
        invocation = request.invocation
        capability = invocation.capability
        tenant_id = _metadata_value(context, "x-tenant-id") or "-"
        args = MessageToDict(invocation.input).get("args", {}) if invocation.input else {}

        LOGGER.info("execute capability=%s tenant=%s", capability, tenant_id)

        try:
            output = await _dispatch(self._weather, capability, args)
        except CityNotFound as exc:
            output = f"查询失败：{exc}"
        except httpx.HTTPError as exc:
            LOGGER.warning("上游接口失败: %s", exc)
            output = "查询失败：天气数据源暂时不可用，请稍后再试。"
        except (KeyError, TypeError, ValueError) as exc:
            LOGGER.warning("参数或响应格式异常: %s", exc)
            output = f"查询失败：参数不合法（{exc}）"

        result = struct_pb2.Struct()
        result.update({"output": output})
        return capability_pb2.ExecuteResponse(result=result)


async def _dispatch(weather: WeatherService, capability: str, args: dict[str, Any]) -> str:
    tool = capability.removeprefix("tool:")
    city = str(args.get("city", "")).strip()
    if not city:
        return "查询失败：缺少参数 city。"

    if tool == "weather.current":
        return await weather.current(city, str(args.get("units", "celsius")))
    if tool == "weather.forecast":
        return await weather.forecast(city, int(args.get("days", 3)))
    if tool == "weather.aqi":
        return await weather.aqi(city)
    if tool == "weather.alerts":
        return await weather.alerts(city)
    raise ValueError(f"不支持的工具 {tool!r}")


def _metadata_value(context: grpc.aio.ServicerContext, key: str) -> str | None:
    for item_key, value in context.invocation_metadata():
        if item_key.lower() == key:
            return value
    return None


async def serve(port: int) -> None:
    async with httpx.AsyncClient(timeout=10.0) as client:
        server = grpc.aio.server()
        capability_pb2_grpc.add_CapabilityServiceServicer_to_server(
            CapabilityServicer(WeatherService(client)), server
        )
        server.add_insecure_port(f"0.0.0.0:{port}")
        await server.start()
        LOGGER.info("weather plugin runtime listening on 0.0.0.0:%s", port)
        try:
            await server.wait_for_termination()
        finally:
            await server.stop(grace=5)


def main() -> None:
    parser = argparse.ArgumentParser(description="Open-Meteo 天气插件运行时")
    parser.add_argument("--port", type=int, default=50071)
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()
    logging.basicConfig(
        level=args.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(serve(args.port))


if __name__ == "__main__":
    main()
