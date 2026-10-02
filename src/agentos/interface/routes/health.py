"""健康检查路由。

规则：此路由不依赖 RunRepository，允许在数据库未就绪时正常响应。
"""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

router = APIRouter(tags=["运维"])


@router.get(
    "/health",
    summary="健康检查",
    description="返回服务当前就绪状态，供负载均衡和 K8s 探针使用。无需认证。",
    response_description="就绪状态对象",
)
async def health(request: Request) -> JSONResponse:
    """返回进程级健康状态，不检查数据库连接。"""
    container = request.app.state.container
    result = container.health_service.check()
    return JSONResponse(content=result.as_dict())
