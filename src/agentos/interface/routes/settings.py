"""平台设置（Settings）的 HTTP 路由。

路由：
  GET   /v1/settings            列出全部设置的有效值
  GET   /v1/settings/{key}      查询单个设置
  PUT   /v1/settings/{key}      写入设置，If-Match 乐观并发

规则：
- 路由只做 DTO 转换与错误映射，业务逻辑在 SettingsApplicationService。
- 认证与授权与 runs/sessions 路由一致：只验 Bearer Token，租户范围来自
  principal.tenant_id；写操作的审计决策由 SettingsApplicationService 追加审计行承担。
- 版本并发：If-Match 携带期望版本；不匹配返回 409，客户端须重新读取后重试。
"""

from __future__ import annotations

from typing import Any, cast

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from agentos.application.settings_service import ResolvedSetting, SettingsApplicationService
from agentos.domain.errors import InvalidArgumentError, NotFoundError, OptimisticLockError
from agentos.interface.auth_deps import PrincipalDep, bound_tenant_id
from agentos.interface.permission_guard import require_permission

router = APIRouter(prefix="/v1/settings", tags=["平台设置"])


# ---------------------------------------------------------------------------
# 认证依赖（与 runs/sessions 路由保持一致的实现）
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# DTO
# ---------------------------------------------------------------------------


class SettingResponse(BaseModel):
    """单条设置的对外视图。"""

    key: str = Field(..., description="设置键")
    value: Any = Field(..., description="当前有效值")
    source: str = Field(..., description="取值来源：tenant / global / default")
    version: int = Field(..., description="显式存储时的版本；来自文件默认时为 0")


class UpdateSettingRequest(BaseModel):
    """写入设置的请求体。"""

    value: Any = Field(..., description="设置值，按 key 的类型规则校验")


def _to_response(resolved: ResolvedSetting) -> SettingResponse:
    """把应用层视图转换为响应 DTO；元组统一序列化为列表。"""
    value = list(resolved.value) if isinstance(resolved.value, tuple) else resolved.value
    return SettingResponse(
        key=resolved.key,
        value=value,
        source=resolved.source,
        version=resolved.version,
    )


def _get_service(request: Request) -> SettingsApplicationService:
    """从容器获取 SettingsApplicationService；未就绪时返回 503。"""
    service = request.app.state.container.settings_service
    if service is None:
        raise HTTPException(status_code=503, detail="设置服务尚未就绪，请稍后重试")
    return cast(SettingsApplicationService, service)


def _parse_if_match(raw: str | None) -> int | None:
    """解析 If-Match 头的期望版本；缺省或非法时不启用乐观并发校验。"""
    if raw is None:
        return None
    candidate = raw.strip().strip('"').removeprefix("W/")
    try:
        return int(candidate)
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# 路由
# ---------------------------------------------------------------------------
_bound_tenant_id = bound_tenant_id


@router.get(
    "",
    dependencies=[require_permission("agentos:api:setting:read")],
    summary="列出平台设置",
    description=(
        "列出全部已知设置键在当前租户下的有效值。\n\n"
        "- 租户范围取自认证令牌。\n"
        "- `source` 标明取值来自租户覆盖（tenant）、全局默认（global）"
        "还是文件默认（default，来自 `.env`，数据库无对应行时的兜底）。\n"
        "- 平台管理员可携带 `X-AgentOS-Tenant: <slug>` 头切换目标租户（0.11.0）；"
        "普通租户携带该头返回 403。"
    ),
    response_model=list[SettingResponse],
)
async def list_settings(
    principal: PrincipalDep,
    request: Request,
) -> list[SettingResponse]:
    """列出全部设置的当前有效值。"""
    service = _get_service(request)
    tenant_id = _bound_tenant_id(principal)
    resolved = await service.list_settings(tenant_id)
    return [_to_response(item) for item in resolved]


@router.get(
    "/{key}",
    dependencies=[require_permission("agentos:api:setting:read")],
    summary="查询单个设置",
    description="按 key 查询设置有效值；未知 key 返回 404。",
    response_model=SettingResponse,
)
async def get_setting(
    key: str,
    principal: PrincipalDep,
    request: Request,
) -> SettingResponse:
    """按 key 查询设置有效值。"""
    service = _get_service(request)
    try:
        resolved = await service.get_setting(_bound_tenant_id(principal), key)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="设置项不存在") from exc
    return _to_response(resolved)


@router.put(
    "/{key}",
    dependencies=[require_permission("agentos:api:setting:update")],
    summary="写入设置",
    description=(
        "写入或更新指定设置。\n\n"
        "- 可选请求头 `If-Match: <version>`：携带当前版本做乐观并发校验，"
        "版本不匹配返回 409，客户端须重新读取后再提交。\n"
        "- 值的类型与 Catalog 子集校验在 Application 层完成："
        "任何试图启用 Catalog 之外扩展名的写入都会被拒绝（422）。\n"
        "- 每次写入都会在同一事务内追加一条审计记录。"
    ),
    response_model=SettingResponse,
)
async def update_setting(
    key: str,
    body: UpdateSettingRequest,
    principal: PrincipalDep,
    request: Request,
) -> SettingResponse:
    """写入设置：校验 → 乐观并发 upsert（含审计）→ 失效广播。"""
    expected_version = _parse_if_match(request.headers.get("If-Match"))
    service = _get_service(request)
    try:
        resolved = await service.update_setting(
            tenant_id=_bound_tenant_id(principal),
            key=key,
            value=body.value,
            actor=principal.user_id,
            expected_version=expected_version,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="设置项不存在") from exc
    except InvalidArgumentError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except OptimisticLockError as exc:
        raise HTTPException(
            status_code=409,
            detail="设置已被其他请求修改，请重新读取后再提交",
        ) from exc

    # 配额限额也来自设置：立即失效配额缓存，让新上限在下一个请求就生效，
    # 而不是等 60s TTL 到期。
    quota_service = getattr(request.app.state.container, "quota_service", None)
    if quota_service is not None:
        quota_service.invalidate_cache(_bound_tenant_id(principal))
    return _to_response(resolved)
