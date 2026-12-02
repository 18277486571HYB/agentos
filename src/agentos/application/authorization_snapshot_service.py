"""chat-auth 授权快照同步应用服务。

UoW 工厂按 tenant_id 构造：分库部署下必须落到租户库并带上 RLS 租户作用域，
否则快照会写进控制库，租户库里的执行期查询永远为空。具体实现（分库路由 +
tenant_scope）由 bootstrap 装配，应用层只依赖「按租户取 UoW」这一抽象。
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import Any

from agentos.domain.authorization_snapshot import AuthorizationSnapshotSubject
from agentos.domain.ports import UnitOfWork

TenantUnitOfWorkFactory = Callable[[str], AbstractAsyncContextManager[UnitOfWork]]


class AuthorizationSnapshotSyncService:
    def __init__(
        self,
        *,
        uow_factory: TenantUnitOfWorkFactory,
        client: Any,
        system_code: str = "agentos",
        cache: Any | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._client = client
        self._system_code = system_code
        # 进程内缓存：写库成功后同步刷新，使执行期无需查库。
        self._cache = cache

    async def sync_tenant(self, tenant_id: str) -> int:
        if not tenant_id.strip():
            return 0
        # chat-auth 签名是 fetch_snapshot(system_code, tenant_id)
        body = await self._client.fetch_snapshot(self._system_code, tenant_id)
        version = int(body.get("version", 0))
        if version <= 0:
            raise RuntimeError("chat-auth 授权快照缺少有效版本号")
        grants_raw = body.get("grants", [])
        if not isinstance(grants_raw, list):
            raise RuntimeError("chat-auth 授权快照 grants 格式无效")
        # chat-auth DTO record 字段是 camelCase（userId / permissionCode）；
        # 项目未启用 snake_case 命名策略，兼容两种写法防止后续契约再漂移。
        grants: list[tuple[str, str]] = []
        for item in grants_raw:
            if not isinstance(item, dict):
                continue
            user_id = item.get("userId") or item.get("user_id")
            permission_code = item.get("permissionCode") or item.get("permission_code")
            if isinstance(user_id, str) and isinstance(permission_code, str):
                grants.append((user_id, permission_code))

        subjects_raw = body.get("subjects", [])
        if not isinstance(subjects_raw, list):
            raise RuntimeError("chat-auth 授权快照 subjects 格式无效")
        subjects: list[AuthorizationSnapshotSubject] = []
        for item in subjects_raw:
            if not isinstance(item, dict):
                continue
            subject_user_id = item.get("userId") or item.get("user_id")
            if not isinstance(subject_user_id, str):
                continue
            raw_depts = item.get("deptIds") or item.get("dept_ids") or []
            dept_ids = tuple(str(d) for d in raw_depts) if isinstance(raw_depts, list) else ()
            raw_dept = item.get("deptId") or item.get("dept_id")
            raw_roles = item.get("roleCodes") or item.get("role_codes") or []
            role_codes = tuple(str(r) for r in raw_roles) if isinstance(raw_roles, list) else ()
            subjects.append(
                AuthorizationSnapshotSubject(
                    user_id=subject_user_id,
                    dept_id=raw_dept if isinstance(raw_dept, str) else None,
                    unrestricted=bool(item.get("unrestricted", False)),
                    include_self=bool(item.get("includeSelf", item.get("include_self", False))),
                    dept_ids=dept_ids,
                    role_codes=role_codes,
                )
            )

        async with self._uow_factory(tenant_id) as active:
            current = await active.authorization_snapshot.state(tenant_id, self._system_code)
            if current is not None and version <= current.version:
                # 版本未前进：库里已是较新或相同的数据，但内存缓存可能因进程
                # 重启为空——用库里的当前版本回填，避免长期走「未命中查库」。
                if self._cache is not None and not self._cache.has_tenant(tenant_id):
                    stored = await active.authorization_snapshot.all_grants(
                        tenant_id, self._system_code
                    )
                    stored_subjects = await active.authorization_snapshot.all_subjects(
                        tenant_id, self._system_code
                    )
                    self._cache.replace_tenant(
                        tenant_id, current.version, stored, stored_subjects
                    )
                return current.version
            await active.authorization_snapshot.replace_snapshot(
                tenant_id,
                self._system_code,
                version,
                grants,
                subjects,
            )
            await active.commit()
        # 写库提交成功后再刷新缓存：缓存不先于持久化生效，避免回滚后内存与库不一致。
        if self._cache is not None:
            self._cache.replace_tenant(tenant_id, version, grants, subjects)
        return version
