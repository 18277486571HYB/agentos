"""API 进程与 Worker 进程的依赖组装。

ApplicationContainer 是本项目唯一的组合根，由 api_factory（bootstrap 层）在进程启动时填充。
任何需要访问 service 或 repository 的模块都必须通过容器，禁止自行实例化基础设施对象。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from agentos.application.health import HealthService
from agentos.bootstrap.config import AppConfig

if TYPE_CHECKING:
    from collections.abc import Callable

    from agentos.application.context_engine import ContextEngine
    from agentos.application.ports.context_compressor import ContextCompressorPort
    from agentos.application.ports.context_retriever import ContextRetrieverPort
    from agentos.application.ports.settings_invalidation import SettingsInvalidationBus
    from agentos.application.ports.token_stream import TokenStreamSubscriber
    from agentos.application.run_repository import RunRepository
    from agentos.application.run_service import RunApplicationService
    from agentos.application.settings_service import SettingsApplicationService
    from agentos.application.tenant_manager import TenantManager
    from agentos.application.tenant_status_guard import TenantStatusGuard
    from agentos.application.usage_query_service import UsageQueryService
    from agentos.bootstrap.platform_plugin_sync import PlatformPluginSync
    from agentos.bootstrap.platform_skill_sync import PlatformSkillSync
    from agentos.domain.ports import EventStore
    from agentos.domain.ports_settings import SettingsResolver, SettingsSnapshot
    from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork
    from agentos.security.ports import TokenVerifier
    from agentos.security.request_security import (
        DefaultTenantScopeResolver,
        ScopeAuthorizationService,
    )


@dataclass(frozen=True, slots=True)
class ApplicationContainer:
    """轻量且显式的依赖容器。

    启动时注入实现，测试时可替换为伪实现。
    run_service 是路由层访问 Run 操作的唯一入口，禁止路由直接持有 run_repository。
    uow_factory 是步骤四新增的 UnitOfWork 工厂，供后续应用服务获取事务边界。
    context_retriever / context_compressor 是上下文检索与压缩的长生命周期实例。
    context_engine_factory 接受一个 EventStore，返回已注入 retriever/compressor 的 ContextEngine。
    """

    config: AppConfig
    health_service: HealthService
    run_repository: RunRepository | None = None
    token_verifier: TokenVerifier | None = None
    tenant_scope_resolver: DefaultTenantScopeResolver | None = None
    authorization_service: ScopeAuthorizationService | None = None
    run_service: RunApplicationService | None = None
    # UnitOfWork 工厂：调用后返回新的 PostgresUnitOfWork 实例，供事务操作使用
    uow_factory: Callable[[], PostgresUnitOfWork] | None = None
    context_retriever: ContextRetrieverPort | None = None
    context_compressor: ContextCompressorPort | None = None
    # context_engine_factory(event_store) -> ContextEngine；由 AgentLoop/Worker 每次调用时传入
    # 当前 UoW 事务内的 EventStore，使 ContextEngine 与事务共享连接。
    context_engine_factory: Callable[[EventStore], ContextEngine] | None = None
    token_stream_subscriber: TokenStreamSubscriber | None = None
    # 平台设置的解析器（带进程内缓存）与写入/失效总线；数据库就绪后注入。
    settings_resolver: SettingsResolver | None = None
    settings_invalidation_bus: SettingsInvalidationBus | None = None
    authorization_snapshot_sync: Any | None = None
    authorization_snapshot_bus: Any | None = None
    # 进程内授权缓存：接口鉴权与工具准入读它，避免每次请求查库。
    authorization_cache: Any | None = None
    # settings_service 是路由层访问可变设置的唯一入口，数据库就绪后注入。
    settings_service: SettingsApplicationService | None = None
    # 文件层默认快照：设置解析器缺失或异常时，路由层据此兜底（来自 .env）。
    settings_defaults: SettingsSnapshot | None = None
    # 租户管理应用服务（控制面）：固定主池/控制库 UoW，有 provisioner 时注入。
    # tenants 注册表在控制库，不能用按租户路由的默认 uow_factory。
    tenant_manager: TenantManager | None = None
    # 平台插件向租户库的传播器（分库模式）：插件写操作后由路由触发。
    plugin_sync: PlatformPluginSync | None = None
    # 平台 Skill 向租户库的传播器（分库模式）：启动时全量同步，写操作后即时触发。
    skill_sync: PlatformSkillSync | None = None
    # 平台 Skill 同步消息的目标租户枚举器（分库模式）：SkillService 写 outbox 用。
    skill_sync_targets: Any | None = None
    # 内置工具可见范围的跨库传播器（分库模式）：调整可见范围后由服务触发。
    # 租户状态守卫：entry 校验 suspended/deleted，避免暂停后旧令牌继续可用。
    tenant_status_guard: TenantStatusGuard | None = None
    # 用量计量查询（只读）：token/费用透传 New API，工具只给次数，不做定价。
    usage_service: UsageQueryService | None = None
    # 配额检查（token / 工具调用 / 进程内并发）：限额来自租户设置，套餐的执行侧。
    quota_service: Any | None = None
    # 企业级加密沙箱托管凭证治理服务。
    sandbox_credential_service: Any | None = None
    # 产物存储统一读取器（支持 s3:// 与 file:// 平滑迁移）。
    artifact_blob_reader: Any | None = None


def build_container(config: AppConfig) -> ApplicationContainer:
    """组装应用服务；各实现在外部异步初始化后注入，启动阶段均为 None。

    完整注入流程：
    1. api_factory 创建数据库连接池
    2. 实例化 JwtVerifier
    3. 用 ApplicationContainer(...) 替换此容器（不可变，需重建）
    """
    config.validate()
    return ApplicationContainer(
        config=config,
        health_service=HealthService(
            service_name=config.service_name, environment=config.environment
        ),
        run_repository=None,
        token_verifier=None,
        tenant_scope_resolver=None,
        authorization_service=None,
        run_service=None,
        uow_factory=None,
        context_retriever=None,
        context_compressor=None,
        context_engine_factory=None,
        authorization_snapshot_sync=None,
        authorization_snapshot_bus=None,
        authorization_cache=None,
        settings_resolver=None,
        settings_invalidation_bus=None,
        settings_service=None,
        settings_defaults=None,
        tenant_manager=None,
    )
