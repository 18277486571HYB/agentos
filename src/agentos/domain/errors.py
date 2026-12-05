"""领域层类型化错误：覆盖参数、认证、权限、策略、冲突、超时、外部失败与内部错误。

规则：
- 所有错误只依赖 stdlib，禁止引入框架或基础设施依赖。
- HTTP / gRPC / Queue 层负责将这些错误映射到各自协议的错误码。
- 错误信息禁止包含 Secret、JWT payload 或外部系统的内部细节。
- UNKNOWN_SIDE_EFFECT 表示已发出外部副作用但结果不确定，调用方不得重试。
"""

from __future__ import annotations

from enum import StrEnum

# ──────────────────────────────────────────────
# 错误分类枚举
# ──────────────────────────────────────────────


class ErrorCode(StrEnum):
    """稳定的错误码，跨 HTTP / gRPC / 日志保持一致。

    添加新错误码时只能追加，不得修改或删除已有值。
    """

    # 参数校验
    INVALID_ARGUMENT = "invalid_argument"
    MISSING_REQUIRED_FIELD = "missing_required_field"
    VALUE_OUT_OF_RANGE = "value_out_of_range"

    # 认证
    UNAUTHENTICATED = "unauthenticated"
    TOKEN_EXPIRED = "token_expired"
    TOKEN_INVALID = "token_invalid"

    # 权限
    FORBIDDEN = "forbidden"
    TENANT_MISMATCH = "tenant_mismatch"
    RESOURCE_NOT_OWNED = "resource_not_owned"

    # 策略（业务规则拒绝）
    POLICY_VIOLATION = "policy_violation"
    QUOTA_EXCEEDED = "quota_exceeded"
    CAPABILITY_DISABLED = "capability_disabled"

    # 冲突 / 并发
    CONFLICT = "conflict"
    ALREADY_EXISTS = "already_exists"
    ALREADY_TERMINAL = "already_terminal"
    OPTIMISTIC_LOCK_FAILURE = "optimistic_lock_failure"
    EXECUTION_LEASE_LOST = "execution_lease_lost"

    # 未找到
    NOT_FOUND = "not_found"

    # 超时
    DEADLINE_EXCEEDED = "deadline_exceeded"
    TOOL_TIMEOUT = "tool_timeout"

    # 外部副作用不确定
    UNKNOWN_SIDE_EFFECT = "unknown_side_effect"

    # 外部依赖失败
    EXTERNAL_DEPENDENCY_FAILED = "external_dependency_failed"

    # 上下文压缩失败
    CONTEXT_COMPRESSION_FAILED = "context_compression_failed"

    # 内部错误
    INTERNAL_ERROR = "internal_error"


# ──────────────────────────────────────────────
# 基础错误类
# ──────────────────────────────────────────────


class AgentOSError(Exception):
    """AgentOS 所有领域错误的基类。

    携带稳定 error_code 供协议层映射；message 面向内部日志，不直接暴露给终端用户。
    """

    def __init__(
        self,
        message: str,
        *,
        code: ErrorCode = ErrorCode.INTERNAL_ERROR,
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


# ──────────────────────────────────────────────
# 参数校验错误
# ──────────────────────────────────────────────


class InvalidArgumentError(AgentOSError):
    """请求参数非法（类型错误、格式不符、值越界等）。"""

    def __init__(self, message: str, *, field: str | None = None) -> None:
        super().__init__(message, code=ErrorCode.INVALID_ARGUMENT)
        self.field = field


class MissingRequiredFieldError(AgentOSError):
    """必填字段缺失。"""

    def __init__(self, field: str) -> None:
        super().__init__(f"必填字段缺失：{field}", code=ErrorCode.MISSING_REQUIRED_FIELD)
        self.field = field


# ──────────────────────────────────────────────
# 权限与策略错误
# ──────────────────────────────────────────────


class ForbiddenError(AgentOSError):
    """调用方没有执行该操作的主体级授权（区别于业务策略拒绝）。

    携带被拒绝的资源名，供上层在错误详情中明确列出「哪些东西没有授权」，
    而不是静默裁剪后继续执行。
    """

    def __init__(
        self,
        message: str,
        *,
        denials: tuple[str, ...] = (),
        source: str | None = None,
    ) -> None:
        super().__init__(message, code=ErrorCode.FORBIDDEN)
        self.denials = denials
        self.source = source


class PolicyViolationError(AgentOSError):
    """请求违反业务策略（如超出配额、能力未开启等）。"""

    def __init__(self, message: str, *, policy: str | None = None) -> None:
        super().__init__(message, code=ErrorCode.POLICY_VIOLATION)
        self.policy = policy


class QuotaExceededError(AgentOSError):
    """资源或调用配额已耗尽。"""

    def __init__(self, resource: str, limit: int | float | None = None) -> None:
        detail = f"，上限：{limit}" if limit is not None else ""
        super().__init__(f"配额已耗尽：{resource}{detail}", code=ErrorCode.QUOTA_EXCEEDED)
        self.resource = resource
        self.limit = limit


# ──────────────────────────────────────────────
# 未找到错误
# ──────────────────────────────────────────────


class NotFoundError(AgentOSError):
    """资源不存在或不属于当前租户（统一 404，不暴露跨租户信息）。"""

    def __init__(self, resource_type: str, resource_id: str) -> None:
        super().__init__(
            f"{resource_type} {resource_id!r} 不存在",
            code=ErrorCode.NOT_FOUND,
        )
        self.resource_type = resource_type
        self.resource_id = resource_id


# ──────────────────────────────────────────────
# 冲突 / 并发错误
# ──────────────────────────────────────────────


class ConflictError(AgentOSError):
    """资源已存在或与当前状态冲突。"""

    def __init__(self, message: str) -> None:
        super().__init__(message, code=ErrorCode.CONFLICT)


class AlreadyTerminalError(AgentOSError):
    """聚合根已处于终态，不允许继续迁移状态。"""

    def __init__(self, resource_type: str, resource_id: str, status: str) -> None:
        super().__init__(
            f"{resource_type} {resource_id!r} 已处于终态 {status!r}，不可再次迁移",
            code=ErrorCode.ALREADY_TERMINAL,
        )
        self.resource_type = resource_type
        self.resource_id = resource_id
        self.status = status


class OptimisticLockError(AgentOSError):
    """乐观锁冲突：并发写入版本不一致。调用方可安全重试。"""

    def __init__(self, resource_type: str, resource_id: str) -> None:
        super().__init__(
            f"{resource_type} {resource_id!r} 乐观锁冲突，请重试",
            code=ErrorCode.OPTIMISTIC_LOCK_FAILURE,
            retryable=True,
        )
        self.resource_type = resource_type
        self.resource_id = resource_id


class ExecutionLeaseLostError(AgentOSError):
    """执行权已丢失（租约过期或被接管），当前写入者必须立即停止。

    与乐观锁失败不同：这是终态，不可重试；重试由 RecoveryScanner
    在更高层承担。
    """

    def __init__(self, message: str) -> None:
        super().__init__(
            message,
            code=ErrorCode.EXECUTION_LEASE_LOST,
            retryable=False,
        )


# ──────────────────────────────────────────────
# 超时错误
# ──────────────────────────────────────────────


class DeadlineExceededError(AgentOSError):
    """操作超过整体截止时间。调用方可根据幂等性决定是否重试。"""

    def __init__(self, operation: str, timeout_seconds: float | None = None) -> None:
        detail = f"（超时：{timeout_seconds}s）" if timeout_seconds is not None else ""
        super().__init__(
            f"操作超时：{operation}{detail}",
            code=ErrorCode.DEADLINE_EXCEEDED,
            retryable=False,  # 必须由调用方查询状态后决定，不可盲目重试
        )
        self.operation = operation
        self.timeout_seconds = timeout_seconds


class ToolTimeoutError(AgentOSError):
    """工具调用超时；副作用状态不确定，不可重试。"""

    def __init__(self, tool_name: str, operation_id: str, timeout_seconds: float) -> None:
        super().__init__(
            f"工具 {tool_name!r} 调用超时（operation_id={operation_id}，{timeout_seconds}s）",
            code=ErrorCode.TOOL_TIMEOUT,
            retryable=False,
        )
        self.tool_name = tool_name
        self.operation_id = operation_id
        self.timeout_seconds = timeout_seconds


# ──────────────────────────────────────────────
# 外部副作用不确定
# ──────────────────────────────────────────────


class UnknownSideEffectError(AgentOSError):
    """已发出外部副作用（写操作/调用），但结果不确定。

    调用方必须通过 Operation Ledger 查询实际状态，禁止重试。
    """

    def __init__(self, operation_id: str, description: str) -> None:
        super().__init__(
            f"外部副作用结果未知（operation_id={operation_id}）：{description}",
            code=ErrorCode.UNKNOWN_SIDE_EFFECT,
            retryable=False,
        )
        self.operation_id = operation_id


# ──────────────────────────────────────────────
# 外部依赖失败
# ──────────────────────────────────────────────


class ExternalDependencyError(AgentOSError):
    """外部服务（模型 API、工具服务、第三方接口）返回错误或不可达。

    不包含外部服务的内部错误信息，仅记录服务名和 operation_id。
    status_code 为上游返回的 HTTP 状态码（无 HTTP 响应时为 None），供调用方
    区分「请求形态错」（4xx，如模型不接受该输入）与「基础设施错」（5xx/超时）。
    """

    def __init__(
        self,
        service_name: str,
        operation_id: str | None = None,
        *,
        retryable: bool = True,
        status_code: int | None = None,
    ) -> None:
        detail = f"（operation_id={operation_id}）" if operation_id else ""
        super().__init__(
            f"外部依赖失败：{service_name}{detail}",
            code=ErrorCode.EXTERNAL_DEPENDENCY_FAILED,
            retryable=retryable,
        )
        self.service_name = service_name
        self.operation_id = operation_id
        self.status_code = status_code


# ──────────────────────────────────────────────
# 上下文压缩失败
# ──────────────────────────────────────────────


class ContextCompressionError(AgentOSError):
    """上下文压缩失败：摘要不可用，且没有无损的降级路径。

    stage 标识失败发生在哪一步：``unavailable`` 没有可用的压缩模型、
    ``summarize`` 摘要生成或校验失败、``budget`` 摘要后仍超出模型窗口。
    既然无法在不丢语义的前提下把上下文塞进窗口，调用方必须让任务失败，
    不得继续用被截断的历史向模型提问。
    """

    def __init__(
        self,
        message: str,
        *,
        stage: str,
        attempts: int = 0,
        retryable: bool = False,
    ) -> None:
        super().__init__(
            message,
            code=ErrorCode.CONTEXT_COMPRESSION_FAILED,
            retryable=retryable,
        )
        self.stage = stage
        self.attempts = attempts

    @property
    def user_message(self) -> str:
        """面向终端用户的失败说明，不包含上游响应或内部细节。"""
        if self.stage == "unavailable":
            return "上下文已超出模型窗口，但当前没有可用的摘要模型"
        if self.stage == "budget":
            return "上下文超出模型窗口，摘要后仍未降到窗口以内"
        return "上下文压缩失败，摘要生成未通过校验"


# ──────────────────────────────────────────────
# 内部错误
# ──────────────────────────────────────────────


class InternalError(AgentOSError):
    """内不可预期错误，应触发告警并记录完整 traceback。

    面向客户端时只返回通用错误消息，不暴露任何内部细节。
    """

    def __init__(self, message: str) -> None:
        super().__init__(message, code=ErrorCode.INTERNAL_ERROR)
