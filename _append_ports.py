import pathlib

path = pathlib.Path(r"D:\ChatMov\agentos\src\agentos\domain\ports.py")
content = path.read_text(encoding="utf-8")

if "OperationLedgerPort" in content:
    print("已存在，跳过")
else:
    addition = """

# ──────────────────────────────────────────────
# Operation Ledger Port
# ──────────────────────────────────────────────


@runtime_checkable
class OperationLedgerPort(Protocol):
    \"\"\"幂等账本端口：追踪每次外部副作用的意图与结果。

    发出任何外部副作用前先调用 record_intent；
    副作用结束后调用 resolve。
    相同 operation_id 重复调用 record_intent 应幂等跳过。
    \"\"\"

    async def record_intent(
        self,
        *,
        operation_id: str,
        tenant_id: str,
        category: str,
        intent: str,
        metadata: dict[str, object] | None = None,
    ) -> None:
        \"\"\"写入 PENDING 意图记录；相同 operation_id 已存在时幂等跳过。\"\"\"
        ...

    async def resolve(
        self,
        *,
        operation_id: str,
        tenant_id: str,
        status: str,
        result_summary: str = "",
    ) -> None:
        \"\"\"迁移到终态（success / failed / unknown）。

        记录不存在时抛出 OperationNotFoundError；
        已是终态时抛出 OperationAlreadyResolvedError。
        \"\"\"
        ...

    async def get(
        self,
        *,
        operation_id: str,
        tenant_id: str,
    ) -> object | None:
        \"\"\"查询 operation 记录；不存在时返回 None。\"\"\"
        ...


# ──────────────────────────────────────────────
# ResourceAuthorization Port
# ──────────────────────────────────────────────


@runtime_checkable
class ResourceAuthorizationPort(Protocol):
    \"\"\"资源级授权决策端口：对具体资源执行 allow / deny 决策。

    每次写操作前必须调用；fail closed 原则：网络失败时返回 False。
    \"\"\"

    async def authorize(
        self,
        *,
        principal_tenant_id: str,
        principal_user_id: str,
        resource_type: str,
        resource_id: str,
        resource_tenant_id: str,
        action: str,
    ) -> bool:
        \"\"\"授权决策；True 允许，False 拒绝（含网络失败）。不抛出异常。\"\"\"
        ...

    async def assert_authorized(
        self,
        *,
        principal_tenant_id: str,
        principal_user_id: str,
        resource_type: str,
        resource_id: str,
        resource_tenant_id: str,
        action: str,
    ) -> None:
        \"\"\"同 authorize，但拒绝时直接抛出 AuthorizationError。\"\"\"
        ...
"""
    path.write_text(content + addition, encoding="utf-8")
    print("追加成功")
