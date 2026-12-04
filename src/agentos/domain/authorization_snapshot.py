"""授权快照领域值对象。

三个值对象对应授权副本（chat-auth 计算后同步到本地 Postgres 表）的三类行：

- ``AuthorizationSnapshotState``：某租户某系统当前的快照版本与状态；
- ``AuthorizationSnapshotGrant``：用户 × 权限码（角色已摊平成权限码）；
- ``AuthorizationSnapshotSubject``：用户的角色原文与数据可见范围（已展开）。

分工约定：chat-auth 是控制面，负责「多角色取并集 / ALL 优先 / 部门树展开」
这类计算；AgentOS 只消费成品字段做执行期比对，绝不重算。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class AuthorizationSnapshotState:
    """本地快照的状态行：判定一律只认 status='READY' 的最新版本。

    - ``version``：版本号单调递增，同步服务每轮下发新版本；进程缓存与
      Run 级 AuthorizationContext 的过期判定都比对它。
    - ``status``：SYNCING（正在写入中间态）/ READY（判定可用）；
      判定路径（SQL、缓存回填）必须过滤 READY，避免读到半新半旧。
    """

    tenant_id: str
    system_code: str
    version: int
    synced_at: datetime
    status: str


@dataclass(frozen=True, slots=True)
class AuthorizationSnapshotGrant:
    """一条授权行：user_id 持有 permission_code。

    权限码来自 chat-auth 把「用户 → 角色 → 权限」摊平后的结果，AgentOS
    不存角色-权限关系本身。接口闸与工具权限码闸判定「要求的权限码是否
    被持有」时按 user_id 聚合成集合使用。
    """

    user_id: str
    permission_code: str
    snapshot_version: int


@dataclass(frozen=True, slots=True)
class AuthorizationSnapshotSubject:
    """单个账号的授权主体：角色编码与数据可见范围，均由 chat-auth 计算后下发。

    字段语义（源头是 chat-auth 里角色的 data_scope，六种：ALL / CUSTOM /
    DEPT / DEPT_AND_CHILD / SELF / DEPT_AND_CHILD_OR_SELF；多角色取并集）：

    - ``user_id``：账号主键（对应 chat-auth 的 principal_id）。
    - ``dept_id``：该账号**自身归属**的部门，可能为 None（没挂部门）。
      它是账号属性，不参与可见范围判定；会话可见性用它回答
      「这个会话属于哪个部门的数据」。
    - ``unrestricted``：数据范围豁免开关。是平台管理员、或任一角色
      data_scope=ALL 时为 true；含义是「全租户任何部门的数据都可见」。
      部门闸见到它直接放行，不再逐部门比对。
    - ``include_self``：「仅本人」信号，任一角色带 SELF 语义时为 true。
      **当前无消费方**：会话行级可见性的「本人」分支硬编码
      ``s.user_id = 查看者``（session_visible.sql），没有读这个字段——
      本人可见是默认规则，不需要开关。它随快照下发并落库，是为将来
      「数据既不归属部门、也不归属查看者」的第三方资源预留的放行依据
      （届时 SELF 角色者按归属本人放行）。读它的判定出现前，改角色
      data_scope 为 SELF 不会改变任何行为。
    - ``dept_ids``：实际可见部门的**展开结果**（本部门 / 子树展开 /
      CUSTOM 手选部门，多角色并集），判定用它而不是重算配置。
      空元组 + unrestricted=false 表示看得见任何部门的共享数据。
    - ``role_codes``：持有的角色**编码原文**。与 grants 的差异：权限码
      已摊平、角色必须保原文，因为工具角色闸（os_tool_role_scope）存
      的是管理员填的编码，两边按编码相等匹配。

    fail-closed 约定：快照里查不到该账号时，上游按「无角色、无可见部门、
    不豁免」的主体兜底（见 AuthorizedToolExecutor._fresh_context），
    绝不退化为租户全量。
    """

    user_id: str
    dept_id: str | None
    unrestricted: bool
    include_self: bool
    dept_ids: tuple[str, ...]
    role_codes: tuple[str, ...] = ()

    def allows_dept(self, dept_id: str | None) -> bool:
        """该部门的数据是否在可见范围内。

        unrestricted 直接放行；未归属部门（None）的数据只有不受限时可见；
        否则按展开后的 dept_ids 判断。会话行级可见性用这个方法。
        """
        if self.unrestricted:
            return True
        if dept_id is None:
            return False
        return dept_id in self.dept_ids

    def has_any_role(self, role_codes: frozenset[str] | set[str]) -> bool:
        """是否具备给定角色编码集合中的任一角色（工具角色闸用）。"""
        return any(code in role_codes for code in self.role_codes)


@dataclass(frozen=True, slots=True)
class AuthorizationContext:
    """一次 Agent Run 的授权上下文：Run 开始时构造，Run 内所有工具调用复用。

    携带两份用户侧结论（均来自 chat-auth 同步的授权副本的进程内缓存）：
    - ``permissions``：权限码集合 → 权限码闸（工具要求的 required_permissions
      是否为其子集）；
    - ``subject``：角色原文与部门展开 → 范围闸（工具配置的角色/部门范围是否
      与之相交）。

    ``version`` 是构造时进程缓存里的快照版本，``loaded_at`` 用于 TTL 兜底。
    执行闸每次调用先比对 ``version`` 与缓存当前版本、``loaded_at`` 与最大
    年龄：任一过期即重建。重建后仍不满足就拒绝——撤权最迟在下一次工具
    调用生效，Run 中途不会拿着旧权限继续执行。

    它不是永久有效的授权凭证：所有判定都发生在执行闸内部，过期由闸负责，
    调用方不能绕过闸直接使用。
    """

    tenant_id: str
    user_id: str
    permissions: frozenset[str]
    subject: AuthorizationSnapshotSubject
    version: int
    loaded_at: datetime
