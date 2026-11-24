# chat-common 契约说明

## 仓库路径
`D:\ChatMov\chat-common`

## Proto 规范
- 根目录：`D:\ChatMov\chat-common\proto`
- 命名规则：`chatmov/platform/<domain>/v1/<domain>.proto`
- buf 配置：`buf.yaml`（version: v2，lint: STANDARD，breaking: FILE）

## 现有 Proto 文件
| 文件 | package | 服务 |
|------|---------|------|
| `chatmov/platform/capability/v1/capability.proto` | `chatmov.platform.capability.v1` | CapabilityService（Execute/Stream/Validate/EstimateCost） |
| `chatmov/platform/plugin/v1/plugin_registry.proto` | `chatmov.platform.plugin.v1` | RegistryService（Register/Validate/Publish/Bind） |

## Python SDK
- 包名：`chat-platform-grpc-python`
- 版本：`0.1.0`
- 依赖：`grpcio>=1.84.0,<1.85.0`，`protobuf>=7.35.1,<8.0.0`
- 导入路径：
  - `from chatmov.platform.capability.v1 import capability_pb2, capability_pb2_grpc`
  - `from chatmov.platform.plugin.v1 import plugin_registry_pb2, plugin_registry_pb2_grpc`
- 生成脚本：`python-sdk/generate.py`（扫描 proto/ 下全部 .proto，禁止手动修改生成文件）
- 构建：`cd python-sdk && uv build`（产物在 `dist/`）

## AgentOS 所需 Proto 评估（2.2 决策）
AgentOS 与 chat-auth 的权限查询走 HTTP REST，不属于高频 gRPC 场景。
现有 capability.proto 已覆盖 AgentOS 调用 Model Worker 的场景。
**结论：本版本无需新增 Proto**，当前两个 Proto 已满足 AgentOS 需求。
若后续需要新增，命名遵循 `chatmov/platform/<domain>/v1/` 规范，字段编号不得复用。

## AgentOS 外部工具插件的协议（2026-11-24 变更）

AgentOS 的**外部工具插件不再走 capability.proto**，改为标准 MCP（Streamable HTTP）：

- 插件 `entry_endpoint` 是一个 MCP Streamable HTTP 地址；
- 安装时调用 MCP `tools/list` 获取工具定义，执行时调用 `tools/call`；
- 因此 AgentOS 不再依赖 `chat-platform-grpc-python` wheel，也不需要 `ExecutionCapability` 签名密钥。

`capability.proto` 与 `plugin_registry.proto` 仍由 chat-common 发布，供其它系统使用；
AgentOS 已无调用方。若后续 AgentOS 重新需要 gRPC 能力，应按本节约定重新评估。

## 发布流程
1. 修改 proto → buf lint + breaking check
2. `cd python-sdk && python generate.py` 重新生成
3. `python generate.py --check` 验证一致性
4. `uv build` 构建 wheel
5. 版本标记，发布到私有仓库（或本地 editable 安装用于开发）

## AgentOS 认证与授权接入协议

AgentOS 是独立的 Agent Runtime，不绑定 chat-auth、Keycloak、Auth0 或任何业务平台。外部系统只负责证明调用者身份，并将 AgentOS 能理解的身份/授权声明提供给 AgentOS；AgentOS 自己负责最终租户作用域、AgentOS 资源授权、工具授权和租户隔离。

### 外部系统必须提供的标准信息

无论外部系统使用 JWT/JWKS、未来的 introspection，还是自定义适配器，最终都必须转换为 AgentOS 的标准 `Principal`：

| 信息 | 必填 | AgentOS 语义 |
|---|---|---|
| `issuer` | 是 | 身份签发域；与 `subject_id` 组成稳定外部身份键 |
| `subject_id` | 是 | 外部系统中的稳定主体 ID；用户和机器都不能使用临时显示名 |
| `principal_type` | 是 | `user` / `machine` / `agent` |
| `tenant_id` | 是 | 凭证声明的默认租户，不代表管理员请求最终选择的租户 |
| `scopes` | 否 | AgentOS 粗粒度能力；外部角色必须映射成 AgentOS scope |
| `app_id` | 机器凭证建议 | 机器应用标识 |
| `is_machine` | 机器凭证必填 | 只能由签发方声明，调用者不能自报 |
| `issued_at` / `expires_at` | 是 | 凭证有效期 |
| `credential_id` | 机器凭证建议 | 凭证审计追踪标识，不是明文凭证 |

AgentOS 不接受外部系统原始角色名作为最终授权依据，例如“超级管理员”“运维人员”不是跨系统协议。外部系统必须把角色映射成 AgentOS scope 或通过授权同步提供 AgentOS grant。

### AgentOS 请求安全链

所有 REST、MCP 和内部协议入口都应遵循同一链路：

```text
CredentialVerifier
  → Principal
  → TenantScopeResolver
  → AuthorizationService
  → RequestSecurityContext
  → 业务服务 / MCP / 工具执行器
```

- `CredentialVerifier` 只验证凭证并生成标准 Principal；JWT/JWKS 是当前默认适配方式。
- `TenantScopeResolver` 根据 Principal、请求目标和入口策略生成唯一 `TenantScope`；请求头、请求体和 MCP 工具参数都不能绕过它。
- `AuthorizationService` 执行 AgentOS scope、跨租户资源和策略授权；无法确认时必须拒绝。
- `RequestSecurityContext` 保存 Principal 与最终授权租户，业务层不能从外部平台角色或裸请求头重新推导租户。
- `os_tool_grants` 仍是 AgentOS 自己的工具授权边界，不被外部 scope 替代。

### 租户作用域规则

- 普通主体默认只能访问 Principal 声明的 `tenant_id`。
- 请求指定其他租户时，必须有显式 AgentOS 跨租户授权；`X-AgentOS-Tenant` 只是目标声明，不是授权凭证。
- 没有目标租户时，使用主体默认租户或入口定义的平台默认作用域；需要显式目标的入口返回验证错误。
- 最终 `TenantScope` 才能用于 PostgreSQL RLS、按租户连接池和应用查询。
- MCP 工具参数不得接受或覆盖 `tenant_id`；租户来自已认证的 `RequestSecurityContext`。

### 外部认证适配方式

当前实现支持 JWT/JWKS。未来外部系统可以实现同一 `CredentialVerifier` 端口接入 introspection 或注册表，不要求 AgentOS 核心了解外部平台名称和内部权限表。AgentOS 不在本协议中复制外部密码、长期 Token 或 JWT 签发逻辑。



不在 proto 里，但属于跨仓契约，改动须两侧同时进行。

| claim | 类型 | 签发方 | 消费方语义 |
|---|---|---|---|
| `tenant_id` | string | chat-auth（用户与机器令牌均写） | AgentOS 的数据租户；缺失时回落解析 `sub` 的 `tenant_id:user_id` 前缀 |
| `is_machine` | bool | chat-auth `machineTokenCustomizer`，机器令牌恒 `true` | AgentOS 据此区分机器与用户身份。AgentOS 另保留 `app_id` 存在即视为机器的兼容判定，两者取或 |
| `app_id` | string | chat-auth | 机器令牌所属应用 |
| `credential_id` | string | chat-auth | 机器凭证标识，用于审计追溯 |
| `authorities` | string[] | chat-auth（client_credentials） | 机器令牌的授权 scope 列表；AgentOS 与 `scopes` claim 取并集后作为 `Principal.scopes` |

约定要点：

- **`is_machine` 只能由签发方写入**，客户端传入一律忽略——否则调用方可自行声明机器身份绕过用户态限制。
- 新增声明时两侧同步：chat-auth 写入 + 集成测试断言，AgentOS 读取 + 单元测试覆盖缺省回落到兼容判定。
- `agentos.observability.read` 是租户自助 MCP 模式的凭据：持有它的机器令牌可读**自己租户**的运行监控数据，不跨租户、不需要 `X-AgentOS-Tenant` 头（带了 403）。该 scope 的授予由 chat-auth 侧的应用 scope 配置决定。
- **工具授权不属于本契约**。AgentOS 有自己的权限管理（`os_tool_grants` / `os_tool_grant_audit`，判定见 `grant_authorized_names.sql`），决定「这个人发起的会话能调用哪个插件」。它不来自令牌 claim、不由 chat-auth 的权限码表达，也不会随 `authorities` 变化——chat-auth 管「谁能进业务系统」，AgentOS 管「进了之后能用哪些内部能力」。新增插件工具时不需要在 chat-auth 注册权限码。
