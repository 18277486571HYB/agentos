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

## 发布流程
1. 修改 proto → buf lint + breaking check
2. `cd python-sdk && python generate.py` 重新生成
3. `python generate.py --check` 验证一致性
4. `uv build` 构建 wheel
5. 版本标记，发布到私有仓库（或本地 editable 安装用于开发）

## 跨仓令牌声明约定（chat-auth → AgentOS）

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
