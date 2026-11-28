---
name: agentos-python-engineering
description: 以生产级 Python 服务的标准构建和维护 AgentOS。
---

# AgentOS Python 工程 Skill

## 目的

按照生产级 Python 服务建设 AgentOS，而不是制作 Demo。

## 每个子步骤开始前

1. **检查（Inspect）**：阅读当前目录树、相关测试、契约、API 文档、项目文档和 ADR。
2. **计划（Plan）**：说明要新增或修改的文件、依赖方向、兼容性影响、migration 影响和验收检查。
3. **实现（Implement）**：只在当前子步骤内完成最小且完整的变更。
4. **验证（Verify）**：执行适用的专项测试、格式化、Lint、类型检查、契约检查和 migration 检查。
5. **审查（Review）**：检查 Diff 中的安全性、多租户、幂等性、生命周期、回滚、兼容性和范围风险。
6. **文档同步（Document）**：只要变更需要，就同步更新 API 文档和项目文档。
7. **汇报（Report）**：列出修改文件、执行命令、验证证据、未解决风险和准确的下一子步骤。

任何验收检查失败，都必须停留在当前子步骤修复。当前子步骤未被接受前，不得进入依赖它的后续子步骤。

## Python 基线

- Python 版本：3.11 或更高版本。
- 新代码使用 `ruff format`、`ruff check` 和严格类型检查。
- 使用 `pytest`；先运行单元测试，再运行集成测试和契约测试。
- I/O 使用 `asyncio`。严禁使用同步网络或数据库调用阻塞事件循环。
- 在边界处使用 `Protocol`、`dataclass` 或 Pydantic 模型。没有经过说明，不得使用 `Any`。
- 使用有类型的 Domain 和 Application 错误。不得使用会隐藏失败的宽泛 `except`。
- 从环境变量或配置对象加载配置。严禁硬编码 Secret、Token、密码或 URL。
- 新依赖必须说明引入理由、版本范围、锁定策略、许可证审查和供应链审查结果。

## 代码风格与包边界

- 严格遵守现有的 `src/agentos` 包拆分。
- 没有 ADR，不得新建顶层包，也不得跨包移动代码。
- 不得在路由、脚本、Worker Handler 或 Repository 中编写业务逻辑。
- 不得绕过 Application Service、PolicyEngine、UnitOfWork 或 Repository 边界。
- Domain 代码必须保持与框架和基础设施无关。
- 不得使用全局可变业务状态。外部客户端必须通过依赖注入创建。
- 注释解释“为什么”，而不是重复“做了什么”。每个 TODO 都必须有负责人或关联的后续任务。
- 注释，日志，异常信息，必须中文
- 保留用户已有的未提交修改。
- 只能在main分支修改代码，不能创建独立分支，独立工作树。
- 每次修改完毕，必须提交到远程。
- 每次写完代码，都必须不能自主决定写测试类执行，要得到明确指令，才可以开始测试。

## SQL 与数据库规则

- 严禁在 Python 源码中编写 SQL。
- SQL 只允许放在 `src/agentos/infrastructure/postgres/sql/`。
- Repository 是唯一可以加载并执行业务 SQL 的应用组件。
- 数据库 Schema 和数据变更必须使用 `migrations/` 下的版本化文件。
- 使用绑定参数。严禁拼接、插值、f-string 或格式化 SQL。
- 动态表名、列名和排序字段只能使用白名单。
- 用户输入永远不得拼接到 SQL 中。
- 每个 SQL 文件和 migration 都必须有集成测试覆盖，并记录回滚或 forward-fix 说明。

## 依赖规则

- **Domain**：只能依赖标准库、纯类型和 Domain Ports。不得依赖 FastAPI、ORM、SQL、`grpcio`、Redis、Queue、HTTP Client 或厂商 SDK。
- **Application**：负责用例、事务边界、Domain Ports 和策略接口。不得直接连接数据库、编写 SQL、依赖 `FastAPI Request` 或使用外部 SDK。
- **Runtime**：通过 Ports 编排 Loop、Context、Model、Tool 和 Recovery。不得包含 SQL、具体 Repository 实现或直接数据库连接。
- **Interface**：负责 HTTP/SSE DTO、认证中间件和错误映射。不得包含 SQL、直接数据库访问、直接 Tool 执行或 Handler 中的业务循环。
- **Infrastructure**：为 PostgreSQL、Queue、Redis、HTTP、gRPC 和存储实现 Ports。不得依赖 Interface，也不得定义领域策略。
- **Worker**：通过复用 Application 和 Runtime 完成消费、Lease、执行、Checkpoint 和 Recovery。不得复制 Domain 规则，也不得绕过 Authorization、Lease 或 Fencing。

## 认证、Proto、SDK 与调用边界

- `chat-auth` 是身份和平台权限权威。AgentOS 还要负责资源、租户、能力、风险和审批决策。
- 规范 Proto 只能存在于 `chat-common`。AgentOS 不得创建第二个 `proto/` 目录。
- AgentOS 安装已发布且已锁定版本的 `chat-platform-grpc-python` wheel。严禁在启动时生成 Proto。
- 生成的 protobuf 文件严禁手工编辑。
- AgentOS 模块通过 Python Ports 调用。不得在模块之间创建内部 HTTP 服务。
- gRPC 只用于隔离的或高频的 Tool Worker 调用，并且必须使用连接池化的安全 Channel、明确的截止时间、取消机制、并发限制和优雅关闭流程。
- SDK 是可安装的 Python 库，不是额外的运行时服务。

## 信息不确定时必须停止猜测

如果当前代码、接口、Proto、数据库 Schema、配置或业务规则未知：

1. 停止实现，不得猜测。
2. 报告不确定点。
3. 列出必须检查的文件。
4. 给出兼容的实现选项。
5. 如果决策会改变边界，则创建 ADR 或请求创建 ADR。

绝不能猜测 `chat-auth` URL、JWT Claims、JWKS、Proto Package、SDK Import Path、数据库表、队列消息格式，或现有类名和方法名。

## 范围规则

每个 AI 子步骤只能修改已声明的文件和模块。

禁止：

- 执行无关重构；
- 修改未请求的模块；
- 为了让测试通过而修改测试预期；
- 删除现有行为；
- 没有兼容性说明就改变公共 API、Proto、Event、Queue、数据库或 SDK 行为；
- 因为实现方便而提前编写未来阶段的代码。

## 安全与多租户

- 每次写入都必须进行租户/资源授权，并记录审计决策。
- 读取、搜索、下载和订阅也必须执行资源范围校验。
- 未知身份、权限、Tool 或 capability 默认拒绝。
- 高风险 Tool 必须经过 Policy 和 Approval。
- 永远不得记录 Token、Secret、密码、私钥或原始 JWT。
- 未经批准的数据策略允许，不得记录完整 Prompt 或敏感业务内容。
- 绝不能把用户原始 JWT 转发给 Tool Worker。必须使用与租户、Run、Step、Tool、operation 和资源绑定的短期、范围受限执行 capability。
- 生产数据不得直接复制到本地测试。使用合成数据或经批准的脱敏 Fixture。
- URL、Token、Key 和凭据必须来自配置或 Secret Manager。

## 外部副作用、恢复与重试

- 每个外部副作用都必须有 `operation_id`、超时/截止时间、重试语义和幂等语义。
- 每个长时间运行的 Run 都必须具备 Lease、Fencing、Checkpoint、Cancellation 和 Recovery 行为。
- 使用 Event、Outbox 和持久化的 operation 状态记录事实。不得根据内存、基于 sleep 的重试或日志推断完成状态。
- 只重试明确标记为可重试的错误。
- 不得盲目重试非幂等副作用。
- 重试次数和总耗时必须有限。使用有上限的退避，并遵守 operation deadline。
- 记录经过脱敏的重试原因、重试次数和最终状态。严禁无限重试循环。
- 超时后结果未知时，应查询、对账、补偿或进入明确的 pending 状态，不得假设副作用没有发生。

## 资源生命周期

- 释放数据库连接、事务、HTTP 客户端、gRPC Channel、队列消费者、文件句柄和临时文件。
- 后台任务和 Tool 调用必须可取消，并且遵守 deadline。
- 不得创建没有生命周期管理的 fire-and-forget 任务，也不得创建没有明确生命周期所有者的全局客户端。
- Worker 关闭时，必须先停止接收新任务，然后在关闭预算内等待或取消活动任务，持久化 Checkpoint，按照协议确认消息，释放资源并保留恢复状态。

## 兼容性与发布

对于每一次 Proto、OpenAPI、Event Schema、Queue Message、数据库 Schema、SDK、配置或 migration 变更，必须说明：

- 旧客户端是否仍然兼容；
- 旧 Worker 是否仍然兼容；
- 运行中的 Run 是否仍然可读取和恢复；
- 是否需要版本升级；
- 是否需要灰度发布或双读/双写阶段；
- 是否可以回滚；
- 旧数据如何读取；
- 新旧版本如何同时运行。

不得复用已删除的 Proto 字段编号，也不得静默改变字段含义。不得声称所有数据库变更都可以降级；必须如实说明备份、恢复、forward-fix 和回滚限制。

## API 文档规则

- 每个新增、变更或删除的 API，都必须在同一个变更中更新 API 文档。
- API 文档必须通过 OpenAPI 校验和契约测试。
- 必须记录 Method/Path、请求 Headers、认证方式、租户/资源权限、请求与响应示例、错误、幂等性、分页/排序/Cursor、超时/重试指导、异步语义、适用时的 SSE 事件与恢复行为、API 版本、废弃策略、副作用、Usage 和 Audit 行为。
- 不得只改代码而不改 API 文档。
- 不得让文档与运行时行为不一致。
- 如果某个子步骤没有 API 影响，必须在报告中明确写出“不适用”，并解释原因。

## 项目文档规则

本项目只维护以下三个文档文件，不得在此之外新建文档：

| 文件 | 职责 |
|------|------|
| `README.md` | 当前阶段、工程规则、本地运行方式、仓库结构 |
| `docs/api/README.md` | HTTP API 接口文档：路径、请求/响应、状态机、错误码 |
| `docs/contracts/chat-common.md` | Proto 路径、SDK 版本、包导入路径等跨服务契约信息 |

- 每个子步骤只需判断以上三个文件是否需要更新，不得新建其他文档目录或文件。
- 有 API 变更时必须更新 `docs/api/README.md`；无 API 变更时在报告中写明"不适用"。
- 模块、包、配置、数据库表、运行方式变更时更新 `README.md`。
- Proto 路径、SDK 版本或包导入路径变更时更新 `docs/contracts/chat-common.md`。
- 必须在同一个变更中删除过期的命令、路径、配置和接口说明。
- 项目文档必须使用中文说明。

## Git 规则

每个子步骤都应产出独立、可审查、可回滚的变更或提交。

示例：

- `feat(3.2): add run state machine`
- `test(3.2): add invalid transition tests`
- `fix(3.2): reject terminal state mutation`

不得把无关格式化、临时调试代码、Secret、本地配置或无关功能混入当前变更。

## 不可妥协的规则

- 每次写入都必须进行租户/资源授权，并记录审计决策。
- 每个外部副作用都必须有 `operation_id`、超时、重试和幂等语义。
- 每个长时间运行的 Run 都必须具备 Lease、Fencing、Checkpoint、Cancellation 和 Recovery 行为。
- 每次 Schema、配置或 migration 变更都必须记录兼容性与回滚说明。
- 每次公共 API 变更都必须在同一个变更中更新 API 文档。
- 每次适用的模块、配置或部署变更都必须更新项目文档。
- 生成的 protobuf 文件严禁手工编辑。
- 测试必须同时证明成功路径和失败路径。

## Definition of Done

只有满足以下条件，一个子步骤才算完成：

- 代码位于声明的包和范围内；
- 适用的单元、集成、契约、migration 和失败路径测试均已完成；
- Ruff 格式化、Ruff Lint 和严格类型检查通过；
- 适用的 API、Proto、Event、Queue、SDK 和 migration 检查通过；
- 已记录安全性、多租户、幂等性、取消、资源生命周期和恢复审查；
- API 文档已更新，或者明确标记为不适用并给出原因；
- 项目文档、ADR、README、Runbook 或架构图已按适用情况更新；
- migration、配置、兼容性和回滚影响已记录；
- 测试、构建和产物证据已经归档；
- 已汇报剩余风险和准确的下一子步骤。

## 必须使用的子步骤报告格式

```text
子步骤完成报告

1. 子步骤与状态
   子步骤编号、目标、实际状态和前置条件。

2. changed_files 及修改原因
   文件列表、所属包和每个文件的修改原因。

3. 代码与 migration 说明
   实现摘要、SQL/migration、配置、依赖和契约变更。

4. 专项测试命令与结果
   执行的命令、结果、失败路径、证据位置，以及因原因未执行的项目。

5. Lint/类型/契约结果
   Ruff、类型、OpenAPI/Proto/Event/Queue/SDK 和 migration 检查结果。

6. 安全与多租户审查
   授权、多租户、审计、幂等、重试、取消和资源生命周期审查。

7. API 文档变更
   文档路径与摘要；如果不适用，说明原因。

8. 项目文档变更
   项目文档、ADR、README、Runbook 和架构图变更。

9. 回滚或兼容性影响
   回滚/恢复步骤，以及对旧客户端、旧 Worker 和运行中 Run 的影响。

10. 未解决风险
    未解决的问题、阻塞条件、待决策事项和负责人。

11. 准确的下一子步骤
    接受后唯一明确的下一子步骤；如果未接受，只列出修复动作。
```
