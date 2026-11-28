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
4. **验证（Verify）**：只执行格式化、Lint、类型检查、编译检查。
5. **审查（Review）**：检查 Diff 中的安全性、多租户、幂等性、生命周期、回滚、兼容性和范围风险。


## Python 基线

- Python 版本：3.11 或更高版本。
- 新代码使用 `ruff format`、`ruff check` 和严格类型检查。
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



## 范围规则

每个 AI 子步骤只能修改已声明的文件和模块。

禁止：

- 执行无关重构；
- 修改未请求的模块；
- 为了让测试通过而修改测试预期；
- 删除现有行为；
- 没有兼容性说明就改变公共 API、Proto、Event、Queue、数据库或 SDK 行为；
- 因为实现方便而提前编写未来阶段的代码。


## 资源生命周期

- 释放数据库连接、事务、HTTP 客户端、gRPC Channel、队列消费者、文件句柄和临时文件。
- 后台任务和 Tool 调用必须可取消，并且遵守 deadline。
- 不得创建没有生命周期管理的 fire-and-forget 任务，也不得创建没有明确生命周期所有者的全局客户端。
- Worker 关闭时，必须先停止接收新任务，然后在关闭预算内等待或取消活动任务，持久化 Checkpoint，按照协议确认消息，释放资源并保留恢复状态。



## Git 规则

每个子步骤都应产出独立、可审查、可回滚的变更或提交。

示例：

- `feat(3.2): add run state machine`
- `test(3.2): add invalid transition tests`
- `fix(3.2): reject terminal state mutation`

```
