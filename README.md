# AgentOS

AgentOS 是面向商业化 Agent 产品的 Python Agent 运行时与编排底座。

本仓库依据已批准的 AgentOS 代码架构与商业化方案白皮书建设。目前有意先完成工程骨架，再逐步实现领域能力、模型提供商、工具执行和业务治理能力。

## 当前阶段

- 阶段：**可靠 Worker 与上下文检索收尾**——正式 Application ContextEngine、事件索引 Outbox、固定队列、Lease/Fencing、取消与 Recovery 已接入，正在进行失败路径、真实基础设施和部署兼容性验收
- Python：3.11+
- 包根目录：`src/agentos`
- 进程角色：`agentos-api` 和 `agentos-worker`
- 身份与平台权限：`chat-auth`
- 规范 Proto 与生成的 Python SDK：`chat-common`
- API 版本：0.3.0（包含 Agent 管理、Session、Task、SSE 事件流）

### 已完成大步骤

| 步骤 | 内容 |
|------|------|
| 1 | 工程骨架、进程启动和仓库契约检查 |
| 2 | 接入 chat-common、Python SDK 与 chat-auth |
| 3 | 领域模型、状态机、事件与错误契约 |
| 4 | PostgreSQL、事务、事件存储与幂等操作账本 |
| 6（已完成） | Queue、Worker、Lease、Fencing、Outbox Relay、RecoveryScanner |
| 7（已完成） | Model Gateway、ContextEngine、TaskLoopRunner（完整 Agent Loop）|
| 8（已完成） | Tool 领域模型、ExecutionCapability、GrpcChannelManager、ToolRegistryService |
| 9（已完成） | Plugin/Skill 领域模型、PolicyEngine、QuotaService、UsageLedger、TenantManager、SecretRef |

## 工程规则

每个 AI 编码子步骤开始前，必须阅读并遵守[项目 Skill](.agents/skills/agentos-python-engineering/SKILL.md)。

最重要的规则如下：

- Domain 和 Application 代码不得依赖基础设施框架。
- Python 源码中严禁编写 SQL。
- Proto 只能在 `D:\ChatMov\chat-common` 中维护。
- AgentOS 安装已发布的 `chat-platform-grpc-python` wheel，不在启动时生成 Proto。
- AgentOS 内部 Python 模块通过 Ports 调用；内部模块不拆成 HTTP 服务。
- 每次 API 变更必须在同一个变更中同步更新 API 文档。
- 每次模块、配置、契约、部署或运行模式变更，都必须在适用时同步更新项目文档。

## 本地环境准备

推荐使用 `uv` 作为本地工具。

```powershell
uv sync --group dev
uv run pytest
uv run ruff format --check .
uv run ruff check .
uv run mypy src
.\scripts\check.ps1 -Task all
```

`pre-commit` 钩子会执行锁定版本的格式化、Lint、类型、单元测试和契约检查。使用 `uv run pre-commit install` 安装。覆盖率通过 `./scripts/check.ps1 -Task coverage` 输出；当前阶段尚未设置发布阈值。

当前运行时依赖 FastAPI、asyncpg、HTTP/gRPC 适配器，以及按部署模式安装的 Elasticsearch 与 RabbitMQ 客户端。`elasticsearch` 和 `aio-pika` 保持为可选依赖；没有启用对应基础设施时，Worker 不能声称已完成真实检索、索引或消息验收。

## 可选本地依赖

可选的本地 PostgreSQL、RabbitMQ、Redis、MinIO 和模型替身定义在 [`deploy/README.md`](deploy/README.md) 中。Compose 只提供隔离的开发依赖，不代表生产部署；它使用 PostgreSQL 用户/数据库 `agentos`、主机端口 `55432`，以及 RabbitMQ AMQP 主机端口 `55672`。Worker 需要通过配置显式提供 `AGENTOS_DATABASE_URL`、`AGENTOS_RABBITMQ_URL`，以及正式 Elasticsearch、Embedding 和模型服务地址；Compose 不会自动把这些变量注入 AgentOS 进程。

## 运行基线进程

```powershell
$env:AGENTOS_ENVIRONMENT = "local"
uv run python -m agentos.api_main --health-check
uv run python -m agentos.worker_main --health-check
```

## 数据库初始化与升级

表结构当前统一维护在 `scripts/schema.sql`，脚本可重复执行。它对新表使用 `CREATE TABLE IF NOT EXISTS`，对 Recovery、Outbox 投递租约和历史 Session Agent 列使用增量 `ALTER`。这不是完整的版本化 migration 系统；`CREATE TABLE IF NOT EXISTS` 不会自动修正已有表的类型、约束或索引。

首次或本地隔离环境初始化：

```powershell
# Compose 本地 PostgreSQL：用户和数据库均为 agentos，主机端口默认为 55432
psql -U agentos -h 127.0.0.1 -p 55432 -d agentos -f scripts/schema.sql
```

已有历史数据库升级前必须备份，并在维护窗口执行脚本后检查 `sessions`、`tasks`、`outbox`、`task_leases`、`agent_events` 的列、约束和索引。历史 0002 Schema 中的 `sessions.agent_id` 和 `agent_version_id` 会被保留但改为可空，以兼容当前 Session Repository；不要直接删除历史数据或表。若旧库存在重复 `(session_id, sequence)` 或重复 Outbox 幂等键，必须先人工清理，不能绕过唯一约束。

如果本地没有 `psql` 命令行，可以在 pgAdmin 或 DBeaver 中执行同一脚本。当前没有经过真实数据库连接验收时，只能报告单元测试通过，不能报告 Schema 升级或并发写入已验收。

## 可靠事件流与 Worker 运行语义

- PostgreSQL `agent_events` 是事件事实源；同一 Session 的 `sessions` 行在追加事件时先加 `FOR UPDATE`，再读取 `MAX(sequence)`、插入事件和索引 Outbox。sequence 表示已提交事件的 Session 内顺序；并发事件按取得数据库锁并提交的顺序编号，不表示协程创建顺序。
- Task 提交、取消、完成、失败和 Recovery 使用 Session 级串行化；Task lease 使用单 Task 行和单调递增 `fencing_token`。旧 Worker 的 token 失效后不能覆盖新 Worker 的 Task、Run、Operation 或事件结果。
- Outbox Relay 以消息行为单位使用 `FOR UPDATE SKIP LOCKED` 领取，写入 lease、退避和失败终态。RabbitMQ 发布确认成功后才标记 delivered；数据库 `failed_at` 是 Outbox 的失败终态，不等同于 RabbitMQ DLQ。
- 任务交换机使用 `agentos.tasks`，固定任务队列为 `agentos.tasks.v1`，对应 DLX/DLQ 为 `agentos.tasks.v1.dlx` / `agentos.tasks.v1.dlq`。事件索引固定队列为 `agentos.events.index.v1`，对应 DLX/DLQ 为 `agentos.events.index.dlx` / `agentos.events.index.dlq`。索引链路为 PostgreSQL 事件和 Outbox → RabbitMQ → EventIndexConsumer → Elasticsearch；Elasticsearch 是可重建派生索引。
- 取消会传播到活动模型/工具协程；工具超时、断连或结果不确定进入 Operation `UNKNOWN`，不得盲目重试。`FAILED` 表示已确认没有副作用，可以使用新的 operation_id 重试。
- Backfill 从 PostgreSQL 分批读取可索引事件，支持 dry-run、batch-size、checkpoint 和幂等文档 ID；不能把 Elasticsearch 当作事实源。示例：`uv run python scripts/backfill_event_index.py --dry-run`；真实回填必须显式配置 `AGENTOS_DATABASE_URL`、`AGENTOS_ES_URL`、Embedding 服务，并使用 `--batch-size` 与 `--checkpoint-file`。
- Operation `UNKNOWN` 只表示副作用结果无法确认，不是可自动重试的失败；必须通过外部提供商查询、人工对账或补偿流程确认后，使用新的 `operation_id` 继续，不能重放原操作。

### Elasticsearch 索引切换

当前写入版本索引 `agentos_events_v1`，读取别名为 `agentos_events`。若旧部署已经创建名为 `agentos_events` 的具体索引，不能直接创建同名 alias；必须在维护窗口备份、建立版本索引并完成 PostgreSQL backfill，再原子切换 alias。旧文档缺少当前事件字段或向量时不能直接混用，切换前要完成映射检查和回填验证。

旧版本的 Worker 可能留下以 Worker 标识命名的 durable 队列。切换到固定队列前必须停止旧消费者，盘点并处理旧队列积压，再进行受控退休；混合运行会让同一个 routing key 的消息同时进入旧、新队列，Lease/Fencing 只能阻止部分重复执行，不能消除额外负载。

RabbitMQ 队列参数不可原地修改。已有队列若没有 DLX 参数，新代码用 `x-dead-letter-exchange` 和 `x-dead-letter-routing-key` 重新声明同名队列会收到 `PRECONDITION_FAILED`。禁止应用自动删除或重建现有业务队列；应在维护窗口备份/排空消息后重建，或先采用新的队列版本并完成迁移。DLQ 重放也必须使用受控工具，确认消息 schema、租户范围和幂等键后再操作。

### 本地与真实基础设施验收

本地依赖可按 `deploy/README.md` 启停；若 Docker 不可用，不得声称 PostgreSQL、RabbitMQ、Elasticsearch 或 AI Platform 已完成真实验收。配置真实测试时使用合成数据和隔离资源：

```powershell
$env:AGENTOS_TEST_POSTGRES_DSN = "postgresql://..."
$env:AGENTOS_TEST_RABBITMQ_URL = "amqp://..."
uv run --extra queue pytest -q tests/integration
```

未设置对应环境变量时，集成测试应跳过；已显式设置但连接失败时应失败并脱敏，不得打印连接串、密码、Token 或生产数据。

## 仓库结构

```text
.agents/skills/agentos-python-engineering/SKILL.md  项目级 AI 工程规范
src/agentos/bootstrap/                            配置与依赖组装
src/agentos/interface/                            未来的 HTTP/SSE 与 DTO 边界
src/agentos/application/                          用例与事务边界
src/agentos/domain/                               领域类型、不变量、事件与 Ports
src/agentos/runtime/                              Agent Loop、Context、Model、Tool、Recovery
src/agentos/security/                             chat-auth 与授权集成
src/agentos/capability/                           capability、plugin、skill 与 provider 模型
src/agentos/infrastructure/                       PostgreSQL、Queue、Redis、HTTP、gRPC、存储
src/agentos/worker/                               队列消费与可恢复执行
```

## 状态汇报

每个编码子步骤都必须以 Skill 要求的报告结束。在完整开发流程、测试、部署检查、回滚演练和租户验收全部完成前，不得声称系统已经具备生产就绪状态。
