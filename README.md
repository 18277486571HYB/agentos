# AgentOS

AgentOS 是面向商业化 Agent 产品的 Python Agent 运行时与编排底座。

本仓库依据已批准的 AgentOS 代码架构与商业化方案白皮书建设。目前有意先完成工程骨架，再逐步实现领域能力、模型提供商、工具执行和业务治理能力。

## 当前阶段

- 阶段：**大步骤五**——应用服务、HTTP API、SSE 与 Agent 发布（步骤四 PostgreSQL 基础设施已完成）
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

当前仓库暂不包含 FastAPI、ORM、`grpcio`、Redis 客户端或厂商 SDK 运行时依赖。只有在具体子步骤确实需要时，经过 Skill 要求的依赖与许可证审查后，才允许引入这些依赖。

## 可选本地依赖

开发专用的 PostgreSQL、Redis、RabbitMQ、MinIO 和模型替身定义在 [`deploy/README.md`](deploy/README.md) 中。使用 Docker Desktop/Compose 时，可运行 `./scripts/local-deps.ps1 -Action Up`，使用 `-Action Status` 查看状态，再使用 `-Action Down` 停止。`-Action Reset` 只会永久删除本项目的本地数据卷。首次使用时，凭据会生成到被 Git 忽略的 `deploy/.env.local` 中。当前这些依赖尚未接入基线进程；MinIO 和模型替身也尚未获准作为生产选型。详见[本地开发运行手册](docs/runbooks/local-development.md)。

## 运行基线进程

```powershell
$env:AGENTOS_ENVIRONMENT = "local"
uv run python -m agentos.api_main --health-check
uv run python -m agentos.worker_main --health-check
```

## 数据库初始化

表结构统一维护在 `scripts/schema.sql`，使用 `CREATE TABLE IF NOT EXISTS`，可重复执行。

首次或新环境初始化：

```powershell
# 1. 确保数据库存在
uv run python _create_db.py

# 2. 建表（需本地安装 psql，或用 Docker exec 执行）
psql -U postgres -h 127.0.0.1 -d agentos -f scripts/schema.sql
```

如果本地没有 psql 命令行，也可以直接在 pgAdmin 或 DBeaver 里打开 `scripts/schema.sql` 执行。

当前基线进程入口只负责校验配置和依赖组装。它们尚未实现业务执行、HTTP 路由、Agent Loop、数据库访问或 Tool 执行。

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
