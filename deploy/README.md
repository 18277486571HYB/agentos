# 本地依赖编排（仅用于开发）

`docker-compose.local.yml` 提供 PostgreSQL、Redis、RabbitMQ、MinIO，以及供后续基础设施集成使用的确定性 HTTP 模型替身。它**不是**生产部署、AgentOS API、认证服务或真实模型提供商。所有发布端口都绑定到 `127.0.0.1`；不得将这些容器暴露给不受信任的主机或网络。模型替身永远不会接收生产 Prompt，也不会产生计费使用量。这里不提供 `chat-auth` 和外部 Tool Worker。

## 运行

在 Docker Desktop/Compose 可用的仓库根目录执行：

```powershell
.\scripts\local-deps.ps1 -Action Up
.\scripts\local-deps.ps1 -Action Status
.\scripts\local-deps.ps1 -Action Down
# 显式执行破坏性本地数据重置（PostgreSQL、RabbitMQ 和 MinIO 卷）：
.\scripts\local-deps.ps1 -Action Reset
```

首次使用 `Up` 时，会在被 Git 忽略的 `deploy/.env.local` 中生成强随机本地凭据，检查 Compose 配置，等待服务通过健康检查，然后探测 MinIO。必须妥善保管该环境文件；不得提交，也不得在诊断信息中发送。后续启动会复用已有凭据和持久化数据。`Down` 会停止服务但不删除卷。`Reset` 只删除固定的 `agentos-local` Compose 项目命名卷，并**永久删除本地 PostgreSQL、RabbitMQ 和 MinIO 数据**；凭据会保留。Redis 不持久化，在容器重建时会重置。若要创建全新的本地身份，必须在执行 `Reset` 后显式删除 `deploy/.env.local`，再运行 `Up`。

默认主机端口：PostgreSQL `55432`、Redis `56379`、RabbitMQ AMQP `55672`、RabbitMQ UI `15672`、MinIO S3 `59000`、MinIO 控制台 `59001`、模型替身 `58080`。如果端口被占用，请在 `Up` 前于 `deploy/.env.local` 中覆盖对应的 `AGENTOS_LOCAL_*_PORT` 值。Compose 网络内部的服务 DNS 名称为 `postgres:5432`、`redis:6379`、`rabbitmq:5672`、`minio:9000` 和 `model-stub:8080`。这些端点目前不会自动接入 AgentOS 配置。

模型替身响应 `GET /health`，以及带有 `model=agentos-test` 的非流式 `POST /v1/chat/completions`。其输出是确定性的，并且有意省略使用量统计。它会拒绝不支持的路径、模型名、流式请求、过大或无效的 JSON 请求体。它只用于本地传输测试，不是 OpenAI 兼容契约、生产模型提供商、定价或 Token 计费统计的依据。

## 验收与限制

可以运行 `uv run --locked pytest tests/integration/test_local_provider.py`，在不依赖 Docker 的情况下验证本地模型替身。按照当前项目决定，Docker 容器的实际启动、镜像拉取、服务连通性和完整销毁不作为当前验收项；如果后续需要进行容器验收，可在 Docker 可用的机器上执行 `Up`、`Status`，探测 `http://127.0.0.1:58080/health`，使用对应客户端验证 PostgreSQL、Redis、RabbitMQ 和 MinIO 连通性，然后执行 `Down`，并且只对可丢弃数据执行 `Reset`。`docker compose --project-name agentos-local --env-file deploy/.env.local -f deploy/docker-compose.local.yml config --quiet` 可验证变量插值。`docker compose ... ps` 和 `logs` 可用于诊断镜像缺失、端口占用或服务不健康问题。没有可用 Docker daemon 时，不得声称容器拉取、平台兼容性、服务连通性或完整销毁已经验证。

镜像标签只是版本标识，不是摘要锁定；发布基础设施仍需审查并锁定镜像摘要与平台。Redis 当前使用浮动的大版本标签 `redis:7`，应将其视为仅限本地的可复现性缺口。MinIO 是本地 S3 替身，**不是**已批准的商业生产存储依赖；在确定生产选型前，必须单独审查其许可证、维护、安全性和支持能力。不得将此 Compose 文件、其中的凭据或测试模型推广到生产。此子步骤的回滚方式是执行 `Down`（保留数据），或仅对可丢弃的本地数据执行 `Reset`。没有 Schema migration、API、Proto 或 SDK 兼容性影响。
