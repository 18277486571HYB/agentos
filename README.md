# AgentOS

AgentOS 是面向商业化 Agent 产品的 Python Agent 运行时与编排底座。

本仓库依据已批准的 AgentOS 代码架构与商业化方案白皮书建设。目前有意先完成工程骨架，再逐步实现领域能力、模型提供商、工具执行和业务治理能力。

## 当前阶段

- 阶段：**可靠 Worker 与上下文检索收尾**——正式 Application ContextEngine、事件索引 Outbox、固定队列、Lease/Fencing、取消与 Recovery 已接入，正在进行失败路径、真实基础设施和部署兼容性验收
- Python：3.11+
- 包根目录：`src/agentos`
- 进程角色：`agentos-api` 和 `agentos-worker`
- 身份与平台权限：通过 AgentOS 标准认证/授权协议接入外部身份系统（当前默认适配 chat-auth 的 JWT/JWKS）
- 规范 Proto 与生成的 Python SDK：`chat-common`
- API 版本：0.39.0（单一通用 Agent 能力：Session、Task、SSE 事件流、插件与工具、Skill 知识包、OS 基座权限、用量计量、套餐配额、工具执行审批）

### 已完成大步骤

| 步骤 | 内容 |
|------|------|
| 1 | 工程骨架、进程启动和仓库契约检查 |
| 2 | 接入 chat-common、Python SDK 与 chat-auth |
| 3 | 领域模型、状态机、事件与错误契约 |
| 4 | PostgreSQL、事务、事件存储与幂等操作账本 |
| 6（已完成） | Queue、Worker、Lease、Fencing、Outbox Relay、RecoveryScanner |
| 7（已完成） | Model Gateway、ContextEngine、PersistentAgentLoop（完整 Agent Loop）|
| 8（已完成） | Tool 领域模型、MCP 插件传输（Streamable HTTP）、ToolRegistryService |
| 9（已完成） | Plugin/Skill 领域模型、PolicyEngine、QuotaService、UsageLedger、TenantManager、SecretRef |

PolicyEngine 与 QuotaService 自 0.28.0 起真正接入工具执行链（工具不可用/配额耗尽拒绝；`risk_level` 不参与准入判定，准入只看可见范围与用户授权）；`TenantManager` 支持数据导出与永久删除。`CredentialBroker` 目前只有 ENV 后端，Vault/KMS 适配器尚未实现。

产品模型是**一个通用 Agent 能力**：没有 Agent 与 AgentVersion 发布层，会话的全部行为由 `instructions` / `model_config` / `tool_names` / `runtime_policy` 决定，插件负责提供工具能力。（早期规划过 Agent/Version/Publish，已废弃，相关接口与文档已移除。）

## 工程规则

每个 AI 编码子步骤开始前，必须阅读并遵守[项目 Skill](AGENTS.md)。

最重要的规则如下：

- Domain 和 Application 代码不得依赖基础设施框架。
- Python 源码中严禁编写 SQL。
- Proto 只能在 `D:\ChatMov\chat-common` 中维护。
- AgentOS 不再依赖 `chat-platform-grpc-python`：外部插件统一按 MCP 协议（Streamable HTTP）接入。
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

当前运行时依赖 FastAPI、asyncpg、New API HTTP 适配器，以及按部署模式安装的 Elasticsearch 与 RabbitMQ 客户端。外部工具插件统一走 MCP Streamable HTTP，不再依赖通用 gRPC 或自研 capability 协议；`elasticsearch` 和 `aio-pika` 保持为可选依赖。没有启用对应基础设施时，Worker 不能声称已完成真实检索、索引或消息验收。Embedding 服务临时不可用时，Worker 会保留正式任务执行，事件索引继续写入 content-only 文档，查询侧降级为 BM25 关键词检索；Embedding 恢复后，新事件和后续查询可重新使用向量分支。向量维度与 ES mapping 不匹配仍会阻止 Worker 启动，避免写入不可检索的数据。

## 统一启动入口

本地日常启动只执行 `start.py`，不需要分别记忆 API 和 Worker 的模块入口。统一入口会在当前进程下拉起两个子进程，并在 Ctrl+C 时一起回收：

| 进程 | 数量 | 监听端口 | 作用 |
|---|---:|---:|---|
| AgentOS API | 1 | `127.0.0.1:8080` | HTTP API、Session/Task/调试接口 |
| AgentOS Worker | 1 | 无独立监听端口 | 消费 RabbitMQ、执行 Agent Loop、写入事件和索引 |

启动前必须准备以下外部服务。连接地址和本地开发配置统一放在 [`agentos/.env`](.env)；该文件是本机配置，不提交到远程仓库。

| 服务 | 地址 | 本机开发账号/密码 | 用途 |
|---|---|---|---|
| PostgreSQL | `127.0.0.1:5432` | 用户 `postgres`，密码 `postgres`，数据库 `agentos` | 事件事实源、Session/Task 数据 |
| RabbitMQ | `127.0.0.1:5672` | 用户 `guest`，密码 `guest`，vhost `/` | Task 和事件索引消息 |
| Elasticsearch | `http://127.0.0.1:9200` | 本地无认证 | 事件向量/检索派生索引 |
| chat-auth | `http://127.0.0.1:9100` | 由认证中心提供 | JWKS 和平台权限 |
| Redis | `redis://127.0.0.1:56379/0` | 本地无认证 | 设置缓存失效广播（**可选**；Redis 不可用时由 60s TTL 兜底）。本机以 `D:\ChatMov\.runtime\redis\redis-server.exe D:\ChatMov\.runtime\redis-stream-56379\redis.conf` 启动。模型 token 实时增量**不经过 Redis**，见下 |
| New API | `http://127.0.0.1:3000/v1` | 本地可写入 `.env`；同名进程环境变量或 Secret 优先 | Chat Completions、Embedding、可选 Rerank 与上下文压缩 |

文档附件**不落盘、不落库**：文件与任务在同一次 `multipart/form-data` 请求内提交，字节只随执行消息经 Outbox → RabbitMQ 传到 Worker，在本次 Task 执行期间以内存解析器提供，任务结束即释放。提交期单文件校验（大小与扩展名）依据本租户解析后的 Settings（`attachment.max_bytes` / `attachment.allowed_extensions`）；数据库无对应行时回落到**文件层默认值**（`.env` 的 `AGENTOS_ATTACHMENT_MAX_BYTES` / `AGENTOS_ATTACHMENT_ALLOWED_EXTENSIONS` / `AGENTOS_ATTACHMENT_NATIVE_IMAGES_ENABLED`），值域上界始终是代码内 Catalog。由于不做存储，崩溃后被 Recovery 接管的任务不携带文件字节，会在解析前以“附件不可用”失败。存储由业务侧负责，AgentOS 不参与。

**图片附件走原生多模态通道**：`png/jpg/jpeg/gif/webp` 在首轮推理时以 base64 `image_url` 内容块随用户消息一并发送，模型可直接看到像素。若所选模型不接受原生图片（上游返回 4xx），Runner 会去掉图片重试一次，并把「图片已移除、你无法查看该图片」反馈给模型，由模型自行决定继续作答或向用户说明。其余扩展名（docx/pdf/txt/md 等）不进入模型消息，必须由模型调用 `document.read_attachment` 工具读为文本；平台不预判、不声明模型能力，一切交给模型决策。读取默认 `mode=outline`，只返回文档概况、章节目录与开头片段；正文按 `mode=section + heading` 或 `mode=range + offset/max_chars` 二次读取，避免整篇文档一次性塞进上下文。

无论附件是文档还是图片，任务携带的**全量附件清单**（附件 ID、文件名、类型、大小）都会在每一轮推理时注入上下文，见下节。

### 上下文组装与压缩

每一轮推理发给模型的上下文都从 PostgreSQL `agent_events` 事实流派生重建，**事实源永不被裁剪或改写**：接近窗口时，被覆盖的历史以一条 `CONTEXT_COMPACTED` 摘要事件承载，原始事件仍完整保留。上下文只包含「摘要 → 最近窗口 → 当前输入」，**不再自动检索历史**；缺失的历史由模型按需调用内置工具取回：

- `history.search`：按语义检索当前会话历史，ES 侧 BM25 + kNN 混合召回、RRF 融合、重排后按 Chunk 返回；ES 故障时显式报错，不伪装成「没有历史」。
- `history.get_chain`：沿 `event` / `chunk` 链展开命中节点的前后内容；ES 缺节点时由 PostgreSQL 兜底一次。

检索结果标记为临时上下文（`context_policy=ephemeral`）：产生它的当前任务内可见，后续任务的基础上下文与压缩摘要不再重复携带。ES 是检索主路径，PostgreSQL 保存原始事件、Chunk 正文与链关系。

**三层内容会显式拼进上下文**——上下文从事件流派生，但它们不都在事件流里：

- **平台基础提示词**：AgentOS 从独立打包资源 `agentos/prompts/base_agent.txt` 读取，作为第一条 `system` 消息，规定通用 Agent 的工具调用、事实性和安全边界；提示词正文不写死在核心运行时代码里。
- **Session 指令**：`instructions` 作为第二条 `system` 消息放在平台规则之后。它只存在于 Session 配置中，用于租户/会话定制，不能覆盖平台规则。
- **附件清单**：任务携带附件时，每轮的清单作为一条 `system` 消息插在**最后一条用户消息之后**（而不是追加在工具结果后面——那样既非自然时序，也会被部分兼容网关拒收）。清单不落库，字节只活在「消息 → Worker 内存 → 工具调用」链路里，而上下文每轮重建，所以必须每轮注入：只在首轮注入会让模型在第一次工具调用之后丢掉其余附件的 ID。

体积治理遵循一条原则：**没有接近窗口时一个字不改，接近窗口时用语义摘要覆盖历史，摘要不可用就显式失败**。不存在任何首尾投影、中段省略或静默整轮裁剪——那类做法会不可逆地丢掉文档中段、精确数字和工具结论。

窗口与预算是 token 模型，由 Session 显式声明：

| 字段 | 含义 | 缺省 |
|---|---|---|
| `context_window_tokens` | 模型总上下文窗口 | `128000`（`AGENTOS_CONTEXT_WINDOW_TOKENS`） |
| `context_output_reserve_tokens` | 为模型输出预留，不得小于 `max_tokens_per_step` | `8192` |
| `context_safety_margin_tokens` | Provider、tool schema 与估算误差余量 | `4096` |
| `context_compression_trigger_ratio` | 软阈值，历史 token 超过窗口的该比例即压缩 | `0.8` |
| `context_compression_target_ratio` | 摘要目标比例，必须小于触发比例 | `0.5` |
| `context_recent_window` / `context_recent_tokens` | 不参与摘要的最近窗口（轮数 / 可选 token 上限） | `20` / 不限 |

由此得到输入预算 = 窗口 − 输出预留 − 安全余量。没有显式声明窗口时使用环境级配置；不要靠模型名去猜窗口大小，1M 级模型必须由 Session 写明 `context_window_tokens`。这些字段统一由 `parse_runtime_policy()` 解析，Worker、Console 与 Session 创建/更新共用同一套校验，非法类型、未知键、比例越界、窗口装不下输出预留都会在写入时被拒绝。

`runtime_policy` 由调用方提交，所以每个参数都有**商业级上限**，在领域层（`LoopConfig.__post_init__`）强制，任何绕过 API 的写入路径同样受限：`max_steps` ≤ 200、`max_tokens_per_step` ≤ 32000、`tool_timeout_seconds` ≤ 600、`context_window_tokens` ≤ 2,000,000、摘要与检索参数各有上限。没有这层，一个百万步、32 万 tokens/步的配置就能把单租户成本放大到不可控。Session 的 `instructions`（≤ 32000 字符）、`title`（≤ 200 字符）、`tool_names`（≤ 128 个）以及任务列表分页参数（`limit` ≤ 200）同样受限。

组装的顺序是：

1. 从 PostgreSQL 事件事实源读取完整事件，原始事件永不覆盖、删除或截断。
2. 剔除失败任务的中间步骤，保留最近窗口（`context_recent_window` / `context_recent_tokens`）。
3. 中间历史先整体量体积：整段（中间历史 + 最近窗口 + 摘要 + 当前问题）装得进输入预算时**全量原文发送**，检索不参与取舍；装不下才按 BM25 + 向量检索 + RRF 打分挑选，检索下界是最后一条 `CONTEXT_COMPACTED` 的 sequence，避免把已被摘要覆盖的旧原文再召回一遍。检索只是预算不足时的取舍手段，不是常态路径——预算充裕却只发 top-k，等于把没召回的原文静默藏起来。
4. 组装 `Session instructions`（首条 system）→ 最新摘要 → 中间历史 → 最近窗口 → 当前问题。所有被选中的消息**原文发送**。
5. 估算总 token（平台基础提示词 + Session 指令 + 历史 + 当前问题 + 附件清单）超过输入预算时直接抛 `ContextCompressionError(stage="budget")`，不发送超窗请求，也不做有损兜底。

历史超过软阈值时，`compress_context()` 用便宜模型（`AGENTOS_COMPRESSOR_MODEL`，缺省 `codex/deepseek-flash`）生成摘要：输入 = 上一条 compaction 的摘要 + 其后的完整中间历史，因此多次压缩是累积的，早期事实不会逐轮流失。摘要契约要求固定五个 Markdown 二级分节（目标 / 关键事实 / 工具与结果 / 错误与未解决 / 下一步），并携带 `max_tokens` 与 `max_chars` 硬限制；空内容、超长、格式不合格、被输出长度截断（`finish_reason=length`）、Provider 可重试错误都会重试有限次（`context_compression_max_attempts`，缺省 3），耗尽后抛错。压缩成功后追加 `CONTEXT_COMPACTED` 事件并在离开 UoW 前提交，原始事件仍完整保存在事实源中。摘要后若估算体积仍超输入预算，同样显式失败，不会退回到裁剪。

失败任务的中间步骤在切窗口前剔除：它们常是成批的检索/工具结果，对后续对话没有推进作用，却足以把预算吃满。

### 配置分层：bootstrap / Catalog / Settings

AgentOS 的配置分三层，各自职责明确、不可越界：

| 层 | 载体 | 可变性 | 内容 |
|---|---|---|---|
| bootstrap | `agentos/.env` | 部署期 | 数据库/RabbitMQ/ES/Redis 地址、端口、密钥、池大小等「进程起不起来」的配置 |
| Catalog | 代码内 `attachment_catalog.toml` | 随代码发布，运行期只读 | 平台**能处理**哪些附件类型（扩展名 → 处理方式 → MIME），是能力上界 |
| Settings | PostgreSQL + 外部 API | 运行期可变（每租户） | 平台对某租户**允许**什么，值域必须是 Catalog 的收紧子集 |

Settings 是**三层取值**：租户覆盖 → 全局默认（`tenant_id='*'`）→ **文件默认**。文件默认来自 `.env`，是「数据库数据丢失 / 全新环境」时的兜底层：没有这层，默认值只能写死在源码里。相关环境变量：

| 环境变量 | 对应设置键 | 说明 |
|---|---|---|
| `AGENTOS_ATTACHMENT_MAX_BYTES` | `attachment.max_bytes` | 单附件最大字节数，缺省 20 MiB |
| `AGENTOS_ATTACHMENT_ALLOWED_EXTENSIONS` | `attachment.allowed_extensions` | 逗号分隔的允许扩展名；留空表示不限制（回落 Catalog 全集）；越界（不在 Catalog）时启动失败 |
| `AGENTOS_ATTACHMENT_NATIVE_IMAGES_ENABLED` | `attachment.native_images_enabled` | 是否允许图片走原生多模态通道，缺省开启 |
| `AGENTOS_QUOTA_TOKEN_LIMIT_PER_HOUR` | `quota.token_limit_per_hour` | 每租户每小时 token 上限；`0`（缺省）= 不限制 |
| `AGENTOS_QUOTA_TOOL_CALLS_LIMIT_PER_HOUR` | `quota.tool_calls_limit_per_hour` | 每租户每小时工具调用次数上限；`0`（缺省）= 不限制 |
| `AGENTOS_QUOTA_MAX_INFLIGHT_TASKS` | `quota.max_inflight_tasks` | 每租户同时未结束的任务数上限；`0`（缺省）= 不限制 |

关键区分：**「支持某类型」是写代码（改 Catalog 并发布），「对某租户放开/收紧」才是改配置（写 Settings 或改 `.env` 默认）**。Settings 永远只能取 Catalog 的子集，任何试图借配置引入新扩展名的写入都会被拒绝（422），`.env` 越界同理在启动即失败。当前可运行期修改的设置键：

- `attachment.max_bytes`：单附件最大字节数（区间 1 KiB–512 MiB）。
- `attachment.allowed_extensions`：允许的扩展名集合，必须是 Catalog 的非空子集。
- `attachment.native_images_enabled`：是否允许图片走原生多模态通道（关闭后图片只能经工具尝试，工具读不了图片会明确回报模型）。

设置按租户存储，`tenant_id='*'` 为全局默认；解析顺序为 **租户覆盖 → 全局默认 → 文件默认（`.env`）**，全程以 Catalog 为上界。变更经 `PUT /v1/settings/{key}` 写入（`If-Match` 做乐观并发），同事务追加审计记录，随后失效本进程缓存并经 Redis 频道广播其他进程，另有 60s TTL 兜底。API 契约见 [`docs/api/README.md`](docs/api/README.md)。

AgentOS 不负责启动 PostgreSQL、RabbitMQ、Elasticsearch、chat-auth 或 New API；这些是外部服务。只启动 AgentOS API/Worker，不启动 chat-console；New API 按其自身项目的启动方式运行。

SSE 的 `event: delta` 瞬时增量（reasoning / content token）经 **RabbitMQ** topic 交换机 `agentos.stream` 实时中继，**不是事实源**：最终回答始终以 PostgreSQL EventStore 的 `model_response` 为准。增量帧不持久化、不重放，订阅者未就绪时直接丢弃；任务执行与最终结果不受影响。

为什么增量走 RabbitMQ 而不是 Redis：Worker 与 API 是两个进程，token 必须在两者之间中转。RabbitMQ 是任务执行的**硬依赖**（没有它任务根本不会执行），而 Redis 在本项目是可选组件——把增量放在 Redis 上时，Redis 一宕机流式就退化为 15 秒轮询、回答整段一次性出现。放在 RabbitMQ 上，流式只会在「系统整体不可用」时退化。

配置 `AGENTOS_ENABLE_TOKEN_STREAMING=false` 时，SSE 退化为 EventStore 轮询；SSE 接口本身（`agent_event` 事实事件、断线重放）始终可用。

### 模型写出的文件（产物）

内置工具 `document.write_text`（md / txt / json / csv / html）、`document.write_docx` 与 `document.write_pdf` 让模型把生成内容保存为 **Task 产物**，客户端可按任务列出并点击预览或下载。

长文档用 `document.write_start` / `document.write_append` / `document.write_finalize` 分块写入：`start` 返回 `draft_id`，`append` 逐段追加（每段建议 ≤3000 字符），`finalize` 统一按扩展名生成文件。这样单次工具参数与单条事件都不会出现整篇正文，模型也不会因为一次性输出过长而触及输出上限。

- **写入位置由服务端决定**：模型只提交 `display_name` 与内容；租户、Session、Task、Run 由执行器注入的受信任上下文提供，`display_name` 经安全化后仅作展示名，不参与路径拼接。落盘路径为 `root/<tenant_id>/<task_id>/<artifact_id>.<ext>`。
- **开关**：`AGENTOS_ARTIFACT_STORAGE_DIR` 指向本地存储根目录（本地开发为 `agentos/.artifacts`，已在 `.gitignore` 中忽略）。留空则文档写入工具向模型返回「未启用产物写入」，读取接口返回 503。
- **一致性**：先写临时文件并 `os.replace` 原子落盘，再登记 `artifacts` 行为 `ready`；登记失败时删除文件，不留孤儿。`storage_uri`（`file://` 绝对路径）只在服务端内部使用，不返回客户端。
- **读取**：`GET /v1/sessions/{id}/tasks/{id}/artifacts` 列出，`GET /v1/sessions/{id}/artifacts/{id}/content` 取字节（`download=true` 切为附件下载）。归属校验由服务端完成，跨租户/跨会话一律 404。

接口契约见 [`docs/api/README.md`](docs/api/README.md)。

### 用量与计费上报

基座**只上报用掉了多少钱，不定价、不记账**（价格、套餐定价、余额与账期都是业务侧的事）。它另外承担**执行侧的准入**：按租户配置的上限拒绝超额请求（见下文「套餐配额」），但拦截不等于计费，基座里没有价格表。对**每次模型调用**，基座通过 SSE 的 `usage_recorded` 事件向客户端（如 console）下发：

1. **token 计数**：推理返回时立即下发（`cost_status: "pending"`）。
2. **权威费用**：由 Worker 的 `CostReconciler` 异步回查 New API 计费日志补齐（`cost_status: "final"`），单位为微美元。费用取自 New API 日志行 `quota`（已含分组折扣），按 `micro_usd = round(quota / quota_per_unit × 1_000_000)` 换算。

设计要点：模型调用路径**绝不因费用回查而增加延迟**；候选来自 `usage_records` 中「已结算 token、尚未写费用终态」的行（**DB 即队列**，无需额外表）；回查依赖 New API 的 `X-Oneapi-Request-Id` 响应头，与日志行 `request_id` 同值。查不到费用或未配置 PAT 时只下发 token，费用保持未知而**不伪造**。用量记录以 `(tenant_id, correlation_id, category)` 唯一约束保证幂等——任务重试/恢复不会重复计数。

**失败收敛**：超过对账窗口（缺省 30 分钟）仍未取到权威费用的调用，会被写入一条 `llm_cost_unresolved` 终态标记并补发 `cost_status="unresolved"` 事件——费用显式「未知」，账本收敛，业务侧可按 category 精确区分「已计费 / 费用未知」，不存在永久 pending。

### 用量查询接口：业务侧计费的数据源

基座只做**计量**，不做**定价**：模型费用直接透传 New API 的权威结算，工具只给次数。业务侧拿这两份事实自行决定怎么收费、出账和扣余额——AgentOS 里没有价格表、套餐、余额或账期。

| 端点 | 内容 |
|---|---|
| `GET /v1/usage/summary` | 窗口内 token 合计、New API 权威费用（微美元）、按模型明细，以及按工具次数明细 |
| `GET /v1/usage/records` | 窗口内用量明细分页（时间倒序），可按 `category` / `tool_name` 过滤，响应含 `total` |
| `GET /v1/usage/quota` | 当前租户的配额上限、已用量与剩余量（token / 工具调用 / 在途任务） |
| `GET /v1/admin/usage-summary` | 同一口径的管理面版本（平台管理员 + `X-AgentOS-Tenant`），可再按 `session_id` 收窄 |
| `GET /v1/admin/events` | 每条事件附带 `task_status`（所属请求成功/失败）、`usage`（token、New API 费用）与 `tool`（调用参数、返回内容、错误、operation_id） |

口径：

- **模型**：费用只累加已由成本对账确认的 `llm_cost` 行；`unresolved_cost_records` > 0 表示窗口内仍有调用未取到费用，金额可能偏低，接口不会把未知费用当作 0。
- **工具**：每次执行（尝试）写入一条 `tool_call` 记录，`attempts` 是尝试次数，`logical_calls` 是按模型给出的 `tool_call.id` 去重后的逻辑调用次数，另按 `success` / `failed` / `unknown` 拆分。重试或 Recovery 会让 `attempts` 大于 `logical_calls`，**业务侧自行选择按哪个口径计费**，基座不做选择也不记金额。
- 记录 append-only；`tool:<operation_id>` 作为幂等键，任务重试不会把同一次执行重复计入。

`since` 缺省为最近 24 小时，`until` 缺省为当前时间；租户一律取自已认证 Principal，不接受查询参数指定租户。

相关环境变量：

| 环境变量 | 说明 |
|---|---|
| `AGENTOS_NEW_API_PAT` | 回查单请求费用的 New API Personal Access Token（`nap_` 前缀）。**留空则关闭成本对账**，只下发 token |
| `AGENTOS_NEW_API_QUOTA_PER_UNIT` | quota→USD 换算比例，对应 New API 的 `QuotaPerUnit`，缺省 `500000`（即 500000 quota = $1） |
| `AGENTOS_COST_RECONCILIATION_INTERVAL_SECONDS` | 成本对账轮询间隔（秒），缺省 `5` |
| `AGENTOS_COST_RECONCILIATION_WINDOW_SECONDS` | 对账窗口（秒），缺省 `1800`；窗口外仍无费用的调用标记为费用未知（`llm_cost_unresolved` 终态） |

为什么需要 PAT：经典 `sk-` key 是**token 级**凭据，访问用户级日志 `GET /api/log/self` 会返回 401；只有 PAT（或后台登录会话）才能按 `request_id` 回查权威费用。PAT 需在 New API 后台创建，scope 至少包含 `usage:read`。

### 套餐配额：执行侧闭环

套餐能力落在三个租户设置键上，`0` 表示不限制（见上文「平台设置」）：

| 设置键 | 口径 | 超限表现 |
|---|---|---|
| `quota.token_limit_per_hour` | 近 1 小时 `usage_records` 的 token 合计 | 提交新任务返回 429 |
| `quota.tool_calls_limit_per_hour` | 近 1 小时工具调用次数 | 提交新任务返回 429；执行中的工具调用被 `PolicyEngine` 拒绝 |
| `quota.max_inflight_tasks` | `tasks` 表中未结束的任务数（`pending` / `running` / `waiting` / `paused`） | 提交新任务返回 429 |

闭环由四步组成，缺一不可：

1. **配置**：平台管理员用 `PUT /v1/settings/{key}` 按租户设置上限（`If-Match` 乐观并发 + 审计）。
2. **执行**：`POST /v1/sessions/{id}/tasks` 在入队前检查，超限直接 429 + `Retry-After`；工具调用另在 `AuthorizedToolExecutor` 内逐次校验。
3. **观测**：`GET /v1/usage/quota` 返回已用 / 上限 / 剩余与触发原因，运营和业务侧据此判断是否是套餐问题。
4. **调整**：修改设置后本进程配额缓存立即失效，新上限在下一个请求生效。

刻意没有做成进程内信号量：`quota.max_inflight_tasks` 数的是数据库里的未结束任务，多副本部署下各进程看到同一份事实。token / 工具调用用量有 60 秒缓存，属于**软上限**（窗口内可略微超出）；需要严格硬上限时应由业务侧做数据库原子预留或由外部网关限流。

### 可观测性：/metrics

API 进程暴露 `GET /metrics`（Prometheus 文本格式，无需认证——部署时必须由网络层限制来源，仅内网采集器可达）。实现为零依赖（stdlib 手写 exposition 格式，未引入 prometheus_client）。

两段指标：

| 段 | 指标 | 类型 | 说明 |
|---|---|---|---|
| 运行时 | `agentos_http_requests_total{method,path,status}` | counter | HTTP 请求计数；path 用路由模板防基数爆炸 |
| 运行时 | `agentos_http_request_duration_seconds{method,path}` | histogram | 请求延迟（桶 5ms–10s） |
| 运行时 | `agentos_http_requests_in_flight` | gauge | 处理中请求数 |
| 业务投影 | `agentos_outbox_pending` / `agentos_outbox_failed` | gauge | Outbox 待投递 / DB DLQ 积压 |
| 业务投影 | `agentos_tasks_by_status{status}` | gauge | Task 状态分布 |
| 业务投影 | `agentos_cost_pending_reconciliation` | gauge | 已结算 token、尚无费用终态的调用数（持续增长说明回查异常） |
| 业务投影 | `agentos_cost_unresolved_total` | counter | 对账窗口外放弃补费的累计数 |
| 业务投影 | `agentos_tokens_24h{input,output}` / `agentos_cost_micro_usd_24h` | gauge | 近 24h token 用量与权威费用合计 |

业务段在每次抓取时经控制通道（`AGENTOS_CONTROL_DATABASE_URL`，回落主池）实时查询 PostgreSQL；查询失败时仅丢弃业务段（日志告警），不影响运行时段，Prometheus 侧用 `absent()` 告警。告警建议起点：`outbox_pending > 0 持续 10 分钟`、`cost_pending_reconciliation > 50`、`5xx 比例 > 1%`。

### 入口限流（每租户）

按**已验证租户**（JWT 中的 `principal.tenant_id`）做令牌桶限流，防止单租户打满全局。超限返回 `429` + `Retry-After` + 统一 `ErrorResponse`（code=`RATE_LIMITED`）。未验证的请求在限流前就被 401 拒绝——限流键只取认证后的租户，伪造租户头无法绕过。

| 环境变量 | 说明 |
|---|---|
| `AGENTOS_RATE_LIMIT_PER_MINUTE` | 每租户每分钟最大请求数；**0（缺省）= 关闭限流** |
| `AGENTOS_RATE_LIMIT_BURST` | 突发额度（桶容量）；缺省等于 per_minute |

语义：进程内令牌桶——桶空后按速率回填，`Retry-After` 为预计等待秒数。**单进程语义**：多副本部署时每个副本各自限流（实际总额度 ≈ 配置 × 副本数）；需要全局精确配额时替换为 Redis 实现（接口不变）。公开路径（`/health`、`/metrics`）不限流。

### AgentOS 认证与授权协议

AgentOS 不绑定 chat-auth 或任何具体业务平台。外部系统只负责提供可验证凭证，并将身份映射为 AgentOS 标准 Principal；AgentOS 负责最终租户作用域、资源授权、工具授权和 RLS 隔离。当前默认实现是 JWT/JWKS，后续可通过同一 `CredentialVerifier` 适配 introspection 或其他身份系统。

统一安全链路：

```text
CredentialVerifier → Principal → TenantScopeResolver
                   → AuthorizationService
                   → RequestSecurityContext
                   → REST / MCP / 工具执行器
```

- `Principal.tenant_id` 只是凭证声明的默认租户，不等于管理员请求最终选择的租户。
- `X-AgentOS-Tenant` 只声明目标租户，不提供授权；跨租户访问必须通过 AgentOS 授权策略。
- MCP 工具参数不能指定租户，查询只使用已授权 `RequestSecurityContext`。
- 外部角色必须映射为 AgentOS scopes 或授权注册信息；AgentOS 不直接理解外部角色名。
- `os_tool_grants` 是 AgentOS 自己的工具授权边界，不由外部认证系统替代。

完整接入字段、租户作用域和外部适配要求见 [`docs/contracts/chat-common.md`](docs/contracts/chat-common.md)。



同一个问题常常是「模型说系统炸了，但人看不到模型看到了什么」。基座因此把自身的可观测性数据做成**只读工具**，有两条入口，查询与格式化实现完全共用（`application/observability_service.py`），回答口径一致：

| 入口 | 使用方 | 认证 | 租户来源 |
|---|---|---|---|
| 内置插件 `com.chatmov.builtin.ops` | Console 调试会话里的模型 | 会话本身已认证 | 工具调用上下文（模型无法伪造） |
| MCP `/v1/mcp`（Streamable HTTP）· 平台模式 | 外部 Agent / MCP 客户端 | `Authorization: Bearer` + 平台管理员 | `X-AgentOS-Tenant` 请求头 |
| MCP `/v1/mcp`（Streamable HTTP）· 租户自助模式 | 租户自己的运维机器 | `Authorization: Bearer` + `agentos.observability.read` | 令牌里的 `tenant_id` |

七个工具：`ops.list_sessions`、`ops.list_tasks`、`ops.list_failed_tasks`、`ops.list_runs`、`ops.list_events`、`ops.get_event`、`ops.get_usage_summary`。全部只读，单次调用独立开事务、不提交；分页 `limit` 夹在 1–50，`offset` ≥ 0，时间参数支持 `30m` / `2h` / `7d` 或 ISO 8601。列表默认只返回 ID、类型/状态、时间与 `payload_chars`（或错误原因），不渲染 payload 正文与输入/输出预览——排障只需先判断「哪一条值得看」；需要正文时按 `event_id` 调 `ops.get_event`，或显式传 `include_payload` / `include_preview=true`。

`ops.get_usage_summary` 直接聚合 `usage_records`，不必翻 `usage_recorded` 事件自己求和：返回输入/输出 token、工具调用次数、已确认费用（微美元）与按费用倒序的模型明细（`model_limit` 默认 10、上限 20，`since` 默认最近 24 小时）。**费用只累加已由成本对账确认的 `llm_cost` 行**；尚未取到权威费用的调用计入 `unresolved_cost_records`，返回文本会显式提示「金额可能偏低」，不会把未知费用当作 0 蒙混过去。

#### MCP 的两种租户模式

平台管理员令牌必须带 `X-AgentOS-Tenant` 才能指定查看哪个租户；租户自助模式则相反——令牌持有 `agentos.observability.read` 时，租户取自令牌自身的 `tenant_id`，**带上租户头一律 403**（而不是静默忽略），避免运维误以为头生效而读错数据。其余身份（既非平台管理员、也无该 scope）一律 403。

`agentos.observability.read` 由 chat-auth 在签发机器凭证时通过 scope 授予，配合 `is_machine=true` 声明区分机器与用户身份。

MCP 端点使用**无状态模式**（每个请求独立握手，不保存会话），进程重启或扩容不会让客户端因 session 失效中断；`/v1/mcp` 与 `/v1/mcp/` 都注册为精确路径（`Mount` 会对无尾斜杠请求返回 307，多数 MCP 客户端不跟随）。

MCP 需要可选依赖，未安装时组装层只记一条 INFO 并跳过注册，其余接口行为不变：

```bash
D:/ChatMov/agentos/.venv/Scripts/python.exe -m pip install -e ".[mcp]"
```

示例客户端调用（平台管理员令牌 + 目标租户头）：

```json
POST /v1/mcp
Authorization: Bearer <platform-admin-token>
X-AgentOS-Tenant: chatmov-primary
Content-Type: application/json
Accept: application/json, text/event-stream
```

租户自助模式下省略 `X-AgentOS-Tenant`，租户由令牌决定：

```json
POST /v1/mcp
Authorization: Bearer <tenant-machine-token-with-agentos.observability.read>
Content-Type: application/json
Accept: application/json, text/event-stream
```

认证失败边界：缺 Bearer → 401 `UNAUTHENTICATED`；既非平台管理员也无 `agentos.observability.read` → 403 `FORBIDDEN`；平台管理员缺租户头 → 400 `VALIDATION_ERROR`；租户自助模式带租户头 → 403 `FORBIDDEN`；未知工具名返回可读提示且不触达数据库。

#### 签发方轮换密钥后的自愈

JWKS 默认缓存 5 分钟。签发方（chat-auth）换了签名密钥而资源服务器还握着旧公钥时，令牌的 `kid` 在本地缓存里找不到——`JwtVerifier` 会检测到这类「未知 kid」并**强制重取一次 JWKS 再验**，而不是让所有合法请求在缓存 TTL 内持续 401。JWKS 端点不可达仍按 fail-closed 拒绝。

### 工具清单与上下线

工具注册表里的工具分两类，由 `origin` 标识：

| `origin` | 来源 | 行归属 | 上下线落点 |
|---|---|---|---|
| `builtin` | 随代码发布的 26 个内置工具，bootstrap 幂等同步 | `__platform__`，所有租户共享同一行 | 租户级覆盖表 `tool_tenant_overrides` |
| `external` | 租户上传插件里声明的工具 | 租户自己 | 工具行本身的 `status` |

`GET /v1/tools` 列出本租户可见的工具，支持 `origin` / `status` 过滤、`q` 关键字搜索（匹配名称、展示名与描述，通配符按字面转义）与 `limit`/`offset` 分页；`total` 是应用全部过滤条件后的总条数。`POST /v1/tools/{id}/disable` 下线，`POST /v1/tools/{id}/enable` 重新上线。**下线是可逆的运维动作，不是删除**：历史事件与会话配置都保持原样，重新上线即恢复。下线只影响「之后能否被调用」——已开始的 Run 用的是本轮推理开始时加载的工具 schema，下一轮才反映新状态。

### OS 基座权限：谁能用哪个内部工具

这是 AgentOS 自己的权限管理，**与 chat-auth 的业务授权无关**：chat-auth 决定「这个人能不能进业务系统」，这里决定「这个人发起的会话能不能调用某个插件」。内部排障、日志类工具对普通用户开放显然不行，但又不能把它从注册表里删掉——它还需要为运维和特定用户服务。所以权限落在「用户 × 工具」这一对上。

判定只有一处实现（`grant_authorized_names.sql`），所有入口共用同一口径，默认拒绝：

```
可用(tool, user) = ① status='active'
                 ∧ ② 未被本租户下线（tool_tenant_overrides）
                 ∧ ( ③ visibility='public' ∨ ④ 存在 (tenant_id, user_id, tool_name) 授权行 )
```

两个关键设计：

- **授权键是工具名而不是工具 id。** 内置工具重同步或插件升级会换 id，按名授权不会因此失效。
- **三道闸门，语义不同。**
  - 闸门 1（会话创建 / 更新配置）：配置里的 `tool_names` 必须是可用集合的子集，**超出即整体拒绝**并列出未授权的工具名，不静默裁剪——用户需要知道是哪个工具没开通。
  - 闸门 2（运行时每轮加载）：按当时授权状态**重新过滤**，被撤销的工具从下一轮起不再注入模型。这里只过滤不报错：撤销一个工具不应该让进行中的任务失败。
  - 闸门 3（工具真正执行前）：`AuthorizedToolExecutor` 在执行边界独立复核——工具必须仍在会话 `tool_names` 内且仍获授权，否则该次调用记 FAILED、不产生外部副作用。「模型没看到」不等于「不能执行」：模型幻觉、提示注入、Recovery 重放的历史 `tool_call` 都可能指名一个本轮未注入的工具。

可见范围（`visibility`）改的是工具行本身：

| 值 | 含义 |
|---|---|
| `public` | 对全体租户用户开放（内置工具的缺省值） |
| `internal` | 默认不可用，需要 `os_tool_grants` 中存在该用户的授权行 |

内置工具在注册表里只有 `__platform__` 一行，改动对全部租户生效；租户自己插件里的工具只影响该租户。`tool_upsert.sql` 的冲突分支刻意不更新 `visibility`，否则每次启动引导都会把管理员设过的 `internal` 冲回 `public`。

管理端点在 `/v1/os` 下，仅平台管理员可访问，且必须携带 `X-AgentOS-Tenant`（授权行按租户隔离，没有目标租户的写入没有意义）：

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/v1/os/tool-grants` | 列出授权行，可按 `user_id` / `tool_name` 收窄 |
| `POST` | `/v1/os/tool-grants` | 授予；重复授予只刷新操作人与原因（幂等） |
| `DELETE` | `/v1/os/tool-grants?user_id=&tool_name=` | 撤销；本来就没有时返回 `revoked: false` 而不是报错 |
| `PUT` | `/v1/os/tools/{tool_name}/visibility` | 调整 `public` / `internal` |

每次变更写 `os_tool_grant_audit`，操作人取令牌里的 `user_id`。

**迁移注意**：权限表在租户库里，分库部署时必须用 `python scripts/migrate.py upgrade --all-tenants` 逐个租户库应用 `0013`；只升级主库会让租户请求报 `column "visibility" does not exist`。

### 工具准入只看两件事：可见范围 + 用户授权

工具能不能被调用，只有一条判据（`grant_authorized_names.sql`）：

```
可用 = ACTIVE ∧ 未被本租户下线 ∧ ( visibility='public' ∨ 存在该用户的授权行 )
```

- **`public` 工具**：租户内所有用户都可调用，无需授权。
- **`internal` 工具**：默认拒绝，必须为具体用户开通（`os_tool_grants`）。

`risk_level`（low / medium / high / critical）**不参与准入判定**，只用于界面展示与后续可能接入的交互式确认。这是刻意的：用一个可被插件自报的字段当安全边界没有意义，真正的边界是「谁被授权用哪个工具」。

执行链上有两道独立校验（见上方三道闸门）：注入前过滤决定模型看不看得见，执行前复核决定能不能真的执行。二者共用同一条 SQL，不会漂移。

**人工审批数据结构**：`approvals` 表、`Approval` 领域模型与 `GET/POST /v1/approvals` 接口已经就绪，但**当前没有生产者**——拦截流程尚未接入（它属于「与用户交互式确认」这一层，未来接入时复用这套结构）。因此现在查询审批列表恒为空，不要把它当作已生效的准入机制。

### 租户状态、导出与永久删除

`POST /v1/tenants/{id}/suspend` 之前只改状态不拦请求；现在业务接口（会话、任务、运行、产物、设置、审批）在入口校验租户状态，`suspended` / `deleted` 一律 403。平台管理接口不校验——否则暂停就成了单向操作，无法恢复。

注册表里没有该租户行时按可用处理：单库部署与历史库可能根本没有 `tenants` 行，没有行就没有「被暂停」的事实。状态变更后本进程立即生效，多副本下其它进程最多 30 秒 TTL 窗口。

| 动作 | 端点 | 语义 |
|---|---|---|
| 软删除 | `DELETE /v1/tenants/{id}` | 状态改 `deleted`，数据全部保留 |
| 导出 | `GET /v1/tenants/{id}/export` | 只读，返回会话/任务/产物/审批/授权/设置/事件快照；事件受上限约束并标注 `events_truncated` |
| 永久删除 | `DELETE /v1/tenants/{id}/purge?confirm=<slug>` | **不可恢复**：删租户库 + 删注册行。必须先软删除且 `confirm` 等于 slug |

永久删除刻意做成两步：一次误调用不该丢掉整个租户的数据。未配置分库模板时 `database_dropped=false`——注册行删了但库还在，运维需自行清理。

### 插件与工具的父子关系

插件是安装包，工具是单个能力：一个插件声明 N 个工具，装机后这些工具进入 `tool_registry`。归属关系存于 `plugins.tools`（工具名数组），`GET /v1/tools?plugin=<manifest_name>` 据此只返回该插件声明的工具。

界面不把两层平铺成两个入口。「AgentOS 插件」页负责上传/安装/卸载包，并把「工具数」做成下钻链接；点进去是该插件的工具清单，可对其中**单个工具**做租户级下线。这样「插件包含哪些工具」由界面表达，而不是让人在两个列表间自己对照。

内置插件的声明必须与代码同步，否则下钻会漏工具：`_ensure_tools_registered` 只补注册表，`_ensure_plugin_tools_declared` 补的是 `plugins.tools` 声明（并重算 `manifest_hash`）。同时 `plugin_upsert.sql` 的冲突分支会更新 `tools`/`manifest_hash`——早先只更新状态与 metadata，声明变化写不进去。分库部署下，API 进程启动时会逐租户库执行同一套幂等引导；worker 启动时也会扫一遍，两条路径互不依赖。

控制台（chat-console）以平台管理员身份管理各租户的工具：携带 `X-AgentOS-Tenant: <slug>` 即可把整组 `/v1/tools` 端点的作用域切到该租户，普通租户携带该头返回 403。

插件管理端点（`POST /v1/plugins` 及安装/卸载/列表）与工具管理同属运维动作，同样只对平台管理员开放。它有一个**与其它管理端点相反的缺省**：不带 `X-AgentOS-Tenant` 时作用域是平台哨兵 `__platform__`（插件默认是平台级安装包，内置插件也归属这里），而不是令牌自带租户；带上该头才切到租户自有插件。0.17.x 之前这组端点没有认证，任何能连通 API 端口的请求都能上传或卸载平台插件——现在无令牌 401、普通租户 403。

#### 上传插件包：直接拖一个 zip

不需要手填 manifest，也不需要手写工具数组。`POST /v1/plugins/package` 接收一个 zip 包，解析 → 入库 → 默认直接安装；`/package/preview` 只解析不入库，供界面在上传前给用户确认清单与工具。控制台的「AgentOS 插件」页就是这两步：拖入 zip → 显示解析结果 → 「上传并安装」。

```
my-plugin.zip
├── plugin.json          # 或 manifest.json；取包内最浅的一层
└── tools/
    ├── echo.json        # 可选，也可把工具内联在清单的 tools 字段
    └── ping.json
```

清单至少要 `name`、`display_name`、`version`、`entry_endpoint`；`description`、`required_scopes`、`tools` 可选。`tools/*.json` 里可放单个工具或工具数组，工具名取 `name`/`tool_name`/`toolName`，同名时清单内联优先；非 `.json` 文件忽略并在预览的 `ignored_files` 里列出。上限是整包 5 MB、256 个条目、单条目 1 MB，符号链接与 `..` 穿越一律拒绝。

**包只承载声明**：解析全程在内存中完成，不落盘、不执行包内任何代码。工具真正的执行位置由清单的 `entry_endpoint` 决定（`inprocess://` 走进程内实现，`http(s)://` 走外部 MCP Streamable HTTP 服务端），和 Codex / Claude Code 的「插件包 = 声明 + 引用」是同一模型。

#### 上传即治理：端点、声明与审核

`entry_endpoint` 是唯一由上传方指定、却会让 Worker 主动发起连接的字段。没有约束时，一个 `https://127.0.0.1:6379` 或云元数据地址就能让基座去打内网服务（SSRF / 横向移动）。上传与安装现在统一过一组规则：

- **scheme 白名单**：只接受 `inprocess://`、`http://`、`https://`（外部插件必须是 MCP Streamable HTTP）。
- **`inprocess://` 仅限平台租户**：内置工具由代码发布；外部插件声明它等于借道基座能力。
- **禁止本机/私网端点**：回环、私网、链路本地（含元数据地址）、保留、组播、未指定地址与 `localhost` 系列主机名一律拒绝。
- **声明上限**：工具 ≤ 64、工具名 ≤ 128 字符、描述 ≤ 2000 字符、单个 `input_schema` ≤ 32 KiB、`required_scopes` ≤ 64 项；重名工具拒绝。
- **清单完整性**：上传时记录 `manifest_hash`，安装前重算比对；被手工改过的声明拒绝安装（409）。

外部 MCP 插件的工具清单**不取 manifest**：安装时连服务端 `tools/list` 拉取真实的 name / description / inputSchema 写入 `tool_registry`，manifest 里可以完全不声明工具。服务端不可达或返回空清单时安装失败，不会留下「插件已装但工具不存在」的状态；发现结果同时记录在 `plugin.metadata.discovered_tools`，卸载时据此下线工具。

| 环境变量 | 说明 |
|---|---|
| `AGENTOS_PLUGIN_ENDPOINT_ALLOWLIST` | 逗号分隔的主机白名单，允许绕过「禁止私网」规则。支持精确主机、`*.example.com`（仅子域）与 `*`；缺省为空，即不允许任何内网端点 |
| `AGENTOS_PLUGIN_REQUIRE_REVIEW` | `true` 时上传只写 `pending_review`，必须由管理员 `POST /v1/plugins/{id}/approve` 后才能安装（四眼原则）。上传者写入 `signed_by` 与 `uploaded_by`，审批人记入服务日志 |

**内置插件的判定**是「`tenant_id == __platform__` 且清单名以 `com.chatmov.builtin.` 开头」，`PluginResponse.builtin` 直接返回该结果。早期规则只看平台租户，导致管理员通过 zip 上传的第三方插件也被标成「内置」而无法卸载；0.20.0 起按前缀收敛，上传的插件可以正常安装、卸载。

**分库部署下插件会复制到每个租户库**：插件与工具的可见性查询只在单库内成立（`tenant_id IN (当前租户, '__platform__')`），控制库里的行租户库读不到，模型也就看不到这些工具。因此平台作用域的上传 / 安装 / 卸载在控制库提交后，会把该插件与工具幂等复制进每个租户库（行 id 不变，`ON CONFLICT` 可重复重放），新建租户库时也会立即同步；随代码发布的内置插件不走这条路径，仍由启动引导维护。单库部署是空操作。

#### 让模型自己回答「装了哪些插件」

管理面同时有只读子集，作为内置插件 `com.chatmov.builtin.admin` 暴露给会话里的模型：

| 工具 | 回答的问题 |
|---|---|
| `admin.list_plugins` | 当前租户可见哪些插件、各自版本/状态/工具数 |
| `admin.list_tools` | 某插件包含哪些工具、某工具当前是否 `active` |

**只读**：不提供上传、安装、卸载、上下线。写操作需要管理员身份，开放给模型等于给它一条改平台配置的通道——排障时想让模型「顺手装个插件」不是合理需求，而误改的影响是平台级的。

租户取自执行器注入的 `ToolInvocationContext.tenant_id`，模型**无法通过参数指定**其它租户；查询前显式进入 `tenant_scope`，分库部署才路由到正确的租户库。查询复用 `PluginService` / `ToolRegistryService`，与 HTTP 管理接口同一套过滤口径，避免 agent 与界面看到不同答案。插件列表因仓库没有分页接口而取全量后内存切片（插件量级是个位数到几十），工具列表走真实分页并在尾注给出下一页 `offset`；非法枚举值视为未传，不让整次查询失败。

注意：**装了插件不等于模型可见**。工具能否被调用取决于会话 `tool_names` 是否显式选中它，`admin.list_*` 只回答注册表里有什么、状态如何，不改变可见性。

内置工具的共享行带来一个必须显式处理的问题：如果租户下线时直接改 `__platform__` 那一行，单库部署下所有租户会一起失去该工具，启用 RLS 后租户更是无权写平台行。因此租户的下线决定落在独立的覆盖表里（迁移 `0012_tool_tenant_overrides`，同样启用 RLS 只允许本租户行），命中即视为已下线、删行即恢复：

- 一个租户下线内置工具，其它租户照常可见可用；
- 列表与 `status` 过滤返回的都是**叠加覆盖后的有效状态**，`owner_tenant_id` 仍显示真实归属 `__platform__`；
- 平台若把某内置工具的行状态置为 `disabled`（全局下线），租户不能通过上线接口单方面恢复，返回 409。

### 启动 AgentOS

```powershell
cd D:\ChatMov\agentos
uv run python start.py
```

启动前只检查依赖、不拉起进程：

```powershell
uv run python start.py --check
```

排查单个角色时可临时使用：

```powershell
uv run python start.py --api-only
uv run python start.py --worker-only
```

`--api-only` 和 `--worker-only` 是故障排查选项，日常联调仍使用不带参数的 `start.py`。只有确认依赖已经由其他方式提供时，才使用 `--skip-dependency-check`。

### 依赖启动顺序

1. 启动本机 PostgreSQL、RabbitMQ、Elasticsearch、chat-auth 和已配置好的 New API。
2. 确认 New API `http://127.0.0.1:3000/v1` 可访问，并通过进程环境变量注入 `AGENTOS_NEW_API_API_KEY`。
3. 启动 AgentOS：`uv run python start.py`。

AgentOS 内部的 API/Worker 模块入口仍保留用于测试和底层排障，但不再作为项目日常启动说明。

## 本地 Console 上下文调试

Console 只允许在 `AGENTOS_ENVIRONMENT=local` 或 `test` 下运行，且要求显式提供租户和 Session UUID。它复用正式的 TaskApplicationService、PostgreSQL EventStore、Elasticsearch 检索和 Application ContextEngine，不绕过 Outbox/Worker 执行链路，也不会在 `context` 检查中写入事件或触发压缩。

先确保已配置 `AGENTOS_DATABASE_URL`、Elasticsearch、New API 的 `AGENTOS_NEW_API_API_KEY`，以及需要使用的 Embedding/Rerank/压缩模型名称，再执行：

```powershell
$env:AGENTOS_ENVIRONMENT = "local"
uv run agentos-console context --tenant-id <tenant-id> --session-id <session-uuid> --query "要检查的历史问题"
uv run agentos-console ask --tenant-id <tenant-id> --session-id <session-uuid> "新的问题" --show-context
```

默认输出为便于终端阅读的消息列表；需要脚本处理时可追加 `--output json`。`ask` 默认只提交正式 Task；追加 `--wait-seconds 30` 可在有限时间内查询终态。`--top-k`、`--recent-turns` 和 `--context-window-tokens` 仅用于本次调试覆盖上下文参数，不会修改 Session 配置。Console 输出可能包含明确请求查看的上下文内容，不应在生产环境使用或将输出写入共享日志。

## 数据库初始化与升级

表结构维护走**版本化迁移**（`migrations/versions/NNNN_name.sql`），由 `scripts/migrate.py` 管理；`scripts/schema.sql` 保留为「全新空库冷启动」脚本（含全部表 + RLS 策略 + 版本表），可重复执行。

| 命令 | 作用 |
|---|---|
| `uv run python scripts/migrate.py status` | 查看已应用/待应用版本 |
| `uv run python scripts/migrate.py upgrade` | 应用全部待应用迁移（每迁移独立事务） |
| `uv run python scripts/migrate.py baseline` | 补记基线（不执行 DDL）；默认 `latest` = 全部已知版本 |

迁移文件是纯 SQL（可 `\i` 引用 `src/agentos/infrastructure/postgres/sql/` 共享文件）；Alembic 曾被评估后移除（无 ORM、SQL 集中管理的项目规则下引入 SQLAlchemy 元数据得不偿失），本脚本提供同等能力。新库初始化：

```powershell
# Compose 本地 PostgreSQL：用户和数据库均为 agentos，主机端口默认为 55432
psql -U agentos -h 127.0.0.1 -p 55432 -d agentos -f scripts/schema.sql
```

已有历史数据库升级前必须备份。`schema.sql` 建的新库只建表、不写版本行，建完后执行 `python scripts/migrate.py baseline`（默认 `latest`，把全部已知版本记为已应用），之后 `upgrade` 只会应用新迁移。存量库首次接入版本化迁移时，按实际已执行的迁移手动指定 `--version`。历史 0002 Schema 遗留的 `sessions.agent_id` / `sessions.agent_version_id` 两列会被保留但改为可空（它们不属于当前产品模型，只为兼容旧库），不要直接删除历史数据或表。若旧库存在重复 `(session_id, sequence)` 或重复 Outbox 幂等键，必须先人工清理，不能绕过唯一约束。

如果本地没有 `psql` 命令行，可以在 pgAdmin 或 DBeaver 中执行同一脚本。当前没有经过真实数据库连接验收时，只能报告单元测试通过，不能报告 Schema 升级或并发写入已验收。

### 行级安全（RLS）多租户隔离

15 张含 `tenant_id` 的业务表全部启用 RLS，策略 **fail-closed**：`app.tenant_id` 未设置的连接查不到任何行。租户上下文由应用层注入：

- **API 请求**：认证依赖（`get_principal`）验证 JWT 后把 `principal.tenant_id` 绑定到请求协程（contextvar），该请求内所有事务自动 `SET LOCAL app.tenant_id`。
- **Worker 消息**：TaskHandler / EventIndexHandler / CostReconciler 按消息携带的租户包裹处理过程。
- **平台共享数据**：`tool_registry` / `plugins` / `skills` 的 `__platform__` 行对所有租户只读可见；`agent_settings` 的全局默认行（`tenant_id='*'`）同样只读可见，写入仍限本租户。
- **跨租户控制通道**：Outbox 领取、Lease 管理、Recovery 扫描、成本对账扫描是设计上的全局操作，走 `AGENTOS_CONTROL_DATABASE_URL` 指向的 BYPASSRLS 角色；**生产环境必须配置**，本地/测试（单超级用户 DSN）可省略并回落主连接（超级用户天然不受 RLS 约束）。

| 环境变量 | 说明 |
|---|---|
| `AGENTOS_DATABASE_URL` | 应用通道：受 RLS 约束的非超级用户角色 |
| `AGENTOS_CONTROL_DATABASE_URL` | 控制通道：BYPASSRLS 角色（Outbox/Lease/Recovery/对账扫描）；生产必配，本地可省 |

RLS 生效的前提是应用角色**不是超级用户**：本地 `postgres` 用户是超级用户，RLS 对其静默不生效——这是有意保持的本地兼容行为；生产部署必须创建非超级用户角色 + BYPASSRLS 控制角色（`deploy/` 的 Compose 角色不满足生产要求，仅本地开发用）。

### 分层存储：表日期分区 + 全租户独立库

单库单表在商业化后会有两个瓶颈：快速增长的事实表无限膨胀，以及所有租户的写入压在同一 PG 实例。对应两项改造——**库内按日期分区**与**库间按租户分库**。

**日期分区**：`agent_events`（事件事实源）与 `usage_records`（计费账本）为 `PARTITION BY RANGE (occurred_at)` 的原生分区表，按月切分，插入由 PG 自动路由，查询按 `occurred_at` 裁剪分区。分区键进入主键（`(id, occurred_at)`），`agent_events` 的 `UNIQUE(session_id, sequence)` 同样含分区键（Session 行锁仍是防乱序主防线，唯一约束是兜底）。分区由 Worker 后台维护任务**每日**确保「当月 + 未来 N 月」存在，并可选择性 DROP 超出保留期的老分区。`sessions` / `tasks` 有意**不分区**：它们是长生命周期可变实体、大量按 id 寻址，分区收益最小而侵入最大。

**计费幂等**：分区后 `usage_records` 不再能承载全局唯一约束（PG 的 `ON CONFLICT` 仲裁约束必须包含分区键，而重试与首次的时间戳不同，分区后检测不到「同键不同时」的重复）。因此幂等由**不分区的全局小表** `usage_idempotency_keys(tenant_id, correlation_id, category)` 接管：写入时同事务先 `INSERT ... ON CONFLICT DO NOTHING RETURNING` 认领，取不到行的重试被静默跳过。该表保留期用批量 `DELETE`（非 DROP PARTITION）。

**全租户独立库**：每个租户一个数据库。控制库存放 `tenants` 注册表（含该租户的 `dsn`），业务库承载全部租户数据。路由复用了 RLS 已经铺好的租户 contextvar 缝——**调用点零签名变更**：

- **API 请求 / Worker 消息 / Console** 各自绑定租户上下文（与 RLS 同一机制），`PostgresUnitOfWork` 在 `__aenter__` 时按当前租户取池。
- **未配置模板且注册表无行 ⇒ 单库兼容模式**：全部走主池，行为与改造前完全一致（本地与既有测试不受影响）。

控制面操作设计上是跨租户的，因此每轮**扇出遍历各租户库**后执行既有逻辑：Outbox 领取、Lease 管理、Recovery 扫描、成本对账、分区维护，以及 `/metrics` 的业务投影（逐库查询后按 `(指标, 标签)` 求和；任一库失败只丢该库并告警）。

| 环境变量 | 说明 |
|---|---|
| `AGENTOS_TENANT_DATABASE_URL_TEMPLATE` | 租户库 DSN 模板，含占位符 `{tenant_id}`；**留空 = 单库兼容模式** |
| `AGENTOS_TENANT_POOL_CACHE_SIZE` | 租户连接池 LRU 上限，缺省 `64` |
| `AGENTOS_TENANT_POOL_IDLE_SECONDS` | 租户空闲池回收秒数，缺省 `600` |
| `AGENTOS_PARTITION_CREATE_AHEAD_MONTHS` | 分区预创建提前月数，缺省 `2` |
| `AGENTOS_EVENT_RETENTION_DAYS` | `agent_events` 分区保留天数；**`0`（缺省）= 永久保留**（事件是事实源，不自动删） |
| `AGENTOS_USAGE_RETENTION_DAYS` | `usage_records` 分区保留天数；缺省 `0` = 永久保留 |
| `AGENTOS_USAGE_IDEMPOTENCY_RETENTION_DAYS` | 幂等键保留天数，缺省 `90`，到期分批删除 |

注册表优先于模板：`tenants.dsn` 有值则用该 DSN，否则按模板合成，再否则回落主池。标识符经消毒后才拼入 DSN。

新建租户时若配置了 template，`TenantManager` 会先供给专属库（建库 → 执行 schema → 记录迁移基线）再把 DSN 写入注册表；供给失败即中止，不落半成品注册行。**`CREATE DATABASE` 不能在事务内执行**，供给器使用独立 autocommit 连接建库。

### 从共享库拆分到独立库

存量共享库用一次性脚本按 `tenant_id` 拆分，不删除共享库任何数据（确认无误后再人工清理）：

```bash
uv run python scripts/split_shared_db.py --template 'postgresql://u:p@h:5432/agentos_{tenant_id}'
```

脚本对每个出现的租户：建库 + 初始化 schema（幂等）→ 逐表 `COPY` 该租户的行 → 逐表核对行数（不一致即失败中止，不静默丢数据）→ 回写注册表 `dsn` 使路由立即生效。默认搬迁前先清空目标库中该租户的行，因此可幂等重跑（`--no-truncate` 关闭）。历史库可能残留新库已删除的旧列（如 `sessions.agent_id`），脚本只搬两库**共有的列**并告警跳过其余。

逐租户库升级：

```bash
uv run python scripts/migrate.py upgrade --all-tenants
```

读注册表逐库 `upgrade`（控制库单独先升级），单库库升级失败不影响其余，最后汇总报告失败数。

### 内置插件在租户库中的分布

平台内置插件/工具/技能的 `tenant_id` 是哨兵值 `__platform__`，RLS 让所有租户都可读。拆库后这些行必须**在每个租户库中各有一份**（平台作用域的数据不可跨库读取），因此：

- **Worker 启动时**逐租户库执行一次幂等引导，补齐历史租户库缺失的内置行（失败只记日志，下轮启动重试）；
- **运维新建租户时**（`POST /v1/tenants` 且配置了分库模板）在注册完成后立即引导该租户库，无需重启 Worker 即可使用文档类工具；
- 引导失败不会回滚租户创建——租户本身可用，缺失的内置行由下一次 Worker 启动兜底补齐。

租户库的 `tool_registry` 为空会让该租户会话的全部工具在任务执行时被跳过注入（Worker 日志「部分工具不存在或不可调用，跳过注入」），模型因此看不到工具却能正常生成文本回复。排查时可直接核对：`SELECT count(*) FROM tool_registry;` 应为内置工具总数（当前 26）。

## 可靠事件流与 Worker 运行语义

- PostgreSQL `agent_events` 是事件事实源；同一 Session 的 `sessions` 行在追加事件时先加 `FOR UPDATE`，再读取 `MAX(sequence)`、插入事件和索引 Outbox。sequence 表示已提交事件的 Session 内顺序；并发事件按取得数据库锁并提交的顺序编号，不表示协程创建顺序。
- Task 提交、取消、完成、失败和 Recovery 使用 Session 级串行化；Task lease 使用单 Task 行和单调递增 `fencing_token`。旧 Worker 的 token 失效后不能覆盖新 Worker 的 Task、Run、Operation 或事件结果。
- Outbox Relay 以消息行为单位使用 `FOR UPDATE SKIP LOCKED` 领取，写入 lease、退避和失败终态。RabbitMQ 发布确认成功后才标记 delivered；数据库 `failed_at` 是 Outbox 的失败终态，不等同于 RabbitMQ DLQ。
- 任务交换机使用 `agentos.tasks`，固定任务队列为 `agentos.tasks.v1`，对应 DLX/DLQ 为 `agentos.tasks.v1.dlx` / `agentos.tasks.v1.dlq`。事件索引固定队列为 `agentos.events.index.v1`，对应 DLX/DLQ 为 `agentos.events.index.dlx` / `agentos.events.index.dlq`。索引链路为 PostgreSQL 事件和 Outbox → RabbitMQ → EventIndexConsumer → Elasticsearch；Elasticsearch 是可重建派生索引。
- 取消会传播到活动模型/工具协程；工具超时、断连或结果不确定进入 Operation `UNKNOWN`，不得盲目重试。`FAILED` 表示已确认没有副作用，可以使用新的 operation_id 重试。
- Backfill 从 PostgreSQL 分批读取可索引事件，支持 dry-run、batch-size、checkpoint 和幂等文档 ID；不能把 Elasticsearch 当作事实源。示例：`uv run python scripts/backfill_event_index.py --dry-run`；真实回填必须显式配置 `AGENTOS_DATABASE_URL`、`AGENTOS_ES_URL`、New API API Key 和 Embedding 模型，并使用 `--batch-size` 与 `--checkpoint-file`。
- Operation `UNKNOWN` 只表示副作用结果无法确认，不是可自动重试的失败；必须通过外部提供商查询、人工对账或补偿流程确认后，使用新的 `operation_id` 继续，不能重放原操作。

### Elasticsearch 索引切换

当前写入版本索引 `agentos_events_v1`，读取别名为 `agentos_events`。若旧部署已经创建名为 `agentos_events` 的具体索引，不能直接创建同名 alias；必须在维护窗口备份、建立版本索引并完成 PostgreSQL backfill，再原子切换 alias。旧文档缺少当前事件字段或向量时不能直接混用，切换前要完成映射检查和回填验证。

旧版本的 Worker 可能留下以 Worker 标识命名的 durable 队列。切换到固定队列前必须停止旧消费者，盘点并处理旧队列积压，再进行受控退休；混合运行会让同一个 routing key 的消息同时进入旧、新队列，Lease/Fencing 只能阻止部分重复执行，不能消除额外负载。

RabbitMQ 队列参数不可原地修改。已有队列若没有 DLX 参数，新代码用 `x-dead-letter-exchange` 和 `x-dead-letter-routing-key` 重新声明同名队列会收到 `PRECONDITION_FAILED`。禁止应用自动删除或重建现有业务队列；应在维护窗口备份/排空消息后重建，或先采用新的队列版本并完成迁移。DLQ 重放也必须使用受控工具，确认消息 schema、租户范围和幂等键后再操作。

### 本地与真实基础设施验收

本地依赖可按现有本机服务方式启停；本次 AgentOS 联调不启动 chat-console，也不使用 Docker。若 Docker 不可用，不得声称 PostgreSQL、RabbitMQ、Elasticsearch 或 New API 已完成真实验收。配置真实测试时使用合成数据和隔离资源：

```powershell
$env:AGENTOS_TEST_POSTGRES_DSN = "postgresql://..."
$env:AGENTOS_TEST_RABBITMQ_URL = "amqp://..."
uv run --extra queue pytest -q tests/integration
```

未设置对应环境变量时，集成测试应跳过；已显式设置但连接失败时应失败并脱敏，不得打印连接串、密码、Token 或生产数据。

## 仓库结构

```text
AGENTS.md  项目级 AI 工程规范
src/agentos/bootstrap/                            配置与依赖组装
src/agentos/interface/                            未来的 HTTP/SSE 与 DTO 边界
src/agentos/application/                          用例与事务边界
src/agentos/domain/                               领域类型、不变量、事件与 Ports
src/agentos/runtime/                              Agent Loop、Context、Model、Tool、Recovery
src/agentos/security/                             chat-auth 与授权集成
src/agentos/capability/                           capability、plugin、skill 与 provider 模型
src/agentos/infrastructure/                       PostgreSQL、Queue、Redis、HTTP、MCP、存储
src/agentos/worker/                               队列消费与可恢复执行
```

## 状态汇报

每个编码子步骤都必须以 Skill 要求的报告结束。在完整开发流程、测试、部署检查、回滚演练和租户验收全部完成前，不得声称系统已经具备生产就绪状态。
