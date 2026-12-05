# AgentOS HTTP API 接口文档

> 维护规范：每次新增或变更接口，必须同步更新本文档。
> 文档基于 `src/agentos/interface/routes/` 和 `src/agentos/interface/dto.py` 生成，手动维护。

## 基础约定

| 项目 | 说明 |
|------|------|
| Base URL | `http://<host>:<port>` |
| API 版本前缀 | `/v1` |
| 数据格式 | JSON，`Content-Type: application/json` |
| 认证方式 | `Authorization: Bearer <JWT>` |
| 时间格式 | ISO 8601 UTC，例：`2026-09-27T10:00:00Z` |
| 租户隔离 | `tenant_id` 强制取自 JWT，请求体中不得传入 |
| 错误格式 | 统一 `ErrorResponse`（见下文） |

---

## 通用错误响应

所有 4xx / 5xx 均使用以下格式：

```json
{
  "code": "NOT_FOUND",
  "message": "运行记录 <id> 不存在",
  "request_id": "550e8400-e29b-41d4-a716-446655440000"
}
```

| HTTP 状态码 | code | 触发条件 |
|------------|------|---------|
| 400 | `VALIDATION_ERROR` | 平台管理端点缺少或携带空白的 `X-AgentOS-Tenant` 请求头 |
| 401 | `UNAUTHENTICATED` | Bearer Token 缺失、无效或已过期 |
| 403 | `FORBIDDEN` | Token 有效但权限不足（含非平台管理员携带租户指定头） |
| 404 | `NOT_FOUND` | 资源不存在或跨租户访问 |
| 409 | `RUN_ALREADY_TERMINAL` | 尝试迁移已处于终态的 Run |
| 409 | `RUN_NOT_ACTIVE` | 向终态 Run 追加步骤 |
| 409 | `CONFLICT` | 资源冲突（slug 重复、版本号冲突等） |
| 429 | `RATE_LIMITED` | 租户超过限流额度（`AGENTOS_RATE_LIMIT_PER_MINUTE`）；响应带 `Retry-After` 秒数 |
| 422 | `INVALID_ARGUMENT` | 请求参数非法（类型错误、值越界、扩展名不被允许等） |
| 503 | — | 数据库连接尚未就绪 |
| 500 | `INTERNAL_ERROR` | 服务器未处理异常（详情不对外暴露） |

---

## 运维接口

### GET /health

健康检查，供负载均衡和 K8s 存活探针使用，无需认证。不探测数据库 / 队列 / 检索等外部依赖——它只回答「进程还活着」。

**响应示例（200）**

```json
{
  "status": "ok",
  "service_name": "agentos",
  "environment": "local",
  "checked_at": "2026-10-31T09:00:00Z"
}
```

### GET /metrics

Prometheus 文本格式指标，无需认证（部署时必须由网络层限制来源）。零依赖实现（stdlib）。运行时段：HTTP 请求计数/延迟直方图/进行中数；业务投影段（每次抓取实时查库）：Outbox 积压、Task 状态分布、对账 pending/unresolved、近 24h token 与费用。指标清单见 [README](../../README.md#可观测性metrics)。业务段查询失败时仅丢弃该段（不返回 500）。

分库部署下业务投影段**逐租户库查询后聚合**：每个指标按 `(指标名, 标签)` 求和为单一序列（如 `agentos_tasks_by_status{status="running"}` 为各库之和），卡片基个数不随租户数增长；某个租户库查询失败只丢该库并告警，其余照常。单库兼容模式下退化为单次查询，行为不变。

---

## AgentRun 接口

AgentRun 是运行记录（一次 Agent 执行），不是可配置的 Agent 实体。`agent_id` 只是一个标识字符串——由 PersistentAgentLoop 执行的会话固定写 `generic-agent`，该接口用于底层排障与直接驱动 Runtime。

### POST /v1/runs — 创建 AgentRun

为当前租户创建一次新的 Agent 运行，初始状态为 `pending`。

**请求体**

```json
{
  "agent_id": "my-agent-v1",
  "metadata": {}
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `agent_id` | string | 是 | 要执行的 Agent 标识符，1~256 字符 |
| `metadata` | object | 否 | 调用方附加元数据，不参与业务逻辑，默认 `{}` |

**响应（201）**

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "tenant_id": "tenant-abc",
  "agent_id": "my-agent-v1",
  "status": "pending",
  "created_at": "2026-09-27T10:00:00Z",
  "updated_at": "2026-09-27T10:00:00Z",
  "finished_at": null,
  "metadata": {}
}
```

---

### GET /v1/runs/{run_id} — 查询 AgentRun

按 `run_id` 查询指定运行。跨租户访问返回 404，不暴露其他租户的资源存在性。

**路径参数**

| 参数 | 类型 | 说明 |
|------|------|------|
| `run_id` | UUID | AgentRun 唯一标识 |

**响应（200）**：同 `POST /v1/runs` 响应体结构。

---

### PATCH /v1/runs/{run_id}/status — 更新 AgentRun 状态

迁移运行的生命周期状态。

**路径参数**

| 参数 | 类型 | 说明 |
|------|------|------|
| `run_id` | UUID | AgentRun 唯一标识 |

**请求体**

```json
{
  "status": "running"
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `status` | string | 是 | 目标状态，见下方状态机 |

**RunStatus 状态机**

```
pending → running
running → completed / failed / cancelled
```

终态（`completed` / `failed` / `cancelled`）不可再次迁移，返回 409 `RUN_ALREADY_TERMINAL`。

**响应（200）**：同 `POST /v1/runs` 响应体结构，`status` 已更新。

---

## AgentStep 接口

### POST /v1/runs/{run_id}/steps — 创建 AgentStep

在指定运行下追加一个步骤。

**路径参数**

| 参数 | 类型 | 说明 |
|------|------|------|
| `run_id` | UUID | 父 AgentRun 的唯一标识 |

**请求体**

```json
{
  "step_index": 0,
  "input_data": "{\"prompt\": \"hello\"}"
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `step_index` | integer | 是 | 步骤序号，同一 run 内唯一，从 0 递增，不能为负数 |
| `input_data` | string \| null | 否 | 步骤输入（JSON 字符串或纯文本） |

约束：
- 父 run 必须属于当前租户，否则返回 404。
- 父 run 处于终态时返回 409 `RUN_NOT_ACTIVE`。

**响应（201）**

```json
{
  "id": "661f9511-f3ac-52e5-b827-557766551111",
  "run_id": "550e8400-e29b-41d4-a716-446655440000",
  "tenant_id": "tenant-abc",
  "step_index": 0,
  "status": "pending",
  "created_at": "2026-09-27T10:00:01Z",
  "finished_at": null,
  "input_data": "{\"prompt\": \"hello\"}",
  "output_data": null,
  "error_message": null
}
```

**StepStatus 状态机**

```
pending → running / skipped
running → completed / failed
```

---

### GET /v1/runs/{run_id}/steps — 列出 AgentRun 的所有步骤

返回指定运行下的全部步骤，按 `step_index` 升序排列。跨租户访问返回 404。

**路径参数**

| 参数 | 类型 | 说明 |
|------|------|------|
| `run_id` | UUID | AgentRun 唯一标识 |

**响应（200）**：`StepResponse` 数组，结构同 `POST /v1/runs/{run_id}/steps` 响应体。

```json
[
  { "id": "...", "step_index": 0, "status": "completed", ... },
  { "id": "...", "step_index": 1, "status": "running", ... }
]
```

---

## Session 与 Task 接口

### POST /v1/sessions — 创建 Session

**请求体**

```json
{
  "instructions": "你是一个通用办公助手，所有回复使用中文。",
  "model_config": { "provider": "new-api", "model": "gpt-5.6-sol" },
  "tool_names": ["document.write_text"],
  "runtime_policy": { "max_steps": 20 },
  "title": "2026年Q3广告片制作"
}
```

AgentOS 只提供**一个通用 Agent 能力**：会话的全部行为由 `instructions` / `model_config` / `tool_names` / `runtime_policy` 决定，不存在 Agent 与版本发布这一层。`tool_names` 里的工具必须是当前用户可用集合的子集，否则整体 403 并列出未授权工具名。

`instructions` 为会话的通用系统指令，可选，缺省为空。它不写入事件流，而是在**每一轮**推理时作为第二条 `system` 消息置于 AgentOS 平台基础提示词之后；平台基础提示词从独立打包资源 `agentos/prompts/base_agent.txt` 读取，规定通用 Agent 的工具调用、事实性和安全边界，Session 指令不能覆盖它。留空则不添加 Session 指令消息。`model_config`、`tool_names`、`runtime_policy` 与 `PATCH /v1/sessions/{session_id}/config` 语义一致。平台基础提示词与 Session 指令都会计入上下文输入预算。

**响应（201）**：`SessionResponse`。

---

### PATCH /v1/sessions/{session_id}/config — 更新 Session 运行配置

更新 Session 的指令、模型、工具与运行策略；标题与历史消息保持不变。典型用途：老会话补齐新上线的内置工具（如 `document.write_*`），模型在下一轮即可拿到工具。仅 `idle` 状态允许更新，`running` / `waiting` 期间返回 409。

**请求体**

```json
{
  "instructions": "你是一个通用办公助手",
  "model_config": { "provider": "new-api", "model": "deepseek-v3" },
  "tool_names": ["document.write_text", "document.write_docx"],
  "runtime_policy": { "max_steps": 20 }
}
```

**响应（200）**：`SessionResponse`。

`runtime_policy` 是受限字段集合，未知键、类型错误（含用字符串/布尔冒充数值）、比例越界或交叉约束不满足都会在写入时返回 409，不会等到 Worker 执行才失败。上下文相关字段：

| 字段 | 说明 | 缺省 |
|---|---|---|
| `context_window_tokens` | 模型总上下文窗口，超过 100 万 token 的模型必须在此显式声明 | `128000` |
| `context_output_reserve_tokens` | 为模型输出预留，不得小于 `max_tokens_per_step` | `8192` |
| `context_safety_margin_tokens` | Provider / tool schema / 估算误差余量 | `4096` |
| `context_compression_trigger_ratio` | 软阈值，历史 token 超过窗口该比例触发摘要 | `0.8` |
| `context_compression_target_ratio` | 摘要目标比例，必须小于触发比例 | `0.5` |
| `context_recent_window` | 不参与摘要的最近轮数（别名 `context_recent_turns`，二者不可同时出现） | `20` |
| `context_recent_tokens` | 最近窗口的可选 token 上限 | 不限 |

旧字段 `context_max_tokens` 仍可表示输入预算，会折算为 `context_window_tokens = context_max_tokens + 输出预留 + 安全余量`；它与 `context_window_tokens` 互斥。

---

### POST /v1/sessions/{session_id}/tasks — 提交 Task

向 Session 提交一条任务消息。请求为 `multipart/form-data`。Session 必须处于 `idle` 状态，否则返回 409。

**表单字段**

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `input_message` | 文本，可选 | 用户输入消息。可与文件同时提供，也可只提供其一。 |
| `files` | 文件，可重复（0..N） | 随任务一起提交的文档。 |

`input_message` 与 `files` 不能同时为空，否则返回 422。文件与任务在同一次请求内提交，AgentOS **不做任何存储**：字节只随执行消息经 Outbox → RabbitMQ 传递到 Worker，在本次 Task 执行期间以内存解析器提供，任务结束即释放。恢复/重试的任务不携带文件字节，若在解析前崩溃被 Recovery 接管，本次会以“附件不可用”失败。

提交期的准入（扩展名与大小）依据本租户解析后的平台设置：扩展名须在该租户的 `attachment.allowed_extensions` 内，且单文件不超过 `attachment.max_bytes`。无租户/全局覆盖时取文件默认（`.env`），租户可在 Catalog 上界之内收紧；详见下文「平台设置接口」。

**响应（202）**：`TaskResponse`，`status` 为 `pending`，`id` 供后续 SSE 订阅使用。

提交前检查本租户配额（token / 工具调用 / 在途任务）。任一项已用尽时返回 **429**，`detail` 给出原因，`Retry-After` 给出建议等待秒数；不会先把任务塞进队列再在 Worker 侧失败。当前用量与上限见 [`GET /v1/usage/quota`](#get-v1usagequota--租户配额状态)。

`TASK_CREATED` 事件的 `payload.attachments` 仅为展示用的清单（`[{"name", "size"}]`），不含内容，也不对外暴露附件 ID。每个附件在执行消息中获得独立 ID，并在**每一轮**推理时以 `system` 消息形式（插在最后一条用户消息之后）随上下文注入，模型据此调用 `document.read_attachment`；一次提交多个文件时清单列出全部 ID，模型可在多步工具调用中逐个读取。清单不落库，任务结束即失效。

---

### POST /v1/sessions/{session_id}/attachments — 已移除

附件上传接口随“不做存储”一并移除（0.5.0）。改为在提交 Task 时以 `files` 字段随任务内联传送。

---

## 平台设置接口（0.6.0 新增）

运行期可变的平台设置，按租户存储。值域上界是代码内 Catalog（随代码发布、只读）：设置只能取 Catalog 的子集收紧，**不可能借配置扩大平台能力**。解析顺序为 **租户覆盖 → 全局默认（`tenant_id='*'`）→ 文件默认（`.env`）**。`tenant_id` 取自 JWT，与其余接口一致；写入无独立权限码，授权按令牌认证 + 租户范围，且每次写入在同一事务内追加审计记录。

文件默认来自 `.env`（`AGENTOS_ATTACHMENT_MAX_BYTES` / `AGENTOS_ATTACHMENT_ALLOWED_EXTENSIONS` / `AGENTOS_ATTACHMENT_NATIVE_IMAGES_ENABLED` / `AGENTOS_QUOTA_TOKEN_LIMIT_PER_HOUR` / `AGENTOS_QUOTA_TOOL_CALLS_LIMIT_PER_HOUR` / `AGENTOS_QUOTA_MAX_INFLIGHT_TASKS`），是数据库数据丢失或全新环境时的兜底层；`.env` 中若出现 Catalog 之外的扩展名，进程启动即失败。

当前可修改的键：

| key | 类型 | 说明 |
| --- | --- | --- |
| `attachment.max_bytes` | 整数 | 单附件最大字节数，区间 1 KiB–512 MiB |
| `attachment.allowed_extensions` | 字符串数组 | 允许的扩展名，须为 Catalog 的非空子集（拒绝时提示不在 Catalog 中的项） |
| `attachment.native_images_enabled` | 布尔 | 是否允许图片走原生多模态通道 |
| `quota.token_limit_per_hour` | 整数 | 每租户每小时 token 上限，0–1,000,000,000；`0` 表示不限制 |
| `quota.tool_calls_limit_per_hour` | 整数 | 每租户每小时工具调用次数上限，0–1,000,000,000；`0` 表示不限制 |
| `quota.max_inflight_tasks` | 整数 | 每租户同时未结束的任务数上限（跨副本，`tasks` 表口径），0–10,000；`0` 表示不限制 |

配额键修改后，本进程的配额缓存立即失效（不必等 60 秒 TTL），新上限在下一个请求生效。超限表现见 [`GET /v1/usage/quota`](#get-v1usagequota--租户配额状态)。

### GET /v1/settings — 列出全部设置

**响应（200）**：`SettingResponse[]`。每项标明有效值与来源。

```json
[
  {"key": "attachment.max_bytes", "value": 20971520, "source": "default", "version": 0},
  {"key": "attachment.allowed_extensions", "value": ["docx", "pdf", "txt"], "source": "tenant", "version": 3},
  {"key": "attachment.native_images_enabled", "value": true, "source": "global", "version": 1}
]
```

`source` 为该值的来源层级：`tenant`（本租户覆盖）、`global`（全局默认）、`default`（文件默认，来自 `.env`，此时 `version` 为 0）。

### GET /v1/settings/{key} — 查询单个设置

**响应（200）**：单个 `SettingResponse`。未知 key 返回 404。

### PUT /v1/settings/{key} — 写入设置

**请求体**

```json
{"value": ["docx", "pdf", "txt"]}
```

**请求头**：可选 `If-Match: <version>`。携带当前版本可启用乐观并发校验；版本不匹配时返回 409，客户端须重新 `GET` 后再提交。

**响应（200）**：写入后的 `SettingResponse`（`source` 为 `tenant` 或 `global`，`version` 自增）。

**副作用**：写入与审计在同一事务内提交；成功后失效本进程缓存，并经 Redis 频道广播其他进程失效（另有 60s TTL 兜底）。

| HTTP 状态码 | 触发条件 |
|------------|---------|
| 404 | key 不在注册表 |
| 409 | `If-Match` 版本不匹配（乐观并发冲突） |
| 422 | 值类型不符、越界，或扩展名不在 Catalog 中（配置不能扩大能力） |

---

### GET /v1/sessions/{session_id}/events — SSE 事件流

订阅 Session 的事件流。使用 `Last-Event-ID` 请求头断线重连，服务端补发丢失事件。

**响应（200）**：`text/event-stream`。

- `event: agent_event` 是可重放的 EventStore 事实事件，携带 `id`（session sequence）和 `data`（JSON），可通过 `Last-Event-ID` 续传。
- `event: delta` 是实时模型增量，不带 `id`，经 RabbitMQ topic 交换机 `agentos.stream` 尽力推送，不持久化、不参与重放。其 `data` 结构为：

```json
{
  "event": "delta",
  "tenant_id": "tenant-1",
  "session_id": "...",
  "task_id": "...",
  "run_id": "...",
  "step_index": 0,
  "stream_id": "...",
  "delta_sequence": 3,
  "kind": "reasoning",
  "text": "..."
}
```

`kind` 为 `reasoning` 或 `content`。`stream_start`、`stream_end` 和 `delta_reset` 也使用 `event: delta`，客户端应按 `data.event` 处理：流式失败收到 `delta_reset` 后清除当前未完成文本，最终完整回答仍以 `agent_event` 的 `model_response` 为准。增量中继复用任务执行硬依赖的 RabbitMQ，因此不会因可选组件（如 Redis）宕机而退化为轮询；`AGENTOS_ENABLE_TOKEN_STREAMING=false` 时接口自动退化为 EventStore 轮询，任务和最终响应不受影响。

#### `agent_event` 中与工具调用相关的事件

客户端展示“工具调用 → 工具结果 → 最终回答”的过程时，依赖以下事实事件的 payload：

| `event_type` | payload 关键字段 | 说明 |
|---|---|---|
| `model_response` | `content`、`reasoning_content`、`tool_calls[]` | 模型一轮完整回复。`tool_calls` 每项为 `{id, type, name, arguments, arguments_json}`；**工具调用的名称与参数只在这里出现** |
| `tool_result` | `tool_call_id`、`tool_call_index`、`tool_name`、`output` | 内置/远程工具执行成功 |
| `tool_error` | `tool_call_id`、`tool_call_index`、`tool_name`、`error` | 工具执行失败（含解析失败、附件缺失/已过期、缺依赖） |
| `usage_recorded` | `cost_status`、`model_id`、`input_tokens`、`output_tokens`、`total_tokens`、`cost_micro_usd`、`currency`、`new_api_request_id` | 单次模型调用的用量与费用（见下节） |
| `task_completed` | `output_message` | 任务终态，最终回答 |
| `task_failed` | `error` | 任务失败 |

约定：**不存在独立的 `tool_call` SSE 事件**。`EventType.TOOL_CALL` 虽在领域层定义，但运行时不发出。客户端要展示工具调用卡片（名称 + 参数），必须在 `model_response` 的 `tool_calls[]` 里取，并用 `id` 与后续 `tool_result`/`tool_error` 的 `tool_call_id` 配对；`tool_result`/`tool_error` 只携带 `tool_name`，不含参数。

#### `usage_recorded`：每次模型调用的 token 与费用

基座对**每次模型调用**（AgentLoop 的每个 step，含工具往返）都通过 `usage_recorded` 事件上报，粒度是「一次调用」而非「一次任务」。客户端按 `task_id` + `step_index` 归并即可得到整个任务的合计。

一次调用最多下发**三条** `usage_recorded`（通常两条），用 `cost_status` 区分：

1. `cost_status: "pending"` —— 推理返回时立即下发，携带 `input_tokens` / `output_tokens` / `total_tokens`，`cost_micro_usd` 为 `null`。
2. `cost_status: "final"` —— 基座随后异步回查 New API 日志拿到权威费用后补发，`cost_micro_usd` 为该次调用的费用（整秒级延迟，同一条 `correlation_id`）。
3. `cost_status: "unresolved"` —— 对账窗口（缺省 30 分钟）内未能取到权威费用时的**终态**：`cost_micro_usd` 保持 `null`，费用显式未知（不伪造为 0），此后不再补发。

| 字段 | 说明 |
|---|---|
| `cost_status` | `pending`（仅 token）、`final`（token + 费用）或 `unresolved`（终态：费用未知） |
| `model_id` | 本次调用使用的模型标识 |
| `input_tokens` / `output_tokens` / `total_tokens` | 该次调用的 token 计数；供应商未报告时为 `null` |
| `cost_micro_usd` | 该次调用的费用，单位为**微美元**（1 USD = 1,000,000）。`pending` 时为 `null` |
| `currency` | 固定为 `USD` |
| `new_api_request_id` | New API 的请求 ID（`X-Oneapi-Request-Id`），用于与上游日志核对；缺失时为 `null` |

说明：费用是 New API 计费日志的**权威值**（已含分组折扣），由基座异步对账写入；未配置 `AGENTOS_NEW_API_PAT` 时只下发 `pending`（token 照给，费用恒为 `null`）；窗口内回查失败的调用最终收敛为 `unresolved` 终态，**任何情况下都不伪造费用**。`usage_recorded` 是计费事实事件，不写入检索索引。

---

### GET /v1/sessions/{session_id}/events/history — 历史事件查询

一次性返回 Session 已落库的事件（JSON 数组，按 `sequence` 升序），用于控制台从事实源重建历史对话。与 SSE 接口共用同一份事件和字段结构（`id`、`event_type`、`session_id`、`task_id`、`sequence`、`step_index`、`payload`、`occurred_at`），但读完即返回，不建立长连接。

| 参数 | 位置 | 必填 | 说明 |
|---|---|---|---|
| `session_id` | path | 是 | 目标 Session |
| `after_sequence` | query | 否 | 只返回该 sequence 之后的事件，用于增量补齐 |

**响应（200）**：事件对象数组，可直接按事件类型复用 SSE 的渲染逻辑；事件不存在时返回空数组，Session 不存在返回 404。

---

## 平台管理域接口（0.11.0 新增）

供管理控制台（chat-console）使用的平台管理面，全部要求**平台管理员**身份。

### 平台管理员判定与租户指定头

- **平台管理员判定**：JWT `scopes` 含 `agentos.platform.manage`，**或**令牌 `tenant_id` 为平台哨兵租户 `__platform__`（当前签发体系下 scopes 缺省为空集，平台控制台进程令牌以 `__platform__` 租户身份签发即视为平台管理员；两条件满足其一即可，后续令牌统一携带 scope 后哨兵判定自然退役）。
- 非平台管理员访问任意 `/v1/tenants`、`/v1/admin` 端点 → 403 `FORBIDDEN`。
- **租户指定头 `X-AgentOS-Tenant: <slug>`**：仅平台管理员的请求生效（数据作用域切换到该租户）；非平台管理员携带此头一律 403（防止普通租户令牌冒用他租户身份）。
- 需要租户上下文的 admin 端点（`/v1/admin/sessions|tasks|runs|events` 及带头的 `/v1/settings`）缺头返回 400 `VALIDATION_ERROR`。

### 租户管理（控制面，无需租户头）

tenants 注册表在控制库；分库部署下这些端点始终作用于控制库，不随 `X-AgentOS-Tenant` 头路由。

#### GET /v1/tenants — 列出全部租户

**响应（200）**

```json
[
  {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "slug": "acme-corp",
    "name": "ACME 公司",
    "status": "active",
    "created_at": "2026-10-17T10:00:00Z",
    "updated_at": "2026-10-17T10:00:00Z"
  }
]
```

按 `created_at` 降序；**响应绝不包含 `dsn`**。

#### POST /v1/tenants — 创建租户

**请求体**

```json
{ "slug": "acme-corp", "name": "ACME 公司" }
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `slug` | string | 是 | 租户短标识，全局唯一，1~64 字符 |
| `name` | string | 是 | 显示名称，1~256 字符 |

配置了租户分库模板（`AGENTOS_TENANT_DATABASE_URL_TEMPLATE`）时：先经 TenantProvisioner 建库并初始化 schema，再把 DSN 写入注册表；供给失败则中止，不留半成品注册行。未配置模板（单库模式）时仅写注册表（`dsn` 为空）。

**响应（201）**：同列表项结构（`status` 为 `active`）。slug 冲突 → 409 `CONFLICT`。

#### GET /v1/tenants/{id} — 查询单个租户

按 UUID 查询；不存在 → 404。**响应（200）**：同列表项结构，不含 DSN。

#### POST /v1/tenants/{id}/suspend — 暂停租户

`active → suspended`；暂停期间该租户的 API 调用被拒绝。**响应（200）**：租户结构（`status` 为 `suspended`）。

#### POST /v1/tenants/{id}/reactivate — 恢复租户

`suspended → active`；非 `suspended` 状态 → 409 `CONFLICT`。**响应（200）**：租户结构。

#### DELETE /v1/tenants/{id} — 软删除租户

状态迁移到 `deleted`（软删除终态，数据保留供审计，不可恢复）；对已 `deleted` 的租户再删 → 409。**响应（200）**：租户结构。

#### GET /v1/tenants/{id}/export — 导出租户数据（0.28.0 新增）

平台管理员专用，**只读**。返回该租户的业务数据快照：

```json
{
  "tenant": { "id": "...", "slug": "acme", "name": "Acme", "status": "active" },
  "generated_at": "2026-10-31T09:00:00Z",
  "counts": { "sessions": 6, "tasks": 3, "events": 7, "artifacts": 0,
              "approvals": 0, "tool_grants": 0, "usage_records": 1 },
  "rows": { "sessions": [...], "tasks": [...], "artifacts": [...],
            "approvals": [...], "tool_grants": [...], "settings": [...] },
  "events": [...],
  "events_truncated": false,
  "events_limit": 10000
}
```

`counts` 是真实总数；`events` 受服务端上限约束，超出时 `events_truncated=true`——**不会假装返回了全集**，需要完整事件时按 `occurred_at` 分批另行拉取（`GET /v1/sessions/{id}/events/history`）。

| HTTP | 触发条件 |
|---|---|
| 200 | 导出成功 |
| 404 | 租户不存在 |
| 409 | 未配置租户库路由，无法读取该租户数据 |

#### DELETE /v1/tenants/{id}/purge — 永久删除租户（0.28.0 新增）

平台管理员专用，**不可恢复**。三重前置条件缺一不可：

1. 租户必须已软删除（`DELETE /v1/tenants/{id}`），否则 409；
2. 查询参数 `confirm` 必须等于该租户的 `slug`，否则 409；
3. 配置了分库模板才会删库；未配置时只删注册行。

```json
{ "tenant_id": "...", "slug": "acme", "database_dropped": true, "registry_row_deleted": true }
```

`database_dropped=false` 明确表示「注册行已删，但租户库仍然存在」，运维需自行清理，不要误以为数据已消失。

### 租户状态对业务接口的影响（0.28.0 起真正生效）

`POST /v1/tenants/{id}/suspend` 之前只是改状态、不拦截请求；现在会话、任务、运行、产物、设置、审批等业务接口在入口校验租户状态：

| 租户状态 | 业务接口 | 平台管理接口 |
|---|---|---|
| `active` | 正常 | 正常 |
| `suspended` | 403 `FORBIDDEN`（「租户当前不可用」） | 正常（否则无法恢复） |
| `deleted` | 403 `FORBIDDEN` | 正常（供 purge / 查询） |

注册表里没有该租户行时按可用处理（单库部署与历史库没有注册行，没有「被暂停」的事实）。状态变更后本进程立即生效，多副本下其它进程最多有 30 秒 TTL 窗口。

### 数据监控摘要

#### GET /v1/admin/metrics-summary — 业务快照

**响应（200）**

```json
{
  "outbox_pending": 0,
  "outbox_failed": 0,
  "tasks_by_status": {"completed": 42, "failed": 10},
  "cost_pending_reconciliation": 0,
  "cost_unresolved_total": 0,
  "tokens_24h": {"input": 123, "output": 456},
  "cost_micro_usd_24h": 789
}
```

数据源与 `GET /metrics` 业务投影段相同（分库部署下逐租户库求和的全局视角）；与 `/metrics` 不同，本端点**需要认证与平台管理员权限**。投影暂不可用（池未就绪/查询失败）时返回全 0 快照而非 500。

### 运行监控列表（需 X-AgentOS-Tenant）

分页参数统一：`limit`（默认 50，上限 200）、`offset`（默认 0）；响应统一 `{items: [...], total}`，`total` 为过滤后总行数。查询作用于租户头指定租户的租户库（RLS 隔离）。

#### GET /v1/admin/sessions

| 查询参数 | 类型 | 说明 |
|---|---|---|
| `status` | string | 可选，按状态过滤 |
| `limit` / `offset` | int | 分页 |

**items 元素**：`{id, user_id, title, status, created_at, updated_at}`。

#### GET /v1/admin/tasks

| 查询参数 | 类型 | 说明 |
|---|---|---|
| `status` | string | 可选，按状态过滤 |
| `session_id` | UUID | 可选，按 Session 过滤 |
| `limit` / `offset` | int | 分页 |

**items 元素**：`{id, session_id, agent_run_id, status, input_preview, output_preview, error_message, created_at, updated_at, finished_at}`。`input_preview` / `output_preview` 为消息截断预览（≤200 字符）。

#### GET /v1/admin/runs

| 查询参数 | 类型 | 说明 |
|---|---|---|
| `session_id` | UUID | 可选，经 Task 关联过滤（agent_runs 表无 session 列） |
| `status` | string | 可选，按状态过滤 |
| `limit` / `offset` | int | 分页 |

**items 元素**：`{id, agent_id, status, metadata, created_at, updated_at, finished_at}`。

### 事件 / 日志查询（需 X-AgentOS-Tenant）

#### GET /v1/admin/events

| 查询参数 | 类型 | 说明 |
|---|---|---|
| `session_id` | UUID | 可选，按 Session 过滤 |
| `type` | string | 可选，按事件类型过滤 |
| `since` / `until` | ISO 8601 时间戳 | 可选，occurred_at 范围（含边界；可裁剪按月分区） |
| `q` | string | 可选，payload 文本 ILIKE 模糊匹配（不依赖 Elasticsearch） |
| `limit` / `offset` | int | 分页（limit 默认 100，上限 200） |

按 `occurred_at` 降序。**items 元素**：`{id, session_id, task_id, sequence, type, occurred_at, payload_preview, payload_size, task_status, task_error, usage, tool}`。

`payload_preview` 为 payload 文本的截断预览（≤512 字符），`payload_size` 为 payload 全文的字符数。

**`task_status` / `task_error`（0.31.0 新增）**：来自 `tasks` 表，让每条日志都能回答「这条日志属于哪个请求、该请求最后成功了吗」。取值 `pending` / `running` / `completed` / `failed` / `cancelled` / `waiting` / `paused`；失败时 `task_error` 给出原因。

**`usage`**：这条调用的计量事实，没有计量信息的事件为 `null`。

```json
{
  "cost_micro_usd": 818,
  "cost_status": "final",
  "input_tokens": 105,
  "output_tokens": 152,
  "total_tokens": 257,
  "model_id": "codex/deepseek-flash",
  "tool_name": null,
  "tool_status": null,
  "operation_id": null,
  "request_id": "202610150731559784764008268d9d6z..."
}
```

- `usage_recorded` 事件：带 token 与 New API 权威费用；`cost_status = pending` 时 `cost_micro_usd` 为 `null`（不伪造为 0），`unresolved` 表示对账窗口已过仍未取到费用。
- 工具事件：带 `tool_name`、`operation_id` 与 `tool_status`。其余事件为 `null`。任务失败事件的 `error` 是失败原因，**不会**被当成 `tool_status`。

**`tool`（0.31.0 新增）**：工具执行细节，没有工具信息的事件为 `null`。

```json
{
  "calls": [
    { "call_id": "call_LLGs...", "name": "system.current_time",
      "arguments": "{\"timezone\":\"UTC\"}" }
  ],
  "name": null,
  "call_id": null,
  "call_index": null,
  "call_ordinal": null,
  "output": null,
  "error": null,
  "operation_id": null,
  "status": null
}
```

- `model_response` 事件：`calls` 列出模型这一轮发起的每次工具调用及参数（参数为 JSON 文本原样）。
- `tool_result` 事件：`name` 为工具名，`output` 为返回内容（截断至 800 字符），`status = success`。
- `tool_error` 事件：`error` 为错误类型或原因，`status` 取其值（缺失时为 `error`）。
- `call_id` / `call_index` 把结果与 `model_response` 里的调用对应起来。
- **`call_ordinal`（0.32.0 新增）**：该工具在本次请求（同一 task）里的第几次调用，从 1 开始。同一工具被反复调用时，日志里直接显示「第 2 次」。编号在库端用窗口函数按 `(task_id, tool_name)` 计算，跨分页一致；若给定了时间窗口，编号以窗口内的事件为范围。

#### GET /v1/admin/usage-summary（0.30.0 新增）

平台管理员专用，需 `X-AgentOS-Tenant` 指定目标租户。与 `GET /v1/usage/summary` 同口径，可额外按 `session_id` 收窄，供日志监控页显示当前会话/时间窗口的调用次数与费用。

| 查询参数 | 类型 | 说明 |
|---|---|---|
| `session_id` | UUID | 可选，只统计该会话 |
| `since` / `until` | ISO 8601 | 可选，窗口（缺省最近 24 小时 / 现在） |
| `model_limit` | int | 可选，按模型明细条数（1–50，默认 10） |

响应结构与本文件「用量计量接口」的 `GET /v1/usage/summary` 完全一致：模型费用透传 New API 结算结果，工具只返回 `attempts` / `logical_calls` / `success` / `failed` / `unknown`，不含任何金额。

#### GET /v1/admin/events/{id}

**响应（200）**：`{id, session_id, task_id, sequence, type, occurred_at, payload, task_status, task_error, usage, tool, task_tools, task_tool_total}`，`payload` 为原始 JSON 原样返回，`task_status` / `usage` / `tool` 口径同列表。

**`task_tools`（0.33.0 新增）**：本次请求（同一 `task_id`）里**每个工具各被调用了多少次**，供详情面板直接回答「这次请求调了什么、各几次」：

```json
{
  "task_tools": [
    { "name": "system.current_time", "calls": 2, "success": 2, "failed": 0, "unknown": 0 },
    { "name": "system.generate_uuid", "calls": 1, "success": 1, "failed": 0, "unknown": 0 }
  ],
  "task_tool_total": 3
}
```

口径与列表一致：只统计真正执行过的 `tool_result` / `tool_error`，按 `payload.tool_name` 归并；`task_tool_total` 是本次请求的工具调用总次数。事件不属于任何 Task 时为空数组。不存在（或不在目标租户）→ 404。

### 平台设置接口的租户覆盖（0.11.0 增强）

`GET /v1/settings`、`GET /v1/settings/{key}`、`PUT /v1/settings/{key}` 支持平台管理员携带 `X-AgentOS-Tenant: <slug>` 头切换目标租户：带头时读写**该租户**的设置（含 `If-Match` 乐观并发与审计，`actor` 仍取令牌用户）；普通租户携带该头 → 403。未带头时行为与 0.6.0 一致（作用域为令牌租户）。

---

## 产物（模型写出的文件）接口（0.12.0 新增）

模型可通过内置工具 `document.write_text` / `document.write_docx` / `document.write_pdf` 把生成内容保存为任务产物。产物归属由服务端决定（租户 + Task + 产物 ID），模型只提供 `display_name` 与内容；`storage_uri` 与物理路径永不出现在响应中。

启用条件：Worker 运行配置了 `AGENTOS_ARTIFACT_STORAGE_DIR`。未配置时写入工具会向模型返回「未启用产物写入」，读取接口返回 503。

### GET /v1/sessions/{session_id}/tasks/{task_id}/artifacts

列出某个 Task 产出的全部文件，按创建时间升序。会话归属由服务端校验，跨租户或 Task 不属于该会话时返回 404。

**响应（200）**：`ArtifactResponse` 数组。

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | UUID | 产物标识，用于内容接口 |
| `task_id` | UUID | 产出该文件的 Task |
| `artifact_type` | string | `document` / `text` / `data` 等 |
| `display_name` | string | 展示文件名（已做安全化，不含路径分隔符） |
| `mime_type` | string | MIME 类型 |
| `size_bytes` | int | 文件字节数 |
| `status` | string | 仅 `ready` 可读取；其他状态读取内容返回 409 |
| `created_at` | datetime | 创建时间（UTC） |

### GET /v1/sessions/{session_id}/artifacts/{artifact_id}/content

返回文件原始字节，`Content-Disposition: inline` 供前端预览（md / txt / json / csv / html）或下载（docx 等）。

| 查询参数 | 类型 | 说明 |
|---|---|---|
| `download` | bool，默认 `false` | 为 `true` 时使用 `Content-Disposition: attachment` |

响应头包含 `Content-Type`（取产物 `mime_type`）、`X-Content-Type-Options: nosniff`、`Cache-Control: private, max-age=60`；文件名同时给出 ASCII 回退与 `filename*=UTF-8''` 编码，中文名可正确落盘。

错误：产物不存在或不属于该会话 → 404；路径越出存储根目录 → 403；状态非 `ready` → 409；存储未配置或数据库未就绪 → 503。

写入工具返回给模型的结果形如 `{"saved": true, "artifact_id": "...", "display_name": "...", "mime_type": "...", "size_bytes": N}`，提示模型无需在回复中重复全文。

---

## MCP 排障端点（0.13.0 新增，0.14.0 扩展租户自助模式）

### 内置工具 `ops.*`

内置插件 `com.chatmov.builtin.ops` 提供七个只读排障工具，供 Console 调试会话中的模型直接查询本租户数据。工具清单来自 `infrastructure/tools/ops_tools.py` 的 `OPS_TOOLS`，与 MCP 端点同源。

| 工具 | 主要参数 | 说明 |
|---|---|---|
| `ops.list_sessions` | `status`、`limit`、`offset` | 会话列表，按创建时间降序 |
| `ops.list_tasks` | `status`、`session_id`、`limit`、`offset` | 任务列表 |
| `ops.list_failed_tasks` | `since`、`limit`、`offset` | 失败任务；`since` 在取回的一页内做本地过滤 |
| `ops.list_runs` | `status`、`session_id`、`limit`、`offset` | AgentRun 列表 |
| `ops.list_events` | `session_id`、`event_type`、`since`、`until`、`keyword`、`limit`、`offset` | 事件列表，payload 预览 ≤512 字符 |
| `ops.get_event` | `event_id`（必填）、`max_chars` | 事件详情，payload 按 `max_chars` 截断 |
| `ops.get_usage_summary` | `since`、`model_limit` | 用量与费用总账（0.14.0 新增） |

分页 `limit` 夹在 1–50（超出取 50），`offset` 不得为负；时间参数接受 `30m` / `2h` / `7d` 或 ISO 8601。租户恒取自工具调用上下文，参数里没有租户字段。

**`ops.get_usage_summary`（0.14.0）** 直接聚合 `usage_records`，不需要客户端翻 `usage_recorded` 事件自己求和：

- `since`：统计起点，默认最近 24 小时；
- `model_limit`：按费用倒序的模型明细条数，默认 10，夹在 1–20；
- 返回输入/输出 token、合计 token、工具调用次数、费用（微美元与美元）、已确认费用笔数、涉及模型数与明细记录数，再列每个模型的 token 与 `cost_micro_usd`；
- **费用只累加已由成本对账确认的 `llm_cost` 行**。尚未取到权威费用的调用计入 `unresolved_cost_records`，返回文本会追加「尚未取到权威费用，金额可能偏低」，不会把未知费用当作 0。

### POST /v1/mcp — MCP Streamable HTTP

把同样的七个工具暴露给外部 MCP 客户端。协议为 MCP Streamable HTTP（JSON-RPC over POST，SSE 响应），**无状态模式**：每个请求独立握手。

**两种租户模式（0.14.0）**

| 模式 | 令牌要求 | 租户来源 | `X-AgentOS-Tenant` |
|---|---|---|---|
| 平台管理员 | scopes 含 `agentos.platform.manage` | 请求头 | **必填**，缺失 400 |
| 租户自助 | scopes 含 `agentos.observability.read` | 令牌的 `tenant_id` | **禁止携带**，带了 403 |

租户自助模式面向「租户自己的运维机器读自己的数据」：机器凭证由 chat-auth 以 `client_credentials` 签发，令牌带 `tenant_id` 与 `is_machine=true`。语义上刻意把「带租户头」做成 403 而不是静默忽略——运维若误以为头生效，会读错数据。

**请求头**

| 头 | 必填 | 说明 |
|---|---|---|
| `Authorization` | 是 | `Bearer <token>`：平台管理员令牌，或持 `agentos.observability.read` 的租户机器令牌 |
| `X-AgentOS-Tenant` | 视模式 | 平台管理员必填；租户自助模式必须缺省 |
| `Accept` | 是 | `application/json, text/event-stream` |
| `Content-Type` | 是 | `application/json` |

**错误**

| HTTP | code | 触发条件 |
|---|---|---|
| 400 | `VALIDATION_ERROR` | 平台管理员缺少或空白 `X-AgentOS-Tenant` |
| 401 | `UNAUTHENTICATED` | 缺少 Bearer、令牌无效或已过期 |
| 403 | `FORBIDDEN` | 令牌既非平台管理员、也无 `agentos.observability.read` |
| 403 | `FORBIDDEN` | 租户自助令牌携带了 `X-AgentOS-Tenant`（数据范围固定为令牌租户） |

工具执行异常不破坏 JSON-RPC 层，而是放进 `CallToolResult.isError=true` 与可读文本；未知工具名返回「未知工具」提示且不触达数据库。

依赖可选：未安装 `mcp` 包时端点不注册（启动日志一条 INFO），其余接口不受影响。

传输层对其余方法的语义：`DELETE` 返回 405（无状态模式没有可终止的会话）；`GET` 按 MCP 规范开启独立 SSE 流用于服务端主动消息，静态模式本身不产生这类消息，客户端无需建立，长时间挂起属预期行为。常规客户端只用 `POST`。


---

## 插件管理接口

插件是平台级安装包：上传后其声明的工具写入 `tool_registry`，装机即对租户可见。因此整组端点**仅平台管理员可访问**，普通租户令牌一律 403。

| 方法与路径 | 说明 |
|---|---|
| `POST /v1/plugins` | 上传 manifest；默认直接进入 `active`，`AGENTOS_PLUGIN_REQUIRE_REVIEW=true` 时进入 `pending_review` |
| `POST /v1/plugins/package/preview` | 解析 zip 插件包并返回清单与工具预览，**不入库**（0.20.0 新增） |
| `POST /v1/plugins/package` | 上传 zip 插件包：解析 → 入库 → 按 `install`（默认 `true`）直接安装（0.20.0 新增） |
| `GET /v1/plugins` | 列出插件，可按 `status` 过滤 |
| `GET /v1/plugins/{id}` | 查询单个插件 |
| `POST /v1/plugins/{id}/approve` | 审批：`pending_review` → `active`；非待审批状态返回 409（0.34.0 新增） |
| `POST /v1/plugins/{id}/install` | 安装：`active` → `installed`，工具写入注册表 |
| `POST /v1/plugins/{id}/uninstall` | 卸载：回到 `active`，工具置 `disabled`；内置插件不可卸载（409） |

**认证与作用域**：所有端点要求 `Authorization: Bearer <token>`。平台管理员判定与 `/v1/admin` 一致（`scopes` 含 `agentos.platform.manage`，或令牌租户为 `__platform__`）。与其它管理端点不同的是缺省作用域：

- **不带** `X-AgentOS-Tenant`：归属与数据作用域固定为平台哨兵 `__platform__`——插件默认是平台级安装包，内置插件也归于此。
- **携带** `X-AgentOS-Tenant: <slug>`：平台管理员把作用域切到该租户，安装的是租户自有插件。请求的租户绑定与写入的 `tenant_id` 取同一头值，避免落库租户与连接池不一致。

0.17.x 之前该路由没有认证，任何能连通 API 端口的请求都能上传或卸载平台插件；0.18.0 起按上述规则校验。

### zip 插件包格式（0.20.0 新增）

`POST /v1/plugins/package` 与 `/package/preview` 接收 `multipart/form-data`，字段名 `file`，内容是一个 zip 包。**包只承载声明，不落盘、不执行其中任何代码**：运行时端点仍由清单里的 `entry_endpoint` 决定（`inprocess://...` 走进程内实现，`http(s)://...` 走外部 MCP Streamable HTTP 服务端）。

```
my-plugin.zip
├── plugin.json          # 或 manifest.json；取压缩包中最浅的一层
└── tools/
    ├── echo.json        # 可选；也可把工具直接写进清单的 tools 字段
    └── ping.json
```

清单字段（`plugin.json`，camelCase 与 snake_case 均可）：

| 字段 | 必填 | 说明 |
|---|---|---|
| `name` | 是 | 插件标识，反向域名格式 |
| `display_name` / `displayName` | 是 | 显示名 |
| `version` | 是 | 语义版本号 |
| `description` | 否 | 功能描述 |
| `entry_endpoint` / `entryEndpoint` | 是 | 运行时端点 |
| `required_scopes` / `requiredScopes` | 否 | 调用工具所需作用域 |
| `tools` | 否 | 内联工具定义数组（见下） |

工具定义取 `name` / `tool_name` / `toolName` 任一作为工具名，`description`、`input_schema`（JSON Schema）、`risk_level`（`low` / `medium` / `high`，非法值回落 `low`）可选。`tools/*.json` 文件里既可以放单个工具对象，也可以放工具数组；**同名时清单内联定义优先**。非 `.json` 文件被忽略，并在预览的 `ignored_files` 中返回。

上限：整个包 ≤ 5 MB、条目数 ≤ 256、单条目 ≤ 1 MB。拒绝符号链接、绝对路径与 `..` 穿越。`/package/preview` 只解析并返回 `manifest_name` / `display_name` / `version` / `entry_endpoint` / `required_scopes` / `tools` / `manifest_file` / `ignored_files`，供上传前确认。

**内置插件判定**（同时影响 `GET /v1/plugins` 的 `builtin` 字段与卸载保护）：`tenant_id == "__platform__"` **且** 清单 `name` 以 `com.chatmov.builtin.` 开头。平台租户里管理员上传的第三方插件不再被误判为内置，可以正常卸载。

### 插件生产级治理（0.34.0 新增）

`entry_endpoint` 由上传方声明，不加约束时它就是一个让 Worker 连接任意地址的通道。上传与安装现在统一过一组可测试的规则，违反即返回 422（安装时违反清单完整性返回 409）：

| 治理项 | 规则 |
|---|---|
| scheme 白名单 | 只接受 `inprocess://`、`http://`、`https://`；其它 scheme 与非绝对 URL 拒绝 |
| `inprocess://` 仅限平台 | 外部租户声明 `inprocess://` 一律拒绝——否则外部插件能和内置工具撞名、借道基座能力 |
| 外部端点不得指向内网 | 回环、私网、链路本地（含云元数据地址）、保留、组播、未指定地址与 `localhost` 系列主机名一律拒绝；例外是显式配置在 `AGENTOS_PLUGIN_ENDPOINT_ALLOWLIST` 中的主机 |
| 声明上限 | 工具数 ≤ 64、工具名 ≤ 128 字符、描述 ≤ 2000 字符、单个 `input_schema` ≤ 32 KiB、`required_scopes` ≤ 64 项且单项 ≤ 200 字符、清单名 ≤ 200 字符、端点 ≤ 512 字符；重名工具拒绝 |
| 清单完整性 | 上传时按 `name + version + tools + entry_endpoint` 计算 `manifest_hash`；安装前重算并比对，声明被改动（手工 SQL、旧数据迁移）则拒绝安装 |

`AGENTOS_PLUGIN_ENDPOINT_ALLOWLIST` 是逗号分隔的主机白名单，支持三种写法：精确主机（`plugin.internal`）、后缀通配（`*.internal.example.com`，只匹配子域，不匹配裸域）和 `*`（不限制）。默认为空，即不允许任何内网端点。

### 外部插件走 MCP：工具清单在安装时拉取

外部插件的 `entry_endpoint` 是一个 **MCP Streamable HTTP** 地址。安装（`POST /v1/plugins/{id}/install`）时 AgentOS 连接该地址完成握手并调用 `tools/list`，把服务端返回的 `name` / `description` / `inputSchema` 写入 `tool_registry`：

- manifest 里可以完全省略 `tools`——声明不再需要手工维护，也不会与真实服务漂移；
- 服务端不可达或返回空清单时安装失败（422），不会留下「插件已装但工具不存在」的状态；
- 发现结果记录在 `plugin.metadata.discovered_tools`，卸载时据此下线对应工具；
- 需要鉴权的 MCP 服务端可在插件 `metadata.mcp_headers` 里配置静态请求头，它会随工具写入 `tool_registry` 并在执行时带上。建议只放低权限令牌。

**会话复用**：Worker 内持有进程级 `McpConnectionPool`，按 `(endpoint, mcp_headers)` 复用已握手的 MCP 会话。不复用时一次 `tools/call` 要发四个 HTTP 请求（`initialize` / `notifications/initialized` / 调用本身 / SDK 校验 `outputSchema` 补发的 `tools/list`）；复用后稳态每次调用只发一个 `tools/call`。隔离与边界：

- 不同租户或不同凭据各自建连，不共享会话；
- 池容量默认 64 条，超出直接报错而不是无限建连；
- 空闲 120 秒且无人使用的会话关闭，下次调用重新握手；
- 连接中断的会话在下一次调用时就地替换，只影响自己的 key，其它租户调用不受影响。

`AGENTOS_PLUGIN_REQUIRE_REVIEW=true` 时走四眼原则：上传只写 `pending_review`，必须由管理员调用 `POST /v1/plugins/{id}/approve` 才能安装。上传者身份记入 `signed_by` 与 metadata 的 `uploaded_by`，审批人记入服务日志，便于审计「谁上传、谁批准」。

### 内置只读插件 `com.chatmov.builtin.admin`（0.19.0 新增）

管理面的**只读子集**也作为内置插件暴露给会话里的模型，让 Agent 能自己回答「装了哪些插件、某个插件包含哪些工具、某个工具是否可用」：

| 工具 | 参数 | 返回 |
|---|---|---|
| `admin.list_plugins` | `status`、`limit`、`offset` | 插件标识、显示名、版本、状态、工具数、归属（内置/租户）与工具名清单 |
| `admin.list_tools` | `plugin`、`origin`、`status`、`q`、`limit`、`offset` | 工具名、展示名、来源、有效状态、风险等级与描述 |

**只读**：上传、安装、卸载、上线、下线一概不提供。写操作需要管理员身份，开放给模型等于给它一条改平台配置的通道。

租户恒取自执行器注入的 `ToolInvocationContext.tenant_id`，模型不能用参数指定其它租户；查询前显式进入 `tenant_scope`，分库部署才路由到正确的租户库。查询复用 `PluginService` / `ToolRegistryService`，与 HTTP 端点的过滤口径一致。

- 分页：`limit` 夹在 1–50、`offset` ≥ 0；工具列表走真实分页，还有下一页时尾注给出 `offset`。插件仓库没有分页接口，取全量后内存切片（插件量级是个位数到几十）。
- 非法枚举值（`status` / `origin`）视为未传，而不是让整次查询失败。
- `admin.list_tools` 的 `plugin` 走与 `GET /v1/tools?plugin=` 相同的下钻逻辑（`plugins.tools` 声明）。
- 返回的是**注册表事实**：工具能否被本轮调用还取决于会话 `tool_names` 是否选中它。

---

## 工具清单管理（0.15.0 新增）

列出本租户可见的工具、查看详情，并把工具**下线**或重新**上线**。下线是运维动作而非删除：历史事件与会话配置都不受影响，重新上线即恢复。

工具来源由 `origin` 区分：

| origin | 含义 | 归属租户 | 上线/下线如何落库 |
|---|---|---|---|
| `builtin` | 随代码发布的内置工具，bootstrap 幂等同步 | `__platform__`（所有租户共享同一行） | 写租户级覆盖 `tool_tenant_overrides`，只影响本租户 |
| `external` | 租户上传插件声明的工具 | 租户自己 | 直接改行状态；插件卸载时自动置为 `disabled` |

内置工具的共享性决定了它的下线语义：**一个租户下线内置工具，不会影响其它租户**（单库部署与分库部署都一样）。反过来，平台若把某内置工具的行状态置为 `disabled`，租户无法通过上线接口重新打开——避免绕过平台统一管控。该情况返回 409。

### GET /v1/tools — 列出工具

**查询参数**

| 参数 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `origin` | string | — | `builtin` / `external`；非法值 400 |
| `status` | string | — | `draft` / `active` / `deprecated` / `disabled`；非法值 400 |
| `q` | string | — | 关键字：对 `name` / `display_name` / `description` 做不区分大小写的模糊匹配；通配符按字面处理 |
| `plugin` | string | — | 插件 `manifest_name`：只返回该插件声明的工具。插件下钻用；未知插件返回空 `items` 且 `total` 为 0 |
| `limit` | int | 50 | 1–200 |
| `offset` | int | 0 | ≥0 |

`plugin` 的归属关系取自 `plugins.tools`（工具名数组），作用域含本租户与 `__platform__` 的插件行。因此同一工具可能同时出现在多个插件下——以插件包的声明为准，而非工具自身的归属租户。控制台不把「工具清单」放进左侧导航，而是从「AgentOS 插件」页的「工具数」下钻到本页，父子的包含关系由界面表达。

分页语义：`total` 是应用全部过滤条件（含 `q`）后的总条数，而不是当前页长度——前端据此算总页数。`offset` 超出总数时返回空 `items` 与正确的 `total`。

搜索语义：`q` 先去首尾空白，空串等同未传；`%` 与 `_` 会被转义（`ESCAPE '\'`），因此搜索“`100%`”不会匹配所有工具。过滤条件之间是 AND 关系。

**平台管理员跨租户**

平台管理员（持有 `agentos.platform.manage` scope 或令牌租户为 `__platform__`）可携带 `X-AgentOS-Tenant: <slug>`，把整组端点的作用域切到指定租户——这是控制台查看各租户工具清单的方式。普通租户携带该头返回 403。未携带时作用域为令牌自带租户。

**响应**

```json
{
  "items": [
    {
      "id": "3f1c…",
      "name": "document.chunk_text",
      "display_name": "document.chunk_text",
      "description": "将长文本切分为带重叠的片段",
      "version": "1.0.0",
      "status": "active",
      "origin": "builtin",
      "risk_level": "low",
      "runtime_endpoint": "inprocess://document",
      "owner_tenant_id": "__platform__",
      "visibility": "public",
      "input_schema": {"type": "object", "properties": {"text": {"type": "string"}}},
      "required_scopes": [],
      "available": true,
      "created_at": "2026-10-20T03:00:00+00:00",
      "updated_at": "2026-10-20T03:00:00+00:00"
    }
  ],
  "total": 21
}
```

`status` 是叠加本租户下线覆盖后的**有效状态**；`available` 即 `status == "active"`，两者与模型侧能否注入该工具一致。`owner_tenant_id` 仍是行的真实归属，所以内置工具恒为 `__platform__`，即使本租户已把它下线。

### GET /v1/tools/{tool_id} — 工具详情

返回单个工具，字段同上。不存在或不属于本租户（也不是平台内置）返回 404。

### POST /v1/tools/{tool_id}/disable — 下线

下线后该工具不再进入模型的工具列表，执行期调用也按「不存在」拒绝。返回下线后的工具对象（`status="disabled"`、`available=false`）。

| HTTP | 触发条件 |
|---|---|
| 200 | 下线成功 |
| 404 | 工具不存在或不可见 |
| 409 | 该工具已处于下线状态（重复下线） |

### POST /v1/tools/{tool_id}/enable — 重新上线

内置工具删除本租户的覆盖行；插件工具把行状态改回 `active`。返回上线后的工具对象。

| HTTP | 触发条件 |
|---|---|
| 200 | 上线成功 |
| 404 | 工具不存在或不可见 |
| 409 | 该工具当前未被本租户下线（重复上线），或平台已全局下线该内置工具 |

---

## OS 基座权限：用户 × 内部工具（0.26.0 新增）

AgentOS 自己的权限管理，与 chat-auth 的业务授权无关：chat-auth 决定「这个人能不能进业务系统」，这里决定「这个人发起的会话能不能调用某个插件」。工具不再只是「上线/下线」，还可以按主体逐个授权。整组端点**仅平台管理员可访问，且必须携带 `X-AgentOS-Tenant`**（授权行按租户隔离）：非管理员 403，缺头 400。

判定口径只有一处实现（`grant_authorized_names.sql`），默认拒绝：

```
可用(tool, user) = status='active'
                 ∧ 未被本租户下线（tool_tenant_overrides）
                 ∧ ( visibility='public' ∨ 存在 (tenant_id, user_id, tool_name) 授权行 )
```

授权键是**工具名**而不是工具 id：内置工具重同步、插件升级换 id 后授权依然有效。

判定发生在三处，语义不同：

| 闸门 | 位置 | 超额工具的处理 |
|---|---|---|
| 闸门 1 | `POST /v1/sessions`、`PATCH /v1/sessions/{id}/config` | **整体拒绝**：403，`message` 列出全部未授权工具名，写明先到控制台开通 |
| 闸门 2 | Worker 每轮推理前加载工具定义 | **只过滤**：未授权的工具从本轮工具列表移除，任务继续；撤销后下一轮即失效 |
| 闸门 3 | 工具**真正执行前**（`AuthorizedToolExecutor`） | **整体拒绝**：工具必须仍在会话 `tool_names` 内且仍获授权，否则该次调用记为 FAILED，不产生外部副作用 |

闸门 2 之所以不报错：撤销一个工具不应该让进行中的任务失败。但「模型看不到」不等于「不能执行」——模型幻觉、提示注入、Recovery 重放的历史 `tool_call` 都可能指名一个本轮未注入的工具，因此闸门 3 在执行边界独立复核，与闸门 2 使用同一条判定语句。

### GET /v1/os/tool-grants — 列出授权行

| 参数 | 类型 | 说明 |
|---|---|---|
| `user_id` | string | 只看该用户（可选） |
| `tool_name` | string | 只看该工具（可选） |

```json
{
  "items": [
    {
      "tenant_id": "chatmov-primary",
      "user_id": "c70186af…",
      "tool_name": "ops.get_usage_summary",
      "granted_by": "admin-user-id",
      "reason": "运维排障需要",
      "created_at": "2026-10-28T10:00:00Z"
    }
  ],
  "total": 1
}
```

### POST /v1/os/tool-grants — 授予

请求体 `{"user_id": "...", "tool_name": "ops.get_usage_summary", "reason": "..."}`。幂等：重复授予只刷新 `granted_by` / `reason`。返回授权行，字段同上。

| HTTP | 触发条件 |
|---|---|
| 200 | 授予成功 |
| 400 | 缺少 `X-AgentOS-Tenant` |
| 403 | 非平台管理员 |
| 422 | `user_id` / `tool_name` 为空 |

### DELETE /v1/os/tool-grants — 撤销

查询参数 `user_id` 与 `tool_name` 均为必填。返回 `{"revoked": true|false}`：`false` 表示本来就没有这条授权（不写审计）。撤销是期望状态操作，并发重复撤销不报错。撤销后不影响会话本身，运行时下一轮加载即不再注入该工具。

### PUT /v1/os/tools/{tool_name}/visibility — 调整可见范围

请求体 `{"visibility": "public"|"internal", "reason": "..."}`，返回 `{"tool_name": "...", "visibility": "..."}`。

- `public`：对全体租户用户开放（内置工具缺省值）。
- `internal`：默认不可用，需要逐条授权。

内置工具在注册表里只有 `__platform__` 一行，因此改动对全部租户生效；租户自己插件里的工具只影响该租户。工具不存在或对本租户不可见返回 404；`visibility` 非法值返回 400。

### 审计

每次授予 / 撤销 / 改可见范围都写 `os_tool_grant_audit`，操作人取令牌里的 `user_id`。可见性变更不绑定具体用户（`user_id` 为 null），只记工具名与新旧值。

---

## 人工审批接口（0.28.0 新增骨架；0.38.0 接线生效）

> **状态说明（0.38.0）**：审批闸已接入工具执行链。租户设置 `agentos.approval.policy`（默认 `none`，零影响）控制触发：`high_only` 时 HIGH/CRITICAL 工具在全部授权闸通过后暂停等人批准，`medium_up` 覆盖到 MEDIUM。任务转 `WAITING`、Worker 释放执行槽；`POST /v1/approvals/{id}/decision` 决策与恢复同事务——批准/拒绝后任务自动重投续跑，拒绝的工具调用记 FAILED 并以 `[error]` 反馈给模型。超时（`agentos.approval.timeout_seconds`，默认 900s）由后台扫描迁移 EXPIRED 并重投。同一任务拒绝过同工具后再次调用直接拒绝，不重复弹审批。挂起状态唯一权威是 `approvals.status`（按 `(tenant_id, task_id, tool_call_id)` 关联）；SSE 流推送 `approval_requested` / `approval_decided` 事件。

审批单结构上按 `(tenant_id, task_id, tool_call_id)` 关联，`metadata.tool_name` / `risk_level` 供展示与防重复询问。

### GET /v1/approvals — 列出某 Task 的待审批单

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `task_id` | UUID | 是 | 只返回该 Task 下 `pending` 的单据 |

**响应（200）**：审批单数组，结构见下。

### GET /v1/approvals/{approval_id} — 查询单个审批单

跨租户访问返回 404，不暴露存在性。

**响应（200）**

```json
{
  "id": "...",
  "tenant_id": "acme",
  "task_id": "...",
  "run_id": "...",
  "prompt": "允许执行工具 ops.purge（风险等级 high）？",
  "status": "pending",
  "expires_at": "2026-10-31T10:00:00Z",
  "decided_by": null,
  "decision_reason": null,
  "metadata": { "tool_name": "ops.purge", "risk_level": "high" },
  "created_at": "2026-10-31T09:00:00Z"
}
```

### POST /v1/approvals/{approval_id}/decision — 批准或拒绝

请求体 `{"approved": true, "reason": "运维确认过"}`。

| HTTP | 触发条件 |
|---|---|
| 200 | 决策成功，返回更新后的审批单 |
| 404 | 审批单不存在或不属于当前租户 |
| 409 | 已是终态（重复决策），或缺少决策人身份 |

**已知边界**：批准后不会自动续跑。将来接入时，任务在等待确认期间需要 Task 状态机（`waiting`）与队列重排配合；这些尚未实现——这里不假装它已经可用。

---

## 用量计量接口（0.29.0 新增）

基座只做**计量**，不做**定价**：模型费用直接透传 New API 的权威结算，工具只返回调用次数。业务侧拿这些事实自行决定怎么收费、出账和扣余额——AgentOS 内没有价格表、套餐、余额或账期。

两个端点都需要租户令牌（`Authorization: Bearer <token>`），租户固定取自已认证 Principal，不接受查询参数指定租户。

### GET /v1/usage/summary — 租户用量汇总

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `since` | ISO 8601 | 否 | 窗口起点，缺省为最近 24 小时 |
| `until` | ISO 8601 | 否 | 窗口终点（不含），缺省为当前时间 |
| `model_limit` | int | 否 | 按模型明细最大条数，1–50，缺省 10 |

**响应（200）**

```json
{
  "tenant_id": "acme",
  "since": "2026-10-30T00:00:00Z",
  "until": null,
  "input_tokens": 33911,
  "output_tokens": 9808,
  "total_tokens": 43719,
  "tool_attempts": 12,
  "tool_logical_calls": 10,
  "cost_micro_usd": 3000,
  "cost_usd": 0.003,
  "cost_records": 8,
  "unresolved_cost_records": 1,
  "models": [
    {
      "model_id": "gpt-5.6-sol",
      "input_tokens": 33911,
      "output_tokens": 9808,
      "total_tokens": 43719,
      "cost_micro_usd": 3000,
      "cost_usd": 0.003,
      "unresolved_cost_records": 1
    }
  ],
  "tools": [
    {
      "tool_name": "document.read",
      "attempts": 3,
      "logical_calls": 2,
      "success": 2,
      "failed": 0,
      "unknown": 1
    }
  ]
}
```

口径：

- **模型费用**只累加已由成本对账确认的 `llm_cost` 行；`unresolved_cost_records` > 0 表示窗口内仍有调用未取到费用，金额可能偏低。接口不会把未知费用当作 0。
- **工具次数**：每次执行（尝试）写一条 `tool_call` 记录。`attempts` 是尝试次数，`logical_calls` 是按模型给出的 `tool_call.id` 去重后的逻辑调用次数，`success` / `failed` / `unknown` 是最终判定状态。重试或 Recovery 会让 `attempts` 大于 `logical_calls`——**业务侧自行选择按哪个口径计费**。

### GET /v1/usage/records — 租户用量明细

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `since` | ISO 8601 | 否 | 窗口起点，缺省为最近 24 小时 |
| `until` | ISO 8601 | 否 | 窗口终点（不含） |
| `category` | string | 否 | 用量类别过滤：`llm_input_tokens` / `llm_output_tokens` / `llm_cost` / `llm_cost_unresolved` / `tool_call` / `capability_unit` / `storage_bytes`；非法值 400 |
| `tool_name` | string | 否 | 工具名过滤（仅 `tool_call` 记录） |
| `limit` | int | 否 | 本页最大条数，1–200，缺省 50 |
| `offset` | int | 否 | 偏移量，缺省 0 |

**响应（200）**：按 `occurred_at` 倒序。

```json
{
  "items": [
    {
      "id": "...",
      "category": "tool_call",
      "quantity": 1,
      "model_id": null,
      "unit_cost_micro_usd": 0,
      "cost_micro_usd": 0,
      "correlation_id": "tool:0f0c...",
      "session_id": "...",
      "task_id": "...",
      "run_id": "...",
      "occurred_at": "2026-10-31T09:12:00Z",
      "metadata": {
        "tool_name": "document.read",
        "logical_call_id": "call-1",
        "operation_id": "0f0c...",
        "status": "success",
        "step_index": 0
      }
    }
  ],
  "total": 122,
  "limit": 50,
  "offset": 0
}
```

记录是 append-only 事实，业务侧可据此做增量同步或对账。`correlation_id` 对工具记录形如 `tool:<operation_id>`，任务重试不会把同一次执行重复计入。`summarize_usage` 支持按 `session_id` 收窄（管理面端点使用）。

### GET /v1/usage/quota — 租户配额状态

返回当前租户的配额上限、已用量与剩余量。配额是**套餐能力的执行侧**：AgentOS 只负责按配置拦截，不定价、不扣费。

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `window_hours` | int | 否 | 用量统计窗口，1–24，缺省 1 |

**响应（200）**

```json
{
  "tenant_id": "acme",
  "window_hours": 1,
  "token_used": 43719,
  "token_limit": 2000000,
  "token_remaining": 1956281,
  "tool_calls_used": 12,
  "tool_calls_limit": 500,
  "tool_calls_remaining": 488,
  "inflight_tasks": 3,
  "inflight_tasks_limit": 10,
  "inflight_tasks_remaining": 7,
  "exceeded": false,
  "exceeded_reason": "",
  "checked_at": "2026-11-01T10:00:00Z"
}
```

口径：

- `token_limit` / `tool_calls_limit` / `inflight_tasks_limit` 为 `0` 表示该项不限制，此时对应的 `*_remaining` 为 `null`。
- token 与工具调用按小时窗口从 `usage_records` 聚合，有 60 秒缓存；`inflight_tasks` 直接统计 `tasks` 表未结束的任务（`pending` / `running` / `waiting` / `paused`），跨副本一致。
- `exceeded` 为 `true` 时，`POST /v1/sessions/{id}/tasks` 会返回 429 并带 `Retry-After`；已提交的任务不受影响。
- 本接口只读，不含余额、账单、发票或支付口径。

---

## Skill 管理接口（0.39.0 新增）

Skill 是与 Plugin 平级的第二种能力：Plugin 提供执行能力（工具），Skill 提供专业知识与工作流程。Skill 可以在声明中推荐工具（`tools`），但工具执行权限完全由 Session 的 `tool_names` 与 AuthorizedToolExecutor 决定——**Skill 不是权限凭证**。

生命周期：上传（`upload`，默认 ACTIVE；`AGENTOS_SKILL_REQUIRE_REVIEW=true` 时进入 `pending_review` 需审批）→ 审批（`pending_review → active`）→ 启用/停用（`disabled ↔ active`）。**版本不可变**：同名同版本重复上传返回 409，更新走新版本号。全部端点要求平台管理员（`agentos.platform.manage` scope 或 `__platform__` 租户），权限码 `agentos:api:skill:read` / `agentos:api:skill:update`；`X-AgentOS-Tenant` 头可切换归属租户（缺省平台哨兵 `__platform__`）。

### POST /v1/skills — 上传 manifest

```json
{
  "name": "sql-optimization",
  "display_name": "SQL 慢查询优化指南",
  "description": "面向 PostgreSQL/MySQL 的慢 SQL 诊断与索引设计工作流程",
  "instructions": "# SQL 慢查询优化\n处理用户请求时……",
  "version": "1.0.0",
  "tool_names": ["system.current_time"]
}
```

`instructions` 是 SKILL.md 正文（≤128,000 字符）；`description` 供模型发现（≤2,000 字符）；`tool_names` 仅提示不授权。重复上传（同租户同名同版本）409。

### POST /v1/skills/package/preview 与 /v1/skills/package — zip 包

`multipart/form-data` 上传 Agent Skills 目录格式 zip（`SKILL.md` + YAML frontmatter + `references/`/`assets/`/`scripts/`）。preview 只解析不入库，package 解析后一次入库。顶层目录剥离（GitHub 下载风格）；路径穿越、符号链接、绝对路径拒绝；上限 5 MB / 128 条目 / 单文件 512 KB / 单资源 256,000 字符；`scripts/` 与其它非文本文件忽略（第一版不执行任何脚本）。

### 其余端点

| 方法与路径 | 说明 |
|---|---|
| `GET /v1/skills` | 列出租户（含平台）Skill，`status` 过滤 |
| `GET /v1/skills/{id}` | 查询单个 |
| `GET /v1/skills/{id}/resources` | 资源清单（路径 + content_hash，不含内容） |
| `GET /v1/skills/{id}/resources/{path}` | 读取资源内容 |
| `POST /v1/skills/{id}/approve` | `pending_review → active` |
| `POST /v1/skills/{id}/install` | `draft/disabled → active` |
| `POST /v1/skills/{id}/uninstall` | `active/draft → disabled` |

### Session 绑定与运行时（0.39.0）

`POST /v1/sessions` / `PATCH /v1/sessions/{id}/config` 的 config 新增 `skill_names`（≤32 个）。**写入时锚定版本**：服务端在同一事务内把每个名称解析成当时最新 ACTIVE 行，落进 config 的只读字段 `skills: [{name, version, content_hash}]`。此后该会话的 `skills.load` 按 `(name, version)` 精确加载——管理员上传新版本不影响已锚定会话；锚定行后续被停用仍可加载（存在即可用）；让旧会话升级就 PATCH 配置重新锚定。

运行时注入三个元工具（Session 配了 `skill_names` 才注入）：`skills.search`（轻量索引，只返回 name/version/description）、`skills.load`（按需读正文）、`skills.read_resource`（按需读资源）。候选集与加载范围恒为 Session 配置；TOOL_RESULT 事件 payload 的 `skill` 字段记录 `{name, version?, content_hash[, path]}` 版本锚点，恢复时直接复用已持久化内容。可选 ES 检索（`AGENTOS_SKILL_ES_INDEX_NAME` / `AGENTOS_SKILL_ES_WRITE_INDEX_NAME`，缺省关闭）：配置后 `skills.search` 走 BM25 排序（`ik_max_word`/`ik_smart`），命中名称回 PostgreSQL 取完整对象，ES 故障回落内存匹配。

平台作用域写操作经 Outbox（topic `agentos.skills.sync`）由 Worker 消费者逐租户库复制（重试 3 次后进 DLQ），替代 API 进程内即时扇出；API 启动补偿与新建租户即时同步保留。

---

## 接口变更记录

| 版本 | 日期 | 变更说明 |
|------|------|---------|
| 0.1.0 | 2026-09-27 | 初始版本：健康检查、AgentRun CRUD、AgentStep 创建与列表 |
| 0.2.0 | 2026-09-27 | 步骤四：新增数据库基础设施（无 API 变更） |
| 0.3.0 | 2026-09-27 | 步骤五：Session、Task、SSE 事件流（早期规划的 Agent/AgentVersion 发布层已废弃，产品模型为单一通用 Agent 能力，见 0.27.0） |
| 0.4.0 | 2026-10-12 | 会话附件：`POST /v1/sessions/{id}/attachments` 上传、Task `attachment_ids` 绑定、`AttachmentResponse`、SSE 工具事件 payload 说明 |
| 0.5.0 | 2026-10-13 | **破坏性变更**：附件改为「随任务内联传递、不做存储」。`POST /v1/sessions/{id}/tasks` 变为 `multipart/form-data`（`input_message` + 可重复 `files`）；移除 `POST /v1/sessions/{id}/attachments` 与全部附件 CRUD 端点、`attachment_ids` 字段与 `AttachmentResponse`；附件不再落库/落盘，`AGENTOS_ATTACHMENT_STORAGE_DIR` 失效，`AGENTOS_ATTACHMENT_MAX_BYTES` 改为提交期单文件校验上限 |
| 0.6.0 | 2026-10-14 | 计费上报：新增 `usage_recorded` 事件（每次模型调用的 token + 权威费用，`cost_status` 区分 pending/final）；用量记录改为按 `(tenant_id, correlation_id, category)` 幂等，修复任务重试时的重复计数 |
| 0.6.0 | 2026-10-13 | 新增平台设置接口：`GET/PUT /v1/settings`、`GET /v1/settings/{key}`，`If-Match` 乐观并发（409），写入含审计与跨进程失效广播；提交期附件准入由本租户设置决定（扩展名/大小），`attachment.max_bytes`、`attachment.allowed_extensions`、`attachment.native_images_enabled` 可运行期修改（值域为 Catalog 子集） |
| 0.7.0 | 2026-10-13 | 设置默认值下沉到配置文件：`GET /v1/settings` 的 `source` 由 `catalog` 改为 `default`，值来自 `.env`（`AGENTOS_ATTACHMENT_MAX_BYTES` / `AGENTOS_ATTACHMENT_ALLOWED_EXTENSIONS` / `AGENTOS_ATTACHMENT_NATIVE_IMAGES_ENABLED`）；数据库无对应行时以文件默认为有效值，DB 丢失也可兜底；`.env` 越界（Catalog 之外扩展名）在进程启动即失败 |
| 0.8.0 | 2026-10-15 | 基础设施加固（无 API 变更）：引入版本化迁移（`scripts/migrate.py`，`schema_migrations` 版本表）；15 张业务表启用 PostgreSQL RLS 行级安全（fail-closed 多租户隔离），生产环境要求应用角色为非超级用户并配置 `AGENTOS_CONTROL_DATABASE_URL` 控制通道 |
| 0.8.1 | 2026-10-15 | 对账失败收敛：`usage_recorded` 新增 `cost_status="unresolved"` 终态（对账窗口内未取到权威费用时补发，费用显式未知不伪造）；账本写入 `llm_cost_unresolved` 终态标记，消除永久 pending；新增 `AGENTOS_COST_RECONCILIATION_WINDOW_SECONDS`（缺省 1800 秒） |
| 0.9.0 | 2026-10-15 | 可观测性：新增 `GET /metrics`（Prometheus 文本格式，零依赖）：HTTP 请求计数/延迟/进行中 + Outbox 积压、Task 状态、对账 pending/unresolved、近 24h token 与费用投影；业务段抓取失败仅丢段不 500 |
| 0.9.1 | 2026-10-15 | 入口限流：每租户令牌桶（`AGENTOS_RATE_LIMIT_PER_MINUTE` / `AGENTOS_RATE_LIMIT_BURST`，缺省关闭），按已验证租户限流，超限 429 `RATE_LIMITED` + `Retry-After` |
| 0.10.0 | 2026-10-15 | 分层存储（无接口签名变更）：`agent_events` / `usage_records` 改为按月原生分区（`PARTITION BY RANGE (occurred_at)`）；计费幂等改由不分区全局小表 `usage_idempotency_keys(tenant_id, correlation_id, category)` 承担（分区表无法承载跨时间的唯一仲裁）；新增全租户独立库分库路由（`AGENTOS_TENANT_DATABASE_URL_TEMPLATE`，留空 = 单库兼容模式）与 `AGENTOS_TENANT_POOL_CACHE_SIZE` / `AGENTOS_TENANT_POOL_IDLE_SECONDS`；控制面（Outbox/Recovery/对账/租约/分区维护）与 `GET /metrics` 业务投影改为逐租户库扇出聚合；新增 `AGENTOS_PARTITION_CREATE_AHEAD_MONTHS` / `AGENTOS_EVENT_RETENTION_DAYS` / `AGENTOS_USAGE_RETENTION_DAYS` / `AGENTOS_USAGE_IDEMPOTENCY_RETENTION_DAYS` |
| 0.11.0 | 2026-10-17 | 平台管理域：新增租户管理（`GET/POST /v1/tenants`、`GET /v1/tenants/{id}`、`POST /v1/tenants/{id}/suspend|reactivate`、`DELETE /v1/tenants/{id}`，软删除、slug 冲突 409，配置分库模板时创建即建库）；数据监控摘要 `GET /v1/admin/metrics-summary`；运行监控 `GET /v1/admin/sessions|tasks|runs`（分页 items/total）；事件查询 `GET /v1/admin/events`（payload 预览 ≤512 字符）与 `GET /v1/admin/events/{id}`（payload 原样）；`/v1/settings` 支持平台管理员 `X-AgentOS-Tenant` 头切换目标租户。平台管理员判定：scopes 含 `agentos.platform.manage` 或令牌租户为 `__platform__`；非平台管理员携带该头一律 403，需租户作用域的端点缺头 400 `VALIDATION_ERROR` |
| 0.12.0 | 2026-10-17 | 产物（模型写出的文件）：新增 `GET /v1/sessions/{id}/tasks/{id}/artifacts`（列出 Task 产出文件）与 `GET /v1/sessions/{id}/artifacts/{id}/content`（读取/下载字节，`download` 参数切换 inline/attachment）；新增内置工具 `document.write_text`（md/txt/json/csv/html）与 `document.write_docx`；新增配置 `AGENTOS_ARTIFACT_STORAGE_DIR`，落盘路径 `root/<tenant>/<task>/<artifact_id>.<ext>`，`storage_uri` 不对外暴露 |
| 0.12.1 | 2026-10-18 | 新增内置工具 `document.write_pdf`：模型把 Markdown 风格文本渲染为带中文字体的 .pdf（reportlab；Windows 优先 simhei 等 TTF，缺失时回落 STSong-Light CID 字体）。用户要求 PDF 时模型不再退化为写 HTML。会话配置新增 `PATCH /v1/sessions/{id}/config` 更新运行配置（仅 IDLE，老会话补齐新工具） |
| 0.12.2 | 2026-10-19 | `event: delta` 实时增量中继从 Redis 迁到 RabbitMQ topic 交换机 `agentos.stream`（帧不持久化、订阅端排他队列自动删除）。Redis 在本项目是可选件，宕机曾导致流式静默退化为 15 秒轮询；RabbitMQ 是任务执行硬依赖，中继改挂其后流式不再被可选组件阻断。接口帧格式不变 |
| 0.13.0 | 2026-10-19 | 基座排障两条入口：内置插件 `com.chatmov.builtin.ops` 提供 `ops.list_sessions` / `ops.list_tasks` / `ops.list_failed_tasks` / `ops.list_runs` / `ops.list_events` / `ops.get_event` 六个只读工具（租户取自调用上下文）；新增 `POST /v1/mcp`（MCP Streamable HTTP，无状态），以平台管理员令牌 + `X-AgentOS-Tenant` 头暴露同一组工具（租户只来自请求头，参数不可指定）。两条入口共用 `application/observability_service.py`，分页与时间参数口径一致。`mcp` 为可选依赖（`pip install -e ".[mcp]"`），未安装则端点不注册 |
| 0.14.0 | 2026-10-20 | 排障与工具链收口。① 新增内置工具 `ops.get_usage_summary`（`since` / `model_limit`），直接聚合 `usage_records` 返回 token、费用与按模型明细，未取到权威费用的调用计入 `unresolved_cost_records` 而非按 0 处理；`ops.*` 共七个。② MCP 新增**租户自助模式**：持 `agentos.observability.read` 的租户机器令牌读自己租户数据，无需 `X-AgentOS-Tenant`；携带该头一律 403（数据范围固定为令牌租户）。平台管理员模式不变。③ 机器令牌身份 claim 对齐：AgentOS 读 `is_machine`，chat-auth 的 `machineTokenCustomizer` 已写入该 claim（此前仅靠 `app_id` 推断）。④ JWKS 密钥轮换自愈：验证时命中未知 `kid` 会强制重取一次 JWKS 再验，消除轮换窗口（缓存 TTL 内）内全部合法令牌被拒的问题。⑤ 外部 `grpc://` 插件工具现在真正可执行：Worker 装配 `RuntimeToolExecutor` + `GrpcChannelManager`，此前恒用 `InProcessToolExecutor`。⑥ 上传插件的 `tool_definitions` 不再丢弃 `input_schema`/`output_schema`，模型可见真实参数结构。⑦ 工具 `required_scopes` 在调用期强制校验（缺失即 `ToolAuthorizationError`），上传插件工具不再硬编码低风险等级。 |
| 0.15.0 | 2026-10-20 | 工具清单管理：新增 `GET /v1/tools`（按 `origin`/`status` 过滤、分页）、`GET /v1/tools/{id}`、`POST /v1/tools/{id}/disable`、`POST /v1/tools/{id}/enable`。工具新增 `origin` 字段区分 `builtin`（随代码发布、行属 `__platform__`、所有租户共享）与 `external`（租户上传插件声明）。`ToolStatus.DISABLED` 由终态改为可逆（`Tool.enable` 恢复 `active`）。租户下线内置工具落在新表 `tool_tenant_overrides`（迁移 0012），只影响本租户且不改共享行；平台全局下线后租户不能单方面恢复（409）。工具列表与 `status` 过滤均返回叠加覆盖后的有效状态，`required_scopes` 一并返回 |
| 0.16.0 | 2026-10-20 | 工具清单支持关键字搜索与完整分页：`GET /v1/tools` 新增 `q`（匹配 `name`/`display_name`/`description`，通配符按字面转义），`total` 为应用全部过滤条件后的总条数。`/v1/tools` 整组端点支持平台管理员通过 `X-AgentOS-Tenant: <slug>` 跨租户操作（普通租户携带 403），控制台据此管理各租户工具；此前该路由固定使用令牌租户 |
| 0.17.0 | 2026-10-20 | 插件与工具父子关系：`GET /v1/tools` 新增 `plugin` 参数（插件 `manifest_name`，只返回该插件在 `plugins.tools` 里声明的工具）。修复内置插件声明漂移——代码新增工具时已安装插件只补注册表、不更新 `plugins.tools`，导致按插件下钻漏工具（`document.*` 7 个、`ops.*` 7 个）；`plugin_upsert.sql` 的冲突分支此前也不更新 `tools`/`manifest_hash`，一并修正。API 进程启动时除控制库外也逐租户库执行内置插件引导，避免单独重启 API 后租户库声明陈旧 |
| 0.18.0 | 2026-10-20 | **安全修复**：`/v1/plugins` 整组端点（上传/安装/卸载/列表/详情）此前**无任何认证**，且租户缺省为 `__platform__`，任何能连通 API 端口的请求都能上传或卸载平台级插件。现要求平台管理员令牌（`agentos.platform.manage` scope 或 `__platform__` 租户），普通租户 403，无令牌 401；作用域缺省为平台哨兵（保持原有归属语义），带 `X-AgentOS-Tenant` 时切换为目标租户 |
| 0.19.0 | 2026-10-20 | 管理面只读子集做成内置插件 `com.chatmov.builtin.admin`，新增 `admin.list_plugins` / `admin.list_tools` 两个只读工具，让会话里的模型能回答「装了哪些插件、某插件含哪些工具、某工具是否可用」。租户取自调用上下文（参数不可指定），查询复用 `PluginService` / `ToolRegistryService`，与 HTTP 端点同口径；不含上传/安装/卸载/上下线。内置工具总数 21 → 23 |
| 0.20.0 | 2026-10-20 | zip 插件包上传：新增 `POST /v1/plugins/package/preview`（只解析、不入库）与 `POST /v1/plugins/package`（解析 → 入库 → 默认直接安装）。包内只需 `plugin.json`（或 `manifest.json`）声明清单，工具可内联或放 `tools/*.json`；包只承载声明，不落盘、不执行其中代码。上限 5 MB / 256 条目 / 单条目 1 MB，拒绝符号链接与路径穿越。`PluginResponse` 新增 `builtin` 字段，内置判定由「平台租户」收敛为「平台租户且清单名以 `com.chatmov.builtin.` 开头」——修复管理员通过 zip 上传的第三方插件被误标内置、无法卸载的问题 |
| 0.21.0 | 2026-10-21 | **分库修复**：平台作用域上传 / 安装 / 卸载插件后，控制库的插件与工具会幂等复制进每个租户库（行 id 不变，内置插件除外），新建租户库时同步；API 启动时补一次历史数据。此前工具可见性 SQL（`tenant_id IN (租户, '__platform__')`）只在单库内成立，租户库没有这些行，会话的工具清单里根本没有刚装插件的工具，模型也就无从调用。单库部署行为不变 |
| 0.22.0 | 2026-10-22 | 新增 `GET /v1/sessions/{session_id}/events/history`：一次性返回会话已落库事件（JSON 数组，支持 `after_sequence` 增量），与 SSE 共用同一份事件与字段结构，供控制台从事实源重建历史对话。上下文重建同时修复两处缺陷：失败任务的工具过程不再进入后续上下文（避免上万字工具输出挤掉用户提问），预算裁剪改为从用户轮次切分而非从头部丢弃消息组 |
| 0.23.0 | 2026-10-22 | **上下文体积治理**。① `ops.list_events` / `ops.list_tasks` / `ops.list_failed_tasks` 默认只返回 ID、状态、时间与错误摘要，不再回传 payload 正文与输入/输出预览（分别用 `include_payload` / `include_preview=true` 显式开启）；`GET /v1/admin/events` 每项新增 `payload_size`（payload 全文字符数），不取正文也能判断哪条需要 `ops.get_event` 细看。② `document.read_attachment` 新增 `mode`（`outline` 默认 / `section` / `range` / `full`）与 `heading` / `offset` / `max_chars`：默认只返回文档概况、章节目录与 800 字开头，长文档按章节或区间二次读取。③ 新增分块写入工具 `document.write_start` / `document.write_append` / `document.write_finalize`，长文档分段写入后由 `finalize` 统一生成，事件里不再出现整篇正文。④ 上下文投影：已完成的工具组超过预算四分之一时，长参数与长结果在**派生上下文**中压缩为带原长的摘要（`tool_call_id` 与协议配对不变），事件库原始记录不受影响 |
| 0.24.0 | 2026-10-23 | **上下文正确性修复**（无接口签名变更）。① Session `instructions` 现在真正发给模型：它作为首条 `system` 消息进入每轮上下文（此前它被后续消息列表整体覆盖，模型从未收到）。② 附件清单改为**每轮注入**并插在最后一条用户消息之后：此前只在首轮注入，模型第一次工具调用后即丢失其余附件 ID，一次提交多个文件时只有第一个能被读取。③ 上下文投影的工具结果改为**保留首尾**（开头 400 + 结尾 120 字符，中间标注省略量与原长），此前只留开头会丢掉结构化结果的状态、`artifact_id` 与文档结论；多组中等体积工具结果累积超预算时改为统一压缩而非整组丢弃，整段历史得以保留 |
| 0.25.0 | 2026-10-23 | **上下文压缩语义化改造**（无 HTTP 接口签名变更，`runtime_policy` 字段集合扩展）。① 删除全部首尾投影、中段省略与静默整轮裁剪：未达软阈值时被选中的消息一律原文发送，超预算直接返回明确的上下文压缩失败，不再有损兜底。② 达到软阈值时改用便宜模型生成**累积摘要**（输入为上一条 `CONTEXT_COMPACTED` 的摘要 + 其后的完整中间历史），摘要必须满足五节 Markdown 格式并受 `max_tokens` / `max_chars` 硬限制，空、超长、格式不合格、`finish_reason=length` 与可重试 Provider 错误重试有限次后显式失败。③ 窗口改为 token 模型：新增 `context_window_tokens` / `context_output_reserve_tokens` / `context_safety_margin_tokens` / `context_compression_trigger_ratio` / `context_compression_target_ratio` / `context_recent_tokens` / `context_summary_*` / `context_compression_max_attempts`，旧 `context_max_tokens` 折算兼容；Worker、Console、Session 共用 `parse_runtime_policy()` 校验，非法配置在写入时即 409。④ 检索新增 `min_sequence` 下界，向量与 BM25 不再召回已被最新摘要覆盖的事件。⑤ 压缩事件提交后才能在下一轮读到；压缩失败时 Task 以明确的 `error_message` 终止，不再以「执行异常」泛化，也不会调用主模型继续回答 |
| 0.26.0 | 2026-10-28 | **OS 基座权限**（AgentOS 自己的工具授权，与 chat-auth 业务授权无关）。工具新增 `visibility`（`public` / `internal`，迁移 0013）；`internal` 工具默认拒绝，需 `os_tool_grants` 中存在 `(tenant_id, user_id, tool_name)` 授权行。判定唯一实现为 `grant_authorized_names.sql`，两道闸门共用：会话创建/更新配置超额**整体 403** 并列出未授权工具名；Worker 每轮加载工具定义时**只过滤不报错**，撤销后下一轮即失效。新增管理端点 `GET/POST/DELETE /v1/os/tool-grants` 与 `PUT /v1/os/tools/{tool_name}/visibility`（仅平台管理员 + `X-AgentOS-Tenant`，变更写 `os_tool_grant_audit`）。分库部署须 `migrate.py upgrade --all-tenants` 逐租户库应用迁移 |
| 0.27.0 | 2026-10-31 | **文档清理**（无代码变更）：删除已废弃的 `/v1/agents` 整组章节（Agent 创建/列表/查询/状态、AgentVersion 创建与发布、`AgentResponse` / `AgentVersionResponse`）。AgentOS 的产品模型是**单一通用 Agent 能力**——Session 直接承载 `instructions` / `model_config` / `tool_names` / `runtime_policy`，不设 Agent 与版本发布层。`POST /v1/sessions` 请求体示例同步移除 `agent_id` / `agent_version_id`，并补上真实的 `model_config` / `tool_names` / `runtime_policy` 字段 |
| 0.28.0 | 2026-10-31 | **安全与一致性修复**。① 工具执行边界新增授权复核（闸门 3）：`RuntimeToolExecutor` 执行前校验工具仍在会话 `tool_names` 内且仍获授权，未授权即记 FAILED、不产生外部副作用——注入过滤只决定"模型看不看得见"，不能当作执行许可。② 租户 `suspended`/`deleted` 现在真正拦截业务接口（会话/任务/运行/产物/设置/审批一律 403），平台管理接口不受影响以便恢复租户；注册表缺行按可用处理。③ 路由层 `HTTPException` 与 DTO 校验失败统一为 `{code,message,request_id}`，此前返回 `{"detail":...}`。④ `runtime_policy.max_tokens_per_step` 真正下发为请求 `max_tokens`（`model_config.max_tokens` 显式值优先）；`context_compression_target_ratio` 生效（保留的最近窗口不得超过摘要目标体积）。⑤ PolicyEngine 与 QuotaService 接入执行链：工具不可用或租户配额耗尽时拒绝执行。`risk_level` **不参与准入判定**——工具能否调用只由可见范围与用户授权决定。新增 `GET /v1/approvals`、`GET /v1/approvals/{id}`、`POST /v1/approvals/{id}/decision` 与 `approvals` 表，但当前**没有生产者**（保留给后续交互式确认流程，查询恒为空）。⑥ 新增 `GET /v1/tenants/{id}/export`（只读导出）与 `DELETE /v1/tenants/{id}/purge`（永久删除，需先软删除且 confirm 匹配 slug） |
| 0.29.0 | 2026-10-31 | **用量计量接口**。新增 `GET /v1/usage/summary`（token 合计 + New API 权威费用 + 按模型明细 + 按工具次数）与 `GET /v1/usage/records`（用量明细分页，支持 `category` / `tool_name` 过滤）。基座只计量不定价：模型费用透传 New API 结算结果，工具只返回 `attempts` / `logical_calls` / `success` / `failed` / `unknown`，不含任何金额。工具调用现在真正写入执行链：每次执行（尝试）在工具结果事件的同一事务内写一条 `tool_call` 用量记录，`correlation_id=tool:<operation_id>` 保证重试不重复计数，`metadata.logical_call_id` 保留模型给出的 `tool_call.id` 以便业务侧去重。`summarize_usage` 增加 `until` 上界 |
| 0.30.0 | 2026-11-01 | **日志监控用量字段**。`GET /v1/admin/events` 每项新增 `usage`（`cost_micro_usd` / `cost_status` / 输入输出 token / `model_id` / `tool_name` / `tool_status` / `operation_id` / `request_id`），由列表 SQL 从 payload 的既有字段安全提取（非法数字按 NULL 处理，任务失败事件的 `error` 不会被当成工具状态）；`GET /v1/admin/events/{id}` 同样返回 `usage`。新增 `GET /v1/admin/usage-summary`（平台管理员 + `X-AgentOS-Tenant`，可按 `session_id` 收窄），供控制台日志监控页显示当前会话/窗口的 token、New API 权威费用与工具调用次数。`summarize_usage` / `summarize_tools` 支持 `session_id` 过滤 |
| 0.31.0 | 2026-11-01 | **日志可读性**。`GET /v1/admin/events` 每项新增 `task_id` / `task_status` / `task_error`（LEFT JOIN `tasks`，直接回答「这个请求成功了吗」）与 `tool`（`model_response` 列出工具调用及参数，`tool_result` 给出工具名+返回内容，`tool_error` 给出错误；`tool_result` 的 `status` 明确为 `success`）。`GET /v1/admin/events/{id}` 同步返回这三组字段。列表仍不返回 payload 正文：工具参数与输出在库端截断（输出 800 / 错误 300 字符） |
| 0.32.0 | 2026-11-01 | **每工具调用序号**。`GET /v1/admin/events` 的 `tool.call_ordinal` 给出该工具在本次请求内的第几次调用（窗口函数按 `task_id, tool_name` 编号，从 1 开始，跨分页一致）；`GET /v1/admin/events/{id}` 在会话事件上复算同一序号。`GET /v1/admin/usage-summary` 与 `GET /v1/usage/summary` 的 `tools` 已按工具给出 `attempts` / `logical_calls` / `success` / `failed` / `unknown`，可直接回答「每个工具各被调用了多少次」 |
| 0.33.0 | 2026-11-01 | **详情页按请求统计工具**。`GET /v1/admin/events/{id}` 新增 `task_tools`（本次请求里每个工具各被调用的次数、成功/失败/未知）与 `task_tool_total`，数据来自同一会话事件，不额外查库；顶部聚合面板与控制台页面同时收敛，工具统计改为「点开某条日志看本次请求」 |
| 0.34.0 | 2026-11-01 | **商业化三项补齐**。① 插件生产级治理：上传/安装校验 `entry_endpoint` scheme 白名单（`inprocess` 仅平台租户）、拒绝本机/私网/元数据地址（可用 `AGENTOS_PLUGIN_ENDPOINT_ALLOWLIST` 放行）、声明上限（工具 64 / schema 32 KiB / scopes 64 等）、安装前重算 `manifest_hash` 防篡改；新增 `POST /v1/plugins/{id}/approve` 与 `AGENTOS_PLUGIN_REQUIRE_REVIEW` 审核流，上传者写入 `signed_by` / `uploaded_by`。② 运行参数与批量输入商业级上限：`runtime_policy` 的步数、单步 tokens、工具超时、上下文窗口/摘要/检索参数都有领域层上限（越界 422），Session 的 `instructions` / `title` / `tool_names` 与任务分页参数同样受限。③ 套餐配额闭环：新增 `GET /v1/usage/quota`；`quota.token_limit_per_hour` / `quota.tool_calls_limit_per_hour` / `quota.max_inflight_tasks` 三个租户设置键（0 表示不限制），超限提交返回 429 + `Retry-After`；在途任务数直接统计 `tasks` 表未结束任务，跨副本一致，不使用进程内信号量 |
| 0.35.0 | 2026-11-24 | **外部插件改用 MCP 协议**（破坏性变更）。删除自研 capability gRPC 执行链（`GrpcToolWorkerExecutor` / `GrpcChannelManager` / `ExecutionCapability` / `AGENTOS_CAPABILITY_SIGNING_SECRET`），外部插件的 `entry_endpoint` 改为 **MCP Streamable HTTP 地址**（`http(s)://`），Worker 用标准 MCP 客户端完成 `initialize` → `tools/call`。插件安装时连服务端 `tools/list` 拉取真实工具定义写入 `tool_registry`，manifest 无需再声明工具；发现结果记录在 `plugin.metadata.discovered_tools`，卸载据此下线工具。需要鉴权的服务端可配置 `metadata.mcp_headers`。scheme 白名单收敛为 `inprocess://` / `http(s)://`；`inprocess://` 内置工具与全部授权闸门不变 |
| 0.36.0 | 2026-11-25 | **MCP 会话连接池**。Worker 内新增进程级 `McpConnectionPool`，按 `(endpoint, mcp_headers)` 复用已握手的会话：无池时一次 `tools/call` 产生四个 HTTP 请求（`initialize` / `notifications/initialized` / 调用 / SDK 校验 `outputSchema` 补发的 `tools/list`），复用后稳态只发一个。默认 64 条上限，空闲 120 秒回收，断连会话在下一次调用就地替换；不同凭据不共享会话。插件安装时的 `tools/list` 发现也可复用同一池 |

| 0.37.0 | 2026-12-03 | **工具执行链更名**（内部重构，接口与行为不变）。① 删除 domain 层无消费方的死协议 `ToolExecutor`（旧 `operation_id` 版签名），接口裸名让给真正被 Loop 依赖的端口：原 `ToolExecutorPort` 更名 `ToolExecutor`。② 原 `RuntimeToolExecutor` 更名 `AuthorizedToolExecutor`（文件随类改名 `authorized_tool_executor.py`），名称直说其职责——执行前校验会话范围、授权快照与权限快照。`EndpointToolExecutor` / `McpToolExecutor` / `InProcessToolExecutor` 不变 |

| 0.38.0 | 2026-12-04 | **工具执行审批（human-in-the-loop）**。高危工具执行前等人批准，类 Codex 的「危险操作先停下来问人」。① 触发：租户设置 `agentos.approval.policy`（`none` 默认 / `high_only` / `medium_up`）与 `agentos.approval.timeout_seconds`（默认 900s）；审批闸在全部授权闸之后执行，不给无权调用创建审批单。② 挂起：命中审批的工具调用 Operation 保持 PENDING、写 `approval_requested` 事件，Task/Session 转 `WAITING`、Worker 释放执行槽；等待期任务排除出 RecoveryScanner（不再被当僵死重跑），liveness 由决策接口与过期扫描驱动。③ 恢复：`POST /v1/approvals/{id}/decision` 决策与重投同一事务（CAS `recovery_generation+1`，EXECUTE 消息按 `execute:{task}:{gen}` 幂等键防撞键）；重投后从 pending tool_call 断点续跑，已批准的执行、未批准的继续挂起、被拒/过期的记 FAILED 并以 `[error] approval_denied` 反馈给模型（任务不终止，模型可改道）。④ 防骚扰：同一任务拒绝过同工具后再次调用直接拒绝。⑤ 迁移 0023：approvals 加 `tool_call_id` 列与索引、`idx_tasks_recovery_claim` 收窄排除 waiting。已知限制：`WAITING` 期间 Session 配置不可修改（现有 IDLE-only 锁沿用）；前端审批卡片另行提交 |

| 0.39.0 | 2026-12-05 | **Skill 管理与治理补强**。① 新增 `/v1/skills` 整组接口（manifest 上传、zip 包预览/上传、审批、启停、资源读取），平台管理员 + 权限码 `agentos:api:skill:read/update`；包格式 Agent Skills 目录（SKILL.md frontmatter + references/assets），只解析不执行脚本，zip 炸弹/路径穿越/符号链接设卡。② Session config 新增 `skill_names`（≤32）与只读回显 `skills`：写入时锚定最新 ACTIVE 行的 `{name, version, content_hash}`，运行时 `skills.load`/`skills.read_resource` 按锚定版本精确加载（停用不影响已锚定会话），TOOL_RESULT 事件 `skill` 字段带版本锚点——上传新版本不再影响恢复中的旧会话。③ 运行时元工具 `skills.search/load/read_resource` 渐进加载；可选 ES BM25 检索（`AGENTOS_SKILL_ES_INDEX_NAME`/`_WRITE_INDEX_NAME` 缺省关闭），ES 故障回落内存匹配。④ 平台传播改走 Outbox（topic `agentos.skills.sync`，Worker 消费者逐租户库复制、3 次重试后 DLQ），替代 API 进程内即时扇出。⑤ 包 hash 覆盖完整 manifest（display_name/description/tool_names 在内），manifest 直传与 zip 解析同一口径。⑥ 治理上限：正文 128,000 字符、资源 64 个 × 256,000 字符、包 5 MB / 128 条目 / 单文件 512 KB；`AGENTOS_SKILL_REQUIRE_REVIEW` 审核开关 |
