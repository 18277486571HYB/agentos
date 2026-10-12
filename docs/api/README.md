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
| 401 | `UNAUTHENTICATED` | Bearer Token 缺失、无效或已过期 |
| 403 | `FORBIDDEN` | Token 有效但权限不足 |
| 404 | `NOT_FOUND` | 资源不存在或跨租户访问 |
| 409 | `RUN_ALREADY_TERMINAL` | 尝试迁移已处于终态的 Run |
| 409 | `RUN_NOT_ACTIVE` | 向终态 Run 追加步骤 |
| 409 | `CONFLICT` | 资源冲突（slug 重复、版本号冲突等） |
| 503 | — | 数据库连接尚未就绪 |
| 500 | `INTERNAL_ERROR` | 服务器未处理异常（详情不对外暴露） |

---

## 运维接口

### GET /health

健康检查，供负载均衡和 K8s 存活探针使用，无需认证。

**响应示例（200）**

```json
{
  "status": "ok",
  "version": "0.1.0"
}
```

---

## AgentRun 接口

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

## Agent 管理接口（步骤五新增）

### POST /v1/agents — 创建 Agent

创建租户内的新 Agent，初始状态为 `draft`。

**请求体**

```json
{
  "name": "视频导演 Agent",
  "slug": "video-director",
  "description": "根据剧本生成分镜和视频"
}
```

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `name` | string | 是 | 显示名称，1~256 字符 |
| `slug` | string | 是 | URL 安全短标识，租户内唯一，1~128 字符 |
| `description` | string | 否 | 描述，默认空字符串 |

**响应（201）**：`AgentResponse`，见下方响应结构。

---

### GET /v1/agents — 列出 Agent

列出租户下所有 Agent，可按状态过滤，按 `created_at` 降序。

**查询参数**

| 参数 | 类型 | 说明 |
|------|------|------|
| `status` | string \| null | 可选，过滤状态：draft / active / archived |

**响应（200）**：`AgentResponse` 数组。

---

### GET /v1/agents/{agent_id} — 查询 Agent

**路径参数**

| 参数 | 类型 | 说明 |
|------|------|------|
| `agent_id` | UUID | Agent 唯一标识 |

**响应（200）**：`AgentResponse`。

---

### PATCH /v1/agents/{agent_id}/status — 更新 Agent 状态

**路径参数**

| 参数 | 类型 | 说明 |
|------|------|------|
| `agent_id` | UUID | Agent 唯一标识 |

**请求体**

```json
{ "status": "active" }
```

**AgentStatus 状态机**

```
draft → active
active → archived
```

归档（`archived`）是终态，不可再次迁移，返回 409 `CONFLICT`。

---

### POST /v1/agents/{agent_id}/versions — 创建 AgentVersion

**路径参数**

| 参数 | 类型 | 说明 |
|------|------|------|
| `agent_id` | UUID | 归属 Agent |

**请求体**

```json
{
  "instructions": "你是一个视频导演助手...",
  "model_config": { "provider": "anthropic", "model": "claude-opus-5-5" },
  "tool_names": ["video.generate"],
  "skill_names": []
}
```

**响应（201）**：`AgentVersionResponse`，`published` 为 `false`。

---

### POST /v1/agents/{agent_id}/versions/{version_id}/publish — 发布 AgentVersion

将指定版本标记为已发布，配置锁定不可修改。

**响应（200）**：`AgentVersionResponse`，`published` 变为 `true`。

---

### AgentResponse 结构

```json
{
  "id": "...",
  "tenant_id": "tenant-abc",
  "name": "视频导演 Agent",
  "slug": "video-director",
  "description": "根据剧本生成分镜和视频",
  "status": "draft",
  "created_at": "2026-09-27T10:00:00Z",
  "updated_at": "2026-09-27T10:00:00Z"
}
```

---

### AgentVersionResponse 结构

```json
{
  "id": "...",
  "agent_id": "...",
  "tenant_id": "tenant-abc",
  "version_number": 1,
  "instructions": "你是一个视频导演助手...",
  "model_config": { "provider": "anthropic", "model": "claude-opus-5-5" },
  "tool_names": ["video.generate"],
  "skill_names": [],
  "published": false,
  "created_at": "2026-09-27T10:00:00Z"
}
```

---

## Session 与 Task 接口（步骤五新增）

### POST /v1/sessions — 创建 Session

**请求体**

```json
{
  "agent_id": "550e8400-...",
  "agent_version_id": "661f9511-...",
  "title": "2026年Q3广告片制作"
}
```

**响应（201）**：`SessionResponse`。

---

### POST /v1/sessions/{session_id}/tasks — 提交 Task

向 Session 提交一条任务消息。Session 必须处于 `idle` 状态，否则返回 409。

**请求体**

```json
{
  "input_message": "帮我生成一个30秒的视频脚本"
}
```

**响应（202）**：`TaskResponse`，`status` 为 `pending`，`id` 供后续 SSE 订阅使用。

---

### GET /v1/sessions/{session_id}/events — SSE 事件流

订阅 Session 的事件流。使用 `Last-Event-ID` 请求头断线重连，服务端补发丢失事件。

**响应（200）**：`text/event-stream`。

- `event: agent_event` 是可重放的 EventStore 事实事件，携带 `id`（session sequence）和 `data`（JSON），可通过 `Last-Event-ID` 续传。
- `event: delta` 是实时模型增量，不带 `id`，通过 Redis 尽力推送，不参与重放。其 `data` 结构为：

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

`kind` 为 `reasoning` 或 `content`。`stream_start`、`stream_end` 和 `delta_reset` 也使用 `event: delta`，客户端应按 `data.event` 处理：流式失败收到 `delta_reset` 后清除当前未完成文本，最终完整回答仍以 `agent_event` 的 `model_response` 为准。Redis 不可用时，接口自动退化为 EventStore 轮询，任务和最终响应不受影响。

---

## 接口变更记录

| 版本 | 日期 | 变更说明 |
|------|------|---------|
| 0.1.0 | 2026-09-27 | 初始版本：健康检查、AgentRun CRUD、AgentStep 创建与列表 |
| 0.2.0 | 2026-09-27 | 步骤四：新增数据库基础设施（无 API 变更） |
| 0.3.0 | 2026-09-27 | 步骤五：Agent 管理、AgentVersion 发布、Session、Task、SSE 事件流 |
