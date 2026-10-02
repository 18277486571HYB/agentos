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
