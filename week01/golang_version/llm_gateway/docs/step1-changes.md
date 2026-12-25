# 第 ① 步变更说明：配置 + 契约 + 去 DB 依赖

- 项目：`week01/golang_version/llm_gateway`（Kratos v3 脚手架）
- 对应计划：README「六、建议落地顺序」第 ① 步
- 目标：在不写业务逻辑的前提下，把「对外契约、模型配置、可启动的最小骨架」准备好，为第 ② 步协议适配器铺路
- 状态：已完成并验证；Go 版网关可在没有 MySQL 的情况下启动，HTTP 8000 / gRPC 9000 正常监听

## 一、改了什么

### 1. 对外契约（proto）

| 文件 | 类型 | 说明 |
|---|---|---|
| `api/gateway/v1/gateway.proto` | 修改 | 从空壳 `message LLMRequest {}` 扩展为完整契约：`GatewayService` 五个 RPC + 全部消息类型 |
| `api/gateway/v1/error_reason.proto` | 新增 | 统一错误码枚举 `ErrorReason`，19 个错误码，对齐 Python 版 `ERROR_CATALOG` |
| `api/gateway/v1/gateway*.pb.go`、`error_reason.pb.go` | 生成 | `make api` 产物，未手改 |
| `openapi.yaml` | 生成 | 随 proto 重新生成，新增网关接口定义 |

`GatewayService` 的 RPC 与 HTTP 路由：

| RPC | HTTP | 说明 |
|---|---|---|
| `CreateLLMResponse` | `POST /v1/llm` | 非流式调用 |
| `StreamLLM` | 不生成 HTTP 路由 | 仅保留 gRPC server-streaming；HTTP 侧 `/v1/llm/stream` 留给第 ④ 步原生 SSE handler（Kratos 生成的流式帧不是 `data: {...}` 格式） |
| `ListPrompts` | `GET /v1/prompts` | 模板列表，支持 `name` / `version` 过滤 |
| `ListTraces` | `GET /v1/traces` | 调用审计记录 |
| `GetMetrics` | `GET /v1/metrics` | 分类统计 |

契约细节：

- 所有多词字段用 `json_name` 固定为 snake_case（`response_schema`、`timeout_seconds`、`first_token_latency_ms` 等），保证与 Python 版同一份 curl / 验收脚本可复用。
- `timeout_seconds`、`first_token_latency_ms`、`avg_latency_ms` 等可空字段使用 proto3 `optional`，区分「未传」与零值。
- `LLMRequest` 同时声明 `response_schema` 与 `response_format` 两个字段，别名拆包和互斥校验留给 service 层（第 ③ 步）。
- 列表响应使用包装消息（`CallTraceSet` / `PromptTemplateViewSet`），因此后续 `/v1/traces` 返回 `{"traces":[...]}`、`/v1/prompts` 返回 `{"prompts":[...]}`，不是 Python 版的裸数组；验收脚本按 Go 版断言。

### 2. 模型与运行配置

| 文件 | 类型 | 说明 |
|---|---|---|
| `internal/conf/conf.proto` | 修改 | `Bootstrap` 增加 `LLM llm = 3`；新增 `LLM` 配置块（`base_url`、`api_key_env`、`models`、`max_attempts`、`retry_base_delay`、`prompts_file`、`default_timeout`）；`Model` 含 `name`、`provider_model`、`protocol`、`rpm`、输入/输出单价 |
| `internal/conf/conf.pb.go` | 生成 | `make config` 产物 |
| `configs/config.yaml` | 修改 | 见下方行为变化 |

`configs/config.yaml` 的变化：

- **删除** `server.http.timeout`（原 `1s`），否则 1 秒以上的上游调用和 SSE 会被 Kratos 中间件掐断；超时改由请求级 `timeout_seconds` 控制，默认 30s、上限 120s。
- `server.grpc.timeout` 从 `1s` 调到 `60s`。
- 新增 `llm` 配置块，两个模型映射：
  - `deepseek-v4-pro` → `openai_responses`，上游模型 `deepseek-v4-pro`，60 RPM，1.0 / 4.0 USD per million tokens
  - `deepseek-v4-flash` → `anthropic_messages`，上游模型 `deepseek-flash`，60 RPM，0.8 / 3.2 USD per million tokens
- `base_url` 支持 `${LLM_BASE_URL:https://api.deepseek.com}` 覆盖，方便指向 mock / 代理。
- 密钥仍通过环境变量名 `api_key_env: DEEPSEEK_API_KEY` 指定，不落 yaml。

### 3. 启动与存储解耦

| 文件 | 类型 | 说明 |
|---|---|---|
| `internal/data/data.go` | 修改 | `NewData` 不再连数据库；`*Data` 持有共享 `*http.Client`（供第 ② 步适配器复用）；`DB()` 改为 `sync.Once` 懒加载，首次真正访问才 `ent.Open` + `auto_migrate` |
| `internal/data/todo.go` | 修改 | Todo 示例的各查询改为 `r.data.DB()`，示例代码与测试保持可用 |
| `cmd/llm_gateway/main.go` | 修改 | 引入 `godotenv/autoload` 自动加载本地 `.env`；启动时打印 llm 配置摘要（base_url / 模型数 / 模板路径） |
| `.env` | 新增（被忽略） | 写入 `DEEPSEEK_API_KEY`，仅本地使用 |
| `.gitignore` | 修改 | 追加 `.env`，避免密钥入库 |
| `prompts/templates.json` | 新增 | 从 Python 版复制的同一份模板库（`knowledge_decision` v1/v2、`support_reply` v1） |

### 4. 工具链修复

| 文件 | 类型 | 说明 |
|---|---|---|
| `go.mod` / `go.sum` | 修改 | 新增 `github.com/joho/godotenv v1.5.1`；升级 `google.golang.org/grpc` 到 `v1.86.0`、`golang.org/x/net` 到 `v0.63.0`，`go` 指令变为 `1.26.0` |

原因：本机 Go 1.27 下脚手架原有的 `grpc v1.81.1` + `x/net v0.54.0` 编译失败（`http2.TrailerPrefix` 未定义），`ent generate` 也因旧 `x/tools` 报错。升级后 `make all` 恢复可用。

### 5. 文档

| 文件 | 说明 |
|---|---|
| `README.md` | 更新为 Go 版改造说明：目标对齐表、硬坑清单、分层落位、Go 实现细节、落地顺序；原 Kratos 模板说明保留为文末附录；修正过时的启动命令 `./cmd/server` → `./cmd/llm_gateway` |
| `docs/step1-changes.md` | 本文件 |

## 二、行为变化与注意事项

1. **HTTP 不再有服务端全局超时**：长调用/流式请求不会被 1s 掐断，但单请求超时保护依赖 `LLMRequest.timeout_seconds`，第 ③ 步在用例层落地。
2. **`/v1/llm` 等路由暂时 404**：proto 已生成并注册了路由定义，但网关 service 尚未实现与注册，属于第 ① 步预期状态。
3. **Todo 示例仍可编译与测试**：`data.NewData` 去掉强 DB 依赖后，`DB()` 懒加载路径对 Todo 查询透明；`todo_test.go`、`service/todo_test.go` 全部通过。
4. **`bc.Llm` 尚未注入 Wire**：`main.go` 目前只把它用于启动日志，`wireApp(server, data, logger)` 签名未变；第 ③ 步接入 `LLMUsecase` 时会加入 `*conf.LLM` 并重新 `make generate`。

## 三、验证记录

| 检查 | 命令 | 结果 |
|---|---|---|
| 代码生成 | `make all`（buf api + conf + ent + wire + tidy） | 通过 |
| 静态检查 | `go vet ./...` | 通过 |
| 单元测试 | `go test ./...` | 通过（Todo 示例） |
| 无 MySQL 启动 | `go run ./cmd/llm_gateway -conf ./configs` | 启动成功；日志 `llm config loaded base_url=https://api.deepseek.com models=2 prompts_file=prompts/templates.json`；8000 / 9000 均监听；`/v1/llm` 返回 404（预期） |

## 四、遗留清单（由后续步骤承接）

| 项 | 承接步骤 |
|---|---|
| `biz` 声明 `LLMProvider` 接口与 DO，`data` 实现两个协议适配器（异常归一化、SSE、usage、TTFT） | 第 ② 步 |
| service 层 DTO↔DO 转换、`response_format` 拆包、参数校验 | 第 ③ 步 |
| 限流、指数退避重试、模板渲染、metrics / traces 统计、统一错误码编码器 | 第 ③ 步 |
| 原生 SSE handler（`/v1/llm/stream`）、验收脚本、README 更新 | 第 ④ 步 |
