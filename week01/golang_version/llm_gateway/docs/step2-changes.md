# 第 ② 步变更说明：协议适配器抽象 + 两个上游协议实现

- 项目：`week01/golang_version/llm_gateway`（Kratos v3 脚手架）
- 对应计划：README「六、建议落地顺序」第 ② 步
- 目标：把「两家上游协议的差异」全部收进 `data` 层的适配器，`biz` 只认统一接口和归一化错误码；为第 ③ 步的限流 / 重试 / 统计 / 校验提供干净的调用面
- 状态：已完成并验证；单元测试（httptest mock，`-race`）11/11 通过；真实接口冒烟（`LLM_LIVE_TEST=1`）6/6 通过

## 一、改了什么

分层落位与 Python 版的对应关系：

| 层次 | 文件 | 职责 | Python 版对应 |
|---|---|---|---|
| biz 契约 | `internal/biz/gateway.go` | `Protocol`、`PromptMessage`、`Usage`、`ModelConfig`、`CompletionRequest/Completion`、`StreamResult`、`LLMProvider`、`ProviderFactory` | `service/adapters/base.py` |
| biz 错误 | `internal/biz/gateway_error.go` | `GatewayError` + 错误目录（19 个错误码的 HTTP 状态 / 可重试表）+ 上游错误构造器 | `service/error_codes.py` + `model/schemas.py::GatewayError` |
| data 公共 | `internal/data/llm_common.go` | 取密钥、拼端点、超时派生、HTTP/传输错误归一化、JSON 请求、SSE 解析、首 Token 计时、schema 系统约束 | `service/adapters/common.py` |
| data 适配器 | `internal/data/openai_responses.go` | Responses API 适配器 | `service/adapters/openai_responses.py` |
| data 适配器 | `internal/data/anthropic_messages.go` | Anthropic Messages API 适配器 | `service/adapters/anthropic_messages.py` |
| data 工厂 | `internal/data/llm_factory.go` | 协议 → 适配器注册表 | `service/adapters/factory.py` |
| 测试 | `internal/data/llm_adapters_test.go` | 11 个 mock 用例（不花钱、不联网） | — |
| 测试 | `internal/data/llm_live_test.go` | 真实上游冒烟，`LLM_LIVE_TEST=1` 门控 | `scripts/verify.py` 的模型/结构化片段 |

### 1. biz 层：统一契约（不依赖任何协议细节）

`internal/biz/gateway.go` 新增：

- `Protocol`（`openai_responses` / `anthropic_messages`），取值与 `configs/config.yaml` 里的 `protocol` 字符串一致。
- `ModelConfig`：请求侧模型名、上游模型 ID、协议、`BaseURL`、`APIKeyEnv`、`RPM`、输入/输出单价（第 ③ 步算成本用）。
- `CompletionRequest`：`Config` + `Messages` + `ResponseSchema` + `Timeout`。`Timeout` 由用例层按 `timeout_seconds` 解析后传入，适配器不读请求上下文。
- `Completion{Content, Usage}`、`StreamResult{Usage, FirstTokenLatencyMs *int64}`：`*int64` 区分「没出过字（nil）」和「0ms」。
- `LLMProvider` 接口：`Protocol()`、`Complete(ctx, req)`、`Stream(ctx, req, onDelta)`。`onDelta` 返回错误即中止读流并原样返回该错误（第 ④ 步用它处理客户端断开）。`Stream` 返回的 `StreamResult` 仅在 `err == nil` 时有效。
- `ProviderFactory`：`ForProtocol(protocol) (LLMProvider, error)`。

`internal/biz/gateway_error.go` 新增：

- `GatewayError{Reason, Code, Message, HTTPStatus, Retryable, RetryAfter}`。`Code` 为 `Reason` 的小写形式（如 `rate_limited`），即 HTTP 错误体里的 `detail.code`；`Reason` 是 proto 枚举，供 gRPC / 传输层映射。
- `errorCatalog`：19 个错误码逐一对应状态码与可重试标记，与 Python `ERROR_CATALOG` 对齐。`Retryable=true` 的只有上游类错误（`upstream_rate_limited` / `upstream_timeout` / `upstream_connection_error` / `upstream_server_error` / `upstream_stream_failed` / `model_unavailable`）。
- 上游错误构造器：`AdapterNotRegistered`、`GatewayMisconfigured`、`UpstreamRateLimited`、`UpstreamTimeout`、`UpstreamConnectionError`、`UpstreamServerError`、`UpstreamBadRequest`、`UpstreamStreamFailed`。
  细节：`UpstreamBadRequest(status, msg)` 会保留上游 4xx 原状态码（如 401 鉴权失败不会被改写成 400），与 Python `normalize_http_error` 返回 `status` 的行为一致。

错误归一化映射（两种协议共用）：

| 上游现象 | 归一化结果 | 可重试 |
|---|---|---|
| 429 | `upstream_rate_limited` / 429 | 是 |
| 5xx、2xx 但响应体不是 JSON | `upstream_server_error` / 502 | 是 |
| 其他 4xx | `upstream_bad_request` / 保留上游状态码 | 否 |
| 超时 / context deadline | `upstream_timeout` / 504 | 是 |
| 网络 / 连接失败 | `upstream_connection_error` / 502 | 是 |
| 主动取消（context canceled） | 原样返回 `context.Canceled` | 否（不算上游故障） |
| 流内 `response.failed` / `error` 事件 | `upstream_stream_failed` / 502 | 是 |
| 环境变量缺失 | `gateway_misconfigured` / 503 | 否 |
| 未知协议 | `adapter_not_registered` / 503 | 否（工厂返回，不 panic） |

### 2. data 公共层：`internal/data/llm_common.go`

- 密钥只在运行时从 `api_key_env` 指定的环境变量读取，配置和日志里都不出现密钥。
- `doJSON`：POST JSON，读 2xx 响应体（上限 8 MiB），非 2xx 读错误体（上限 1 MiB）后归一化；错误信息兼容 `{"error":{"message":..}}`、`{"message":..}` 和纯文本三种上游错误体，超长截断到 500 字符。
- `streamSSE`：POST 后按行扫描；**只消费 `data:` 行**（两种协议的事件类型都在 JSON 的 `type` 字段里，`event:` 行冗余），空行触发一次事件分发，EOF 时补发最后一个事件；`bufio.Scanner` 缓冲从默认 64 KiB 提到 1 MiB，避免大 schema / 长事件截断。
- `firstTokenTimer`：第一个非空文本 delta 到达时记录毫秒数，之后不再覆盖；整段没出字时保持 `nil`。
- `schemaConstraint(schema)`：结构化输出时追加到系统提示的约束文案。实测 DeepSeek 两个协议的原生 `json_schema` 都不能稳定强制字段名（模型会返回中文键或改写键名），所以采用「协议原生 schema 选项 + 系统约束 + 网关自己的 JSON Schema 校验（第 ③ 步）」三层保险。
- 超时：用 `context.WithTimeout` 包住**整次调用（含读完整个流）**，若调用方已有更紧的 deadline 则沿用调用方的。这与 Python 版 `httpx.Timeout(timeout_seconds)` 的「逐次读超时」不同：Go 版是总时长上限，流再长也不会突破 `timeout_seconds`。

### 3. 两个协议适配器

| 维度 | `openai_responses.go`（deepseek-v4-pro） | `anthropic_messages.go`（deepseek-v4-flash） |
|---|---|---|
| 端点 | `{base_url}/responses` | `{base_url}/anthropic/v1/messages` |
| 鉴权 | `Authorization: Bearer <key>` | `x-api-key: <key>` + `anthropic-version: 2023-06-01` |
| 消息体 | `input: [{role, content}]`，system 消息直接放数组里 | `messages: [...]`，system 消息抽到顶层 `system` 字符串（多条用 `\n` 拼接） |
| 必填限制 | 无 | `max_tokens` 必填，固定 `4096`（当前没有单请求覆盖参数） |
| 结构化输出 | `text.format = {type:"json_schema", name:"agent_response", strict:true, schema}`，约束文案放 `instructions` | `output_format = {type:"json_schema", schema}`，约束文案拼到 `system` 末尾 |
| 非流式文本提取 | 只取 `output[].type=="message"` 里的 `content[].type=="output_text"` | 只取 `content[].type=="text"` |
| 流式 delta | `response.output_text.delta` 的 `delta` | `content_block_delta` 且 `delta.type=="text_delta"` 的 `delta.text` |
| 流式 usage | `response.completed` 的 `response.usage.input_tokens/output_tokens` | `message_start` 取 `input_tokens`，`message_delta` 取 `output_tokens`（该事件带了 `input_tokens` 且大于 0 时覆盖） |
| 流内失败 | `response.failed` → `upstream_stream_failed` | `error` 事件 → `upstream_stream_failed` |
| 忽略的块 | `reasoning` 等非 `message` output item | `thinking` 等非 `text` content block |

关键点：两个模型默认都会输出 reasoning / thinking 块，适配器只提取最终文本，保证 `content` 干净、Token 统计取自上游 `usage` 而不是数文本长度。流式请求**不携带** `ResponseSchema`（网关在 service 层禁止 stream + schema 组合，适配器层再兜一层：`Stream` 的 payload 里 schema 恒为 nil）。

### 4. 工厂与依赖注入

- `NewProviderFactory(d *Data)` 用 `Data.HTTPClient()`（第 ① 步引入的共享 `*http.Client`，无 client 级超时）构造两个适配器，注册到 `map[biz.Protocol]biz.LLMProvider`；未知协议返回 `*biz.GatewayError(adapter_not_registered, 503)`。
- `data.ProviderSet` 增加 `NewProviderFactory`，Wire 重新生成通过。

### 5. 测试

`internal/data/llm_adapters_test.go`（httptest 起本地假上游，覆盖两类协议共 11 个用例）：

| 用例 | 验证点 |
|---|---|
| `TestOpenAIResponsesComplete` | 请求路径/鉴权头/`input`/`text.format`；只取 `output_text`、跳过 reasoning；usage 解析 |
| `TestAnthropicMessagesComplete` | 路径/两个鉴权头/`system` 抽离/`max_tokens=4096`/`output_format`；只取 `text` 跳过 thinking；usage 解析 |
| `TestAdaptersNormalizeHTTPStatusErrors` | 429 / 500 / 401 三类状态码归一化与可重试标记 |
| `TestOpenAIResponsesStream`、`TestAnthropicMessagesStream` | SSE 事件拼接、usage 汇总、TTFT 非空（多行 `data:` 与空行分帧也覆盖） |
| `TestAdaptersStreamFailedEvents` | 流内失败事件 → `upstream_stream_failed` |
| `TestAdaptersStreamOnDeltaErrorStopsStream` | `onDelta` 返回错误立即停止并原样返回 |
| `TestAdaptersTimeout` | 上游慢响应 → `upstream_timeout` / 504 / 可重试 |
| `TestAdaptersMissingAPIKey` | 环境变量为空 → `gateway_misconfigured` / 503 |
| `TestAdaptersMalformedSuccessBody` | 2xx 但响应体非 JSON → `upstream_server_error` |
| `TestProviderFactoryRoutesByProtocol` | 两个协议各自路由到正确适配器，未知协议返回 `adapter_not_registered` |

`internal/data/llm_live_test.go`：`LLM_LIVE_TEST=1` 才会调真实 DeepSeek，不设则 skip。覆盖两个模型的非流式、流式、结构化输出（`{name:"小明", age:18}` 必须键名、类型完全一致）。

### 6. 文档

| 文件 | 说明 |
|---|---|
| `docs/step2-changes.md` | 本文件 |

## 二、行为变化与注意事项

1. **`biz` 不感知协议**：用例层只拿 `LLMProvider` 和 `ModelConfig`，不出现 `Authorization`、`output_text`、`max_tokens` 等协议字样；新增协议只需实现接口并在工厂注册。
2. **超时语义**：Go 版 `timeout_seconds` 是整次调用（含流）的总时长上限，不是两次读之间的空闲超时；流式长回答需要客户端把 `timeout_seconds` 给够（上限 120s，第 ③ 步校验）。
3. **取消不算上游错误**：调用方主动取消（客户端断开、父 context 取消）时返回 `context.Canceled`，不会触发重试，也不会被计成 `upstream_connection_error`。
4. **适配器无状态、可并发**：两个适配器只持有共享 `*http.Client`，请求级状态全在栈上；`firstTokenTimer`、usage 都是每次调用新建，天然并发安全。
5. **网关路由仍未注册**：第 ① 步生成的 `GatewayService` HTTP 路由尚未实现与注册，`/v1/llm` 等仍 404，属于第 ③ 步预期状态。
6. **`anthropic_messages` 的 `max_tokens` 暂不可配**：固定 4096，若后续要按请求或按模型配置，需要扩 proto 与适配器 payload。

## 三、验证记录

| 检查 | 命令 | 结果 |
|---|---|---|
| 编译 + 静态检查 | `go build ./...`、`go vet ./...` | 通过 |
| mock 单元测试（竞态检测） | `go test ./internal/data -run 'TestOpenAI\|TestAnthropic\|TestAdapters\|TestProvider' -race -count=1` | 11/11 通过 |
| 真实上游冒烟 | `LLM_LIVE_TEST=1 go test ./internal/data -run TestLiveProviders -v` | 两个模型非流式 / 流式 / 结构化共 6/6 通过；pro 首 Token 约 1.5s、flash 首 Token 约 0.4s；结构化输出均为 `{name:"小明", age:18}` |
| Wire 重新生成 | `make generate` | 通过 |

## 四、遗留清单（由后续步骤承接）

| 项 | 承接步骤 |
|---|---|
| `biz` 用例层：模型校验、限流、指数退避重试、提示词渲染、结构化结果校验、trace / metrics | 第 ③ 步 |
| `service` 层 DTO↔DO 转换、`response_format` 拆包、参数校验、protojson 编解码、统一错误编码器 | 第 ③ 步 |
| 原生 SSE handler（`/v1/llm/stream`）、gRPC `StreamLLM` 接线 | 第 ④ 步（`Stream` 用例第 ③ 步先实现） |
| 验收脚本、README 更新 | 第 ④ 步 |
