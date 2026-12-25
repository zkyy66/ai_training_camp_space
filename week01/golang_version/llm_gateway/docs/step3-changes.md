# 第 ③ 步变更说明：横切层（限流 / 重试 / 模板 / 校验 / 错误码 / 可观测）+ service 层接线

- 项目：`week01/golang_version/llm_gateway`（Kratos v3 脚手架）
- 对应计划：README「六、建议落地顺序」第 ③ 步
- 目标：让 `/v1/llm`、`/v1/prompts`、`/v1/traces`、`/v1/metrics` 四个非流式接口按契约跑通；把限流、指数退避重试、模板渲染、结构化结果校验、统一错误码、审计与统计全部落在 `biz` 用例层，`service` 只做 DTO 转换与校验，`server` 只做协议编解码
- 状态：已完成并验证；`go test ./internal/... -race` 全绿；真实 DeepSeek 端到端冒烟通过（两个协议、结构化、模板、错误码、traces、metrics）

## 一、改了什么

| 层次 | 文件 | 类型 | 说明 |
|---|---|---|---|
| biz 错误 | `internal/biz/gateway_error.go` | 修改 | 追加请求类错误构造器：`InvalidRequest`、`UnknownModel`、`UnsupportedCombination`、`UnknownPromptTemplate`、`MissingPromptVariable`、`PromptTemplateInvalid`、`RateLimited`、`InvalidJSON`、`SchemaValidationFailed`，以及内部 `asGatewayError` |
| biz 限流 | `internal/biz/ratelimit.go` | 新增 | `ModelRateLimiter`：按模型独立的 60 秒滑动窗口 |
| biz 重试 | `internal/biz/retry.go` | 新增 | `RetryPolicy`：指数退避 + 抖动；`IsRetryable` 判定 |
| biz 模板 | `internal/biz/prompt.go` | 新增 | `PromptLibrary`：外置模板加载、过滤、`${var}` 渲染 |
| biz 审计 | `internal/biz/trace.go` | 新增 | `CallTrace` + 并发安全的内存 `TraceStore` |
| biz 统计 | `internal/biz/metrics.go` | 新增 | `ComputeMetrics`：按模型 / 协议 / 模板 / 错误码聚合 |
| biz 用例 | `internal/biz/llm_usecase.go` | 新增 | `LLMUsecase`：`Complete`、`Stream`、`ListTraces`、`GetMetrics`、`ListPrompts`，以及结构化校验、成本计算、trace 记录 |
| biz 注入 | `internal/biz/biz.go` | 修改 | `ProviderSet` 加入 `NewLLMUsecase` |
| service | `internal/service/gateway.go` | 新增 | `GatewayService`：实现 `GatewayServiceServer` 与 HTTP 接口；DTO↔DO、参数校验、`response_format` 拆包、proto 类型映射 |
| service 注入 | `internal/service/service.go` | 修改 | `ProviderSet` 加入 `NewGatewayService` |
| server HTTP | `internal/server/http.go` | 修改 | 注册网关路由；protojson 请求解码 / 响应编码（含数值与 null 修正）；统一错误编码器；**显式关闭 Kratos 默认 1s 服务端超时** |
| server gRPC | `internal/server/grpc.go` | 修改 | 注册 `GatewayService`，接线 `StreamLLM` 服务端流 |
| 启动 | `cmd/llm_gateway/wire.go`、`wire_gen.go`、`main.go` | 修改 | `wireApp` 增加 `*conf.LLM` 参数，`main` 传入 `bc.Llm`；Wire 重新生成 |
| 依赖 | `go.mod` / `go.sum` | 修改 | 新增 `github.com/santhosh-tekuri/jsonschema/v6 v6.0.3`（JSON Schema 校验） |
| 测试 | `internal/biz/llm_usecase_test.go` | 新增 | 用例层 15 个测试（含子测试），假 provider 驱动 |
| 测试 | `internal/service/gateway_test.go` | 新增 | 参数校验、别名拆包、DTO 映射 6 个测试 |
| 测试 | `internal/server/gateway_http_test.go` | 新增 | HTTP 全链路 7 个测试（真实 Kratos server + `httptest`，假上游） |
| 文档 | `docs/step3-changes.md` | 新增 | 本文件 |

### 1. 用例层编排（`biz.LLMUsecase`）

构造：`NewLLMUsecase(cfg *conf.LLM, factory ProviderFactory, logger *slog.Logger)`

- 启动时把 `conf.LLM.models` 映射成 `map[name]*ModelConfig`（重名 / 空名报错），并一次性加载 `prompts_file`（默认 `prompts/templates.json`）。
- 默认值兜底：`max_attempts` 未填 → 3；`retry_base_delay` 未填 → 500ms；`default_timeout` 未填 → 30s。
- 协议字符串不在启动时强校验：未知协议在请求时由工厂返回 `adapter_not_registered`（503），与第 ① 步约定一致。

非流式 `Complete(ctx, req)` 的执行顺序：

1. 模型查表，未知 → `unknown_model`（400），不消耗限流额度、不调上游。
2. 若带 `response_schema`，先编译 JSON Schema；schema 本身非法 → `invalid_request`（400），同样不消耗额度、不调上游。
3. 限流：`limiter.Acquire(model, rpm)`，超限 → `rate_limited`（429，带 `Retry-After`）。
4. 构造消息：选了模板则把渲染出的模板作为 **system 消息前插**到用户消息之前。
5. 通过工厂取适配器（未知协议 → `adapter_not_registered`）。
6. `retry.Do` 调用 `provider.Complete`，统计实际尝试次数。
7. 若要求结构化：解析 JSON 并按 schema 校验，失败分别映射 `invalid_json` / `schema_validation_failed`（502）。
8. 记录 trace，返回响应（`request_id`、`model`、`content`、`parsed`、`usage`、`latency_ms`、`attempts`）。

流式 `Stream(ctx, req, emit)` 的执行顺序与 `Complete` 相同，区别在于错误呈现方式：

- **首块文本出现前**：可重试错误按退避策略重试；重试耗尽或不可重试时，`Stream` **返回 `*GatewayError`**（未发出任何事件，调用方仍可用正常 HTTP 状态码 + 错误体响应）。
- **首块文本出现后**：不再重试（重试会让客户端看到重复文本）；失败以 `response.failed` 终止事件（`code` + `message`）在流内报告，`Stream` 返回 `nil`，trace 记为失败。
- 调用方 `emit` 返回错误（如客户端断开）时立即停止读上游，trace 记失败并返回该错误。
- 事件类型：`content.delta`（`delta`）、`response.completed`（`model`、`usage`、`first_token_latency_ms`）、`response.failed`（`code`、`message`），与 proto 注释中的 SSE 契约一致。第 ④ 步的 HTTP SSE handler 直接消费这三类事件。

### 2. 横切能力

**按模型限流**（`ratelimit.go`）

- 每个模型独立维护 60 秒滑动窗口（时间戳切片），互不影响；`rpm <= 0` 视为不限流。
- 网关入口扣一次额度，**重试不再扣**，与 Python 版语义一致。
- 超限时 `Retry-After = ceil(60 - (now - 窗口内最早一次))`，最小 1 秒；该错误 `Retryable=false`，不会被重试层再次重试。

**指数退避重试**（`retry.go`）

- 尝试次数含首次，默认 3 次；第 n 次失败后的等待 = `base * 2^(n-1) + rand[0, 100ms)`。
- 仅 `*GatewayError` 且 `Retryable=true` 的上游错误参与重试（429/5xx/超时/连接失败/流内失败/模型不可用）；参数错误、限流、取消都不重试。
- 退避等待用 `select` 监听 `ctx.Done()`，调用方取消时立即停止等待；返回值仍保留触发重试的上游错误，便于 trace 归因。

**提示词模板**（`prompt.go`）

- 模板外置 JSON 在启动时加载并按 `(name, version)` 建索引；文件缺失、格式错误、字段缺失、模板重复都会**启动失败**（`prompt_template_invalid` 语义），不会带着坏模板对外服务。
- `List(name, version)` 按 `(name, version)` 排序，支持精确过滤；`Variables()` 按首次出现顺序去重，和 Python `dict.fromkeys(findall(...))` 一致。
- `Render` 只替换 `${var}` 形式；任何占位符没有对应变量即报 `missing_prompt_variable`，错误信息点名第一个缺失变量。

**结构化输出校验**（`llm_usecase.go`）

- 用 `jsonschema/v6` 编译调用方 schema 并校验模型输出：非 JSON → `invalid_json`（502）→ 不满足 schema → `schema_validation_failed`（502）。
- 响应里的 `parsed` 是 `any`（`map[string]any` / `[]any` / 标量），由 service 转成 `google.protobuf.Value`。

**审计与统计**（`trace.go` / `metrics.go`）

- 每次调用（包括预检失败、限流失败、重试失败）都记一条 `CallTrace`：`request_id`、时间戳、请求/实际模型、模板名与版本、输入/输出 Token、成本、总延迟、首 Token 延迟（非流式为 nil）、协议、尝试次数、状态、错误码。
- 成本按模型配置的每百万 Token 单价计算：`(input*input_price + output*output_price) / 1e6`。
- `ComputeMetrics` 与 Python 版同口径：
  - `totals` 汇总全部调用；
  - `by_model` 以实际模型为键（失败在模型查表阶段时回退到请求模型）；
  - `by_protocol` 空协议归入 `unknown`；
  - `by_prompt` 为 `name:version`，未用模板归入 `none`；
  - `by_error_code` 只统计失败且错误码非空的调用；
  - 每个桶含 `calls/success/failed/tokens/cost_usd/errors`，以及 `avg_latency_ms`（按 calls 平均）、`avg_first_token_latency_ms`（按有首 Token 样本平均），均保留 1 位小数（成本 6 位）。

### 3. service 层：DTO ↔ DO 与参数校验（`service/gateway.go`）

`decodeLLMRequest` 的校验规则（与 Python Pydantic 模型对齐）：

| 字段 | 规则 | 失败错误码 / 状态 |
|---|---|---|
| `model` | 去空白后 1..100 字符 | `invalid_request` / 400 |
| `messages` | 1..100 条 | `invalid_request` / 400 |
| `messages[i].role` | `system` / `user` / `assistant` | `invalid_request` / 400 |
| `messages[i].content` | 1..10000 字符（按 rune 计，等同 Python `len`） | `invalid_request` / 400 |
| `timeout_seconds` | 省略默认 30；给了必须 `(0, 120]` | `invalid_request` / 400 |
| `prompt.name` / `prompt.version` | 必填，长度 ≤100 / ≤50 | `invalid_request` / 400 |
| `response_format` 别名 | 若 `type == "json_schema"` 且 `json_schema.schema` 是对象，拆包取内层 schema | — |
| `response_schema` + `response_format` | 同时给出且内容不同 | `invalid_request` / 400 |
| `stream` + schema | 同时为真 | `unsupported_combination` / 400 |
| `stream=true` 打到 `/v1/llm` | 非流式入口拒绝 | `invalid_request` / 400 |

与 Python 版的两点差异（有意为之）：

- Python 的 `stream + schema` 在 Pydantic 的 `model_validator` 里抛 `ValueError`，FastAPI 返回 422 `invalid_request`；Go 版统一用目录里为此场景定义的 `unsupported_combination`（400），两个入口一致。
- Python 多余字段报 422；Go 由 protojson 拒绝未知字段，返回 400 `invalid_request`。两者都是 4xx + `invalid_request`。

响应映射：`LLMResponse`（`parsed` 经 `structpb.NewValue` 转换）、`CallTraceSet`、`PromptTemplateViewSet`、`MetricsSummary` 一一对应 proto 消息；`StreamLLM(req, stream)` 把 `biz.StreamEvent` 转成 `LLMEvent` 走 gRPC 服务端流（HTTP SSE 在下一步）。

### 4. HTTP 传输层修正（`server/http.go`）

Kratos 默认 JSON 编解码是 `encoding/json`，直接用于网关 DTO 有三个硬伤：无法解码 `google.protobuf.Struct`（`response_schema`）、无法正确输出 `google.protobuf.Value`（`parsed`）、且不按 `json_name` 命名。因此 HTTP 侧改用 protojson 编解码，并处理 proto3 JSON 与 Python 契约的两处差异：

1. **请求解码**（`protoJSONRequestDecoder`）：protojson `DiscardUnknown=false`，未知字段直接拒绝；解码失败包装成 `invalid_request`（400）。
2. **响应编码**（`protoJSONResponseEncoder`）：先用 protojson `EmitUnpopulated=true` 得到「全字段、json_name 蛇形」的文档，再按 proto 描述符做两步归一化（`normalizeProtoJSON`）：
   - protojson 会把 `int64` 编码成 JSON 字符串（`"10"`），统一改回数字（`10`），覆盖普通字段、repeated 与 `map<string,int64>`（`errors`、`by_error_code`）；
   - proto3 `optional` 未设置时 protojson 会直接省略键，这里补成显式 `null`（`first_token_latency_ms`、`avg_latency_ms` 等），与 Python 的 `None` 对齐；
   - `google.protobuf.*` 已知类型（`Struct`、`Value`、`Timestamp`）跳过递归，保持其规范 JSON 形态。
3. **统一错误编码器**（`gatewayErrorEncoder`）：`*biz.GatewayError` 输出 `{"detail":{"code":..,"message":..}}`、目录中的 HTTP 状态码，`RetryAfter > 0` 时加 `Retry-After` 头；其他错误交回 Kratos 默认编码器（Todo 示例不受影响）。
4. **关闭默认 1s 超时**：Kratos `http.NewServer` 的 `timeout` 默认就是 1 秒，`configs/config.yaml` 不配 timeout 时不会关闭它，而是沿用默认值。第 ① 步只删了配置项，结果真实调用全部在 1 秒被 `context.WithTimeout` 掐断并报成 `upstream_timeout`。现在配置省略 timeout 时显式传 `http.Timeout(0)`，请求不再带服务端 deadline，超时完全由 `LLMRequest.timeout_seconds` 经适配器控制；新增 `TestGatewayHTTPServerHasNoDefaultTimeout` 守住这个行为。

### 5. 测试

`internal/biz/llm_usecase_test.go`（假 provider，15 个测试）：

| 测试 | 验证点 |
|---|---|
| `TestCompleteSuccessWithPromptAndCostAndTrace` | 模板前插渲染、schema 透传、`parsed`、usage、成本 0.003、trace 全字段、metrics 分桶 |
| `TestCompleteWithoutSchemaLeavesParsedNil` | 无 schema 时 `parsed == nil` |
| `TestCompleteStructuredErrors` | 非法 JSON → `invalid_json`；缺字段 → `schema_validation_failed`；非法 schema → `invalid_request` 且不调上游 |
| `TestCompleteRetryPolicy` | 2 次超时后成功（attempts=3、退避总时长 ≥ 30ms）；4xx 不重试；重试耗尽返回 502/可重试 |
| `TestCompleteUnknownModelAndRateLimit` | 未知模型 400 且不调工厂；rpm=2 第 3 次 429、带 `Retry-After`、不重试、不调上游；另一模型不受影响；metrics 记录 `rate_limited` |
| `TestCompletePromptErrors` | 未知模板 400；缺变量错误信息点名 `audience` |
| `TestPromptLibrary` | 3 个模板排序、按 name / version 过滤、变量顺序、渲染结果、缺文件、重复模板 |
| `TestCompleteUsesDefaultTimeout` | 省略 timeout 用配置默认值 12s |
| `TestStreamSuccess` | delta 拼接、completed 事件（model/usage/TTFT）、trace 含 TTFT 与协议 |
| `TestStreamRetriesBeforeFirstDelta` | 首块前失败重试成功（attempts=2） |
| `TestStreamDoesNotRetryAfterFirstDelta` | 首块后失败不重试、发 `response.failed`、trace 失败 |
| `TestStreamFailureBeforeDeltaReturnsError` | 首块前不可重试错误直接返回 `*GatewayError`，不 emit |
| `TestStreamPreflightErrors` | 流式未知模型直接报错，不调 provider |
| `TestStreamStopsWhenEmitFails` | `emit` 失败立即停止并返回该错误，trace 记失败 |
| `TestComputeMetrics` | totals / by_model / by_protocol / by_prompt / by_error_code 数值精确断言（均值、TTFT 均值、成本舍入、回退键） |

`internal/service/gateway_test.go`（6 个测试）：14 组参数校验表、默认值与单位换算、别名拆包四情形、`/v1/llm` 拒绝 `stream=true`、DTO 响应映射（含 `parsed` 与拆包后 schema 透传）、`ListPrompts/ListTraces/GetMetrics` 转换。

`internal/server/gateway_http_test.go`（7 个测试，走真实 Kratos HTTP server）：成功响应字段与蛇形命名、`response_format` 包装拆包、5 类错误信封（未知模型 / 坏 JSON / 未知字段 / 流式+schema / 上游 502）、无默认超时、429 + `Retry-After` 头、prompts 列表与过滤、traces + metrics 端到端。

## 二、行为变化与注意事项

1. **`/v1/llm`、`/v1/prompts`、`/v1/traces`、`/v1/metrics` 现在可用**；`/v1/llm/stream` 仍 404，由第 ④ 步注册原生 SSE handler（`biz.Stream` 与 gRPC `StreamLLM` 已就绪）。
2. **`prompts_file` 加载失败会让进程启动失败**：配置了错误的模板路径时 `wireApp` 返回 error，`main` panic。部署时请保证 `-conf` 对应的工作目录下模板文件可读。
3. **trace 中未设置的字符串字段是 `""` 而不是 `null`**：proto3 字符串没有 null，`protocol`、`prompt_name`、`error_code` 等未赋值时序列化为空串（Python 为 `None`）。聚合时 `metrics` 已把空协议归入 `unknown`、空模板归入 `none`，统计口径不受影响；验收脚本判断这些字段请用真值判断而非 `is None`。
4. **非法 schema 的失败时机提前**：在限流扣减、调上游之前就返回 `invalid_request`，不消耗 RPM，也不产生上游费用；trace 仍会记一条 `invalid_request` 失败记录。
5. **响应为全字段输出**：因为 `EmitUnpopulated` + optional 补 null，成功响应里 `parsed: null`、失败 trace 里 `first_token_latency_ms: null`、`cost_usd: 0` 都会显式出现，与 Python 的响应结构一致。
6. **gRPC 侧错误未做 reason 映射**：`StreamLLM` 之外的 gRPC 调用若失败，返回的是普通 error（gRPC `Unknown`）；HTTP 是当前契约主通道，是否补 gRPC 状态码映射待第 ④ 步评估。
7. **进程内存储**：trace 与限流窗口都在内存里，重启即清空，多实例不共享；与 Python 版一致，符合训练题目范围。

## 三、验证记录

| 检查 | 命令 | 结果 |
|---|---|---|
| 代码生成 | `go generate ./cmd/llm_gateway/...`（Wire） | 通过，`wireApp` 注入 `*conf.LLM` |
| 编译 / 静态检查 | `go build ./...`、`go vet ./...` | 通过 |
| 全量单测（竞态） | `go test ./internal/... -race -count=1` | `biz` / `data` / `server` / `service` 全部 ok |
| 真实端到端冒烟 | 启动 `./llm_gateway -conf ./configs`，真实密钥调 DeepSeek | 见下 |

真实端到端冒烟结果（累计 10 次调用：8 成功 / 2 失败）：

- 非流式：`deepseek-v4-pro` 返回 `{"attempts":1,"content":"你好","latency_ms":1325,"model":"deepseek-v4-pro","parsed":null,"request_id":"...","usage":{"input_tokens":86,"output_tokens":28}}`；`deepseek-v4-flash` 返回 200，`input_tokens=33, output_tokens=26`，`latency_ms=532`。
- 结构化：pro 用 `response_schema`、flash 用 `response_format` 包装（`{"type":"json_schema","json_schema":{"schema":...}}`），均返回 `parsed={"age":18,"name":"小明"}`，`attempts=1`。
- 模板引用：两个模型 × `knowledge_decision` v1 / v2 共 4 次全部 200；缺 `audience` 变量返回 `400 {"detail":{"code":"missing_prompt_variable","message":"缺少 Prompt 变量: audience"}}`。
- 错误码：未知模型 `400 unknown_model`；未知字段 `400 invalid_request`；`stream+response_schema` `400 unsupported_combination`；`timeout_seconds=121` `400 invalid_request`。
- `/v1/prompts`：返回 3 个模板 `[('knowledge_decision','v1',['product_name']), ('knowledge_decision','v2',['product_name','audience','tone']), ('support_reply','v1',['product_name','tone'])]`；`?name=knowledge_decision` 过滤为 2 条。
- `/v1/traces`：10 条，协议覆盖 `openai_responses` / `anthropic_messages` / 空（未知模型的预检失败），成功记录含 `input_tokens` / `cost_usd` / `latency_ms`，`first_token_latency_ms` 为 `null`，失败记录含 `error_code=missing_prompt_variable`。
- `/v1/metrics`：`totals={"calls":10,"success":8,"failed":2,"input_tokens":827,"output_tokens":347,"total_tokens":1174,"cost_usd":0.002072,"avg_latency_ms":872.5,"avg_first_token_latency_ms":null,"errors":{"missing_prompt_variable":1,"unknown_model":1}}`；`by_model` 3 个键（含失败回退的 `gpt-4o`）、`by_protocol` 含 `unknown`、`by_prompt` 含 `knowledge_decision:v1` / `v2` / `none`、`by_error_code` 与 totals 一致。

## 四、遗留清单（已由第 ④ 步全部完成，见 `docs/step4-changes.md`）

| 项 | 说明 |
|---|---|
| 原生 SSE handler | 注册 `POST /v1/llm/stream`，消费 `biz.Stream` 的三类事件，输出 `data: {...}\n\n`；首块前错误按 JSON 错误体返回，首块后发 `response.failed` 帧 |
| 验收脚本 | 对齐 Python 版 `scripts/verify.py` 的 7 组检查，按 Go 版返回结构（包装对象、`""` 字符串）断言；含流式、限流与重试用例（假上游或可注入配置） |
| README 更新 | 记录第 ③ 步的接口状态、SSE 帧格式、与 Python 版的已知差异 |
| gRPC 错误映射 | 评估是否把 `*biz.GatewayError` 映射为 gRPC `status.Error` 带 reason |
