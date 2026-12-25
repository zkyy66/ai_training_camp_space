# 第 ④ 步变更说明：原生 SSE handler、gRPC 错误映射、验收脚本与 README

- 项目：`week01/golang_version/llm_gateway`（Kratos v3 脚手架）
- 对应计划：README「六、建议落地顺序」第 ④ 步
- 目标：补齐 `POST /v1/llm/stream` 原生 SSE handler，让 HTTP 五个接口与 gRPC `StreamLLM` 全部可用；补 gRPC 错误码映射；提供可重复执行的验收脚本并对齐 Python 版六大功能；更新 README
- 状态：已完成并验证；`go test ./internal/... -race` 全绿；`scripts/verify.py` 真实 DeepSeek 19 项 + 假上游韧性 6 项，共 **25/25 通过**

## 一、改了什么

| 层次 | 文件 | 类型 | 说明 |
|---|---|---|---|
| service | `internal/service/gateway.go` | 修改 | 抽出 `StreamEvents(ctx, req, emit func(*v1.LLMEvent) error) error`，统一做 DTO 解码 + `biz.Stream` 事件转 `LLMEvent`；`StreamLLM` 改为复用（gRPC 直接 `stream.Send`，HTTP SSE 交给 server 渲染帧） |
| server SSE | `internal/server/sse.go` | 新增 | `registerGatewaySSE`：在 Kratos 路由器 `POST /v1/llm/stream` 直挂 handler；帧结构体、懒提交响应头、`data: <json>\n\n` + `Flush`、首帧前 / 后错误处理 |
| server HTTP | `internal/server/http.go` | 修改 | 注册完生成路由后调用 `registerGatewaySSE(srv, gateway)` |
| server gRPC | `internal/server/grpc_errors.go` | 新增 | `gatewayUnaryError` / `gatewayStreamError` 拦截器 + `toGRPCError`：`*biz.GatewayError` → gRPC 状态（显式 HTTP→gRPC 映射，附 `ErrorInfo{reason, metadata}`） |
| server gRPC | `internal/server/grpc.go` | 修改 | `NewGRPCServer` 挂 `grpc.UnaryInterceptor(gatewayUnaryError)`、`grpc.StreamInterceptor(gatewayStreamError)` |
| proto 注释 | `api/gateway/v1/gateway.proto` | 修改 | `LLMEvent` 注释写明 HTTP 帧字段（`content.delta` 只有 `type`+`delta`；`response.failed` 的 HTTP 键是 `error`），并用 `buf generate --path` 只重生成 gateway 接口 |
| 验收脚本 | `scripts/verify.py` | 新增 | 纯标准库；临时配置 + 随机端口启动网关进程；真实阶段（DeepSeek）+ 假上游韧性阶段 |
| 测试 | `internal/server/gateway_sse_test.go` | 新增 | SSE 5 个测试（成功帧序列与 trace、预检错误、首块后流内失败、首块前失败重试、只接受 POST） |
| 测试 | `internal/server/grpc_errors_test.go` | 新增 | `toGRPCError` 7 个子测试（状态码、reason、metadata、透传） |
| 测试 | `internal/server/gateway_grpc_test.go` | 新增 | 真实 gRPC server + 客户端：未知模型 `InvalidArgument`、上游 502 `Unavailable`、`StreamLLM` 流错误映射、成功路径不受影响 |
| 测试 | `internal/server/gateway_http_test.go` | 修改 | `httpTestProvider` 增加 `streamFn` 与 `streamCalls`；抽出 `newTestGatewayService` 供 HTTP / gRPC 测试复用 |
| 文档 | `README.md`、`docs/step4-changes.md` | 修改 / 新增 | 进度、接口状态、SSE 帧格式、验收脚本用法、与 Python 版差异汇总 |

依赖：`go.mod` 中 `google.golang.org/genproto/googleapis/rpc` 由间接依赖变为直接依赖（`errdetails.ErrorInfo`），`go mod tidy` 已整理。

### 1. 原生 SSE handler（`internal/server/sse.go`）

路由直接挂在 Kratos 路由器上：`srv.Route("/").POST("/v1/llm/stream", handler)`。handler 内：

1. `ctx.Bind(&in)` 用第 ③ 步的 protojson 解码器解析 `v1.LLMRequest`（未知字段仍然 400 `invalid_request`）；路由成功时不经过 Kratos 的 `validate` 中间件，但所有业务校验都在 `decodeLLMRequest` 与 `biz.Stream` 里，结果一致。
2. 取 `ctx.Request().Context()` 作为上游 ctx（客户端断开即取消上游读流）。
3. 调用 `gateway.StreamEvents(ctx, in, emit)`，把每个 `*v1.LLMEvent` 映射为最小帧：

| 事件 | HTTP 帧 JSON |
|---|---|
| `content.delta` | `{"type":"content.delta","delta":"..."}` |
| `response.completed` | `{"type":"response.completed","model":"...","usage":{"input_tokens":N,"output_tokens":M},"first_token_latency_ms":N\|null}` |
| `response.failed` | `{"type":"response.failed","code":"...","error":"..."}` |

`json.Encoder` 设置 `SetEscapeHTML(false)`，中文与 `<`、`>`、`&` 不被转义（Python `json.dumps(ensure_ascii=False)` 同等效果）。

**响应头懒提交（`sseWriter.committed`）**：第一帧写出前才设置 `Content-Type: text/event-stream; charset=utf-8`、`Cache-Control: no-cache`、`Connection: keep-alive`、`X-Accel-Buffering: no` 并 `WriteHeader(200)`；每帧写完 `Flusher.Flush()`。由此带来三点行为：

- `StreamEvents` 在首帧前返回 `*biz.GatewayError`（参数校验、未知模型、流式 + schema、未知模板、缺变量、限流 429、首块前上游失败耗尽重试）时，handler 把错误原样返回给 Kratos → 共享的 `gatewayErrorEncoder` 输出正常 HTTP 状态码 + `{"detail":{"code","message"}}`（429 带 `Retry-After`），此时 `Content-Type` 是 `application/json`，没有任何 SSE 帧。
- 首帧后出错不会以 error 返回：`biz.Stream` 已发一帧 `response.failed` 并返回 `nil`；若失败原因是 `emit` 写失败（客户端断开），`biz.Stream` 返回 emit 错误、此时 `committed=true`，handler 返回 `nil`，避免 Kratos 往已经开始的 SSE 流里追加 JSON 错误体。
- 首帧前客户端就断开（`reqCtx.Err() != nil`）时同样返回 `nil`，不做无意义的写响应。

为何不用生成代码：`gateway.proto` 里 `StreamLLM` 只保留 gRPC 绑定（无 `google.api.http` 注解），因为 Kratos 对服务端流 RPC 生成的 HTTP 输出不是标准 `text/event-stream` 的 `data: {...}` 帧；`StreamLLM` 与 SSE 共用 `service.StreamEvents`，编排逻辑只有一份。

### 2. gRPC 错误映射（`internal/server/grpc_errors.go`）

Kratos v3 的 gRPC server 没有 `ErrorEncoder` 选项（只有 `UnaryInterceptor` / `StreamInterceptor`，且追加在 Kratos 自身拦截器之后、最靠近 handler），因此用两个拦截器在 handler 返回后转换错误。

`toGRPCError` 只处理 `*biz.GatewayError`（`errors.As`），其他错误原样返回。转换规则：

| 目录 HTTP 状态 | gRPC code |
|---|---|
| 400 | `InvalidArgument` |
| 401 / 403 / 404 / 409 | `Unauthenticated` / `PermissionDenied` / `NotFound` / `Aborted` |
| 429 | `ResourceExhausted` |
| 500 | `Internal` |
| 501 | `Unimplemented` |
| 502 / 503 | `Unavailable` |
| 504 | `DeadlineExceeded` |
| 其他 | `Unknown` |

状态消息保留 `GatewayError.Message`；`status.WithDetails(&errdetails.ErrorInfo{Reason: 枚举名（如 UNKNOWN_MODEL）, Domain: "gateway.v1", Metadata: {"code": 小写错误码, "retry_after": 秒}})`，与 Kratos `errors.Error.GRPCStatus()` 的结构一致，Kratos 客户端 `errors.FromError` 能还原 reason 与 metadata。

**为什么不用 Kratos 的 `httpstatus.ToGRPCCode`**：该映射表没有 502，`BadGateway`（上游服务器错误、上游连接失败、流内失败、结构化校验失败）会落到 `codes.Unknown`，客户端无法判断是依赖不可用；这里显式把 502/503 映射为 `Unavailable`，其余状态沿用 Kratos 表，并且能带 `ErrorInfo` 详情。

### 3. 验收脚本（`scripts/verify.py`）

纯 Python 3 标准库（`http.client` + `http.server` + `subprocess` + `threading`），无第三方依赖，可移植到任意有 Go 与 Python 3 的机器：

- 启动方式：默认 `go build -o <临时目录>/llm_gateway ./cmd/llm_gateway`（`--bin` 可复用已有二进制），每个阶段写一份临时 `config.yaml`（随机空闲 HTTP / gRPC 端口），`subprocess` 启动网关进程，轮询 `GET /v1/prompts` 就绪后执行检查，`finally` 中 `terminate` + 回收临时目录。
- **注意**：`-conf` 传的是目录，Kratos `file.NewSource` 会把目录下每个文件都当配置解析，所以日志文件放在系统临时目录而不是配置目录（调试时踩到过，进程报 `unsupported key: gateway.log` 直接退出）。
- 真实阶段（有 `DEEPSEEK_API_KEY`，环境变量优先，其次读项目根目录 `.env`；没有则打印 `[SKIP]` 跳过、不计入失败）：
  - 两模型调用 ×2（`content` 非空、usage 双计数 > 0、`attempts=1`）
  - 流式 SSE + TTFT ×2（`text/event-stream`、delta 拼接、`response.completed` 的 usage 与整型 `first_token_latency_ms`）
  - 结构化输出 ×4（两模型 × `response_schema` / `response_format`，`parsed == {"name":"小明","age":18}`）
  - 模板：存储列表（≥3 个模板、三个键齐全、`v2` 含 `audience`）、`?name=` 过滤、4 次模板引用、缺变量 400 `missing_prompt_variable`
  - 可观测：`/v1/traces`（≥10 条、两种协议、成功记录 token > 0、存在 `missing_prompt_variable`、存在 TTFT 非空）与 `/v1/metrics`（`total_tokens`、`by_model`、`by_protocol` 含 `avg_first_token_latency_ms`、`by_prompt` 含 v1 / v2）
  - 错误契约：非流式 4 项（未知模型 / 流式+schema / `/v1/llm` 带 `stream=true` / `timeout_seconds=121`）与流式预检 2 项（未知模型、流式+schema 都返回 400 JSON 且无 SSE 帧）
- 韧性阶段（假上游，不需要密钥）：
  - 假上游 `ThreadingHTTPServer` 实现 `POST /responses` 与 `POST /anthropic/v1/messages` 的 JSON 与 SSE 响应；通过提示词标记控制行为：`FAIL_TWICE_ONCE` / `FAIL_TWICE_STREAM` 前两次返回 503 后成功，`FAIL_AFTER_DELTA` 在 SSE 发一段 delta 后发上游失败事件；`POST /__reset` 清空计数。
  - 实例 A（`pro rpm=2`）：连续 3 次 pro → 200 / 200 / 429，`Retry-After` 为 1..60 的整数、`detail.code=rate_limited`、flash 仍 200、`by_error_code.rate_limited == 1`；再发流式 pro → 429 JSON + `Retry-After` 且无 SSE 帧。
  - 实例 B（`rpm=60`、`retry_base_delay=0.2s`）：`FAIL_TWICE_ONCE` 非流式 → 200、`attempts=3`、上游实际收到 3 次、耗时 ≥ `0.2*1.5s`；`FAIL_TWICE_STREAM` 流式 → 200、`text="mock-ok"`、trace `attempts=3` 且 TTFT 非空；`FAIL_AFTER_DELTA` → 200、两帧 `content.delta` + `response.failed`（`code=upstream_stream_failed`、`error` 非空）、无 `completed`、trace `attempts=1`；流式未知模型 → 400 JSON `unknown_model`。

### 4. README 更新

- 顶部进度改为四步完成 + 验收 25/25，列出四份变更说明。
- 「六、建议落地顺序」第 3、4 条标记 ✅。
- 新增「七、Go 版落地结果与验收」：接口状态表（含 gRPC）、SSE 帧格式与首帧前 / 后错误语义、构建 / 运行 / curl / 验收脚本用法、验收覆盖范围、「与 Python 版的已知差异（汇总）」对照表。

## 二、行为变化与注意事项

1. **`POST /v1/llm/stream` 不再 404**，且是 POST-only：Kratos 把 gorilla/mux 的 `MethodNotAllowedHandler` 指向 `http.DefaultServeMux`，错误方法（GET 等）表现为 404 而不是 405。
2. **流式入口预检错误改为 HTTP 错误状态**：未知模型 400、流式 + schema 400、缺模板变量 400、限流 429（带 `Retry-After`）、首块前上游失败 504/502，响应体是 JSON 错误信封而不是 `response.failed` 帧。Python 版只有未知模型与 schema 组合在 SSE 开始前失败，限流 / 模板变量是 200 + 失败帧；验收脚本按 Go 行为断言，跨语言客户端若要兼容两者，需同时处理「非 2xx JSON 错误」与「200 流内 `response.failed`」。
3. **`response.failed` 的消息键**：HTTP SSE 帧用 `error`（与 Python 一致，验收脚本与 README 按此描述）；gRPC `LLMEvent` 的字段名仍是 `error_message`。`gateway.proto` 注释已同步说明。
4. **`content.delta` 帧只有 `type` 与 `delta`**，不带 `model`（与 Python 帧完全一致）；`model` 只在 `response.completed` 中出现。
5. **SSE 响应会带分块传输**（Go 对未设 `Content-Length` 的 HTTP/1.1 流式响应使用 chunked），`curl -N`、浏览器 `EventSource`（实际是 `fetch` 流）与 Python `http.client` 都正常；反向代理需关闭缓冲（已发 `X-Accel-Buffering: no`，nginx 也可配 `proxy_buffering off`）。
6. **gRPC 错误从 `Unknown` 变为带 reason 的状态**：对只关心 `codes.*` 的客户端是行为增强；`codes.Unavailable` 通常被 gRPC 客户端视为可重试，与网关错误目录里上游 502/503 的 `retryable=true` 一致，但限流 `ResourceExhausted` 附带的 `retry_after` 在 `ErrorInfo.Metadata` 里，需要客户端读取 metadata，而不是 gRPC 层面的 `Retry-After`。
7. **验收脚本会启动真实 DeepSeek 调用**：默认跑真实阶段（约 17 次模型调用、20–40 秒）；CI 或本地不想消耗额度时用 `--skip-real`。脚本日志落在系统临时目录的 `llm_gateway_verify_*.log`，失败时会打印最后 25 行。
8. **`gateway_grpc_test.go` 的 gRPC 服务注册要求 Todo 服务非 nil**：生成的 `RegisterTodoServiceServer` 会对接口做 nil 检查，测试里传入 `&service.TodoService{}` 占位（生产由 Wire 注入真实实例）。

## 三、验证记录

| 检查 | 命令 | 结果 |
|---|---|---|
| 代码生成 | `buf generate --template buf.gen.yaml --path api/gateway/v1/gateway.proto` | 通过，仅注释更新 |
| 编译 / 静态检查 | `go build ./...`、`go vet ./...`、`gofmt -l internal/ cmd/` | 通过 |
| 全量单测（竞态） | `go test ./internal/... -race -count=1` | `biz` 15、`data` 17、`server` 14、`service` 12，全部 ok |
| 真实 SSE 冒烟 | 启动 `./llm_gateway -conf ./configs` 后 `curl -sN POST /v1/llm/stream` | 见下 |
| 验收脚本（完整） | `python3 scripts/verify.py` | **25/25 通过** |
| 验收脚本（无密钥模式） | `python3 scripts/verify.py --skip-real` | 6/6 通过 |

真实 SSE 冒烟输出：

- `deepseek-v4-pro`：两帧 `content.delta`（`"你好"`、`"世界"`）+ `response.completed`（`usage={input_tokens:87, output_tokens:34}`、`first_token_latency_ms:1422`）。
- `deepseek-v4-flash`：两帧 delta + `response.completed`（`usage={input_tokens:34, output_tokens:3}`、`first_token_latency_ms:289`）。
- `POST /v1/llm/stream` 未知模型 → `HTTP/1.1 400`、`Content-Type: application/json`、`{"detail":{"code":"unknown_model",...}}`；`stream=true` + `response_schema` → 400 `unsupported_combination`。

验收脚本完整运行（25/25）：

- 真实阶段 19 项全过：两模型非流式与流式（TTFT：pro 1430ms、flash 478ms）、结构化 4/4 得到 `{"age":18,"name":"小明"}`、模板存储 / 过滤 / 引用 4 次 / 缺变量、traces 13 条（双协议 + 流式 TTFT + `missing_prompt_variable`）、metrics（13 次调用、1815 tokens、按模型 / 协议 / 模板分类齐全）、非流式 4 类错误码、流式预检 2 类错误。
- 韧性阶段 6 项全过：限流 `pro=[(200,None,None),(200,None,None),(429,'60','rate_limited')]`、流式限流 429 JSON、重试 `attempts=3 upstream_calls=3 elapsed=0.79s`、流式首块前重试 `trace_attempts=3 ttft=2`、首块后 `frames=[content.delta, response.failed(upstream_stream_failed)] trace_attempts=1`、流式未知模型 400。

## 四、遗留与后续可选事项

| 项 | 说明 |
|---|---|
| 跨语言验收脚本 | 当前 `scripts/verify.py` 按 Go 版响应结构断言（包装对象、trace 空串）；若要一份脚本同时跑 Python / Go，需要把 `prompts` / `traces` 的包装差异做成适配开关，或让 Python 版也返回包装对象 |
| 流式结构化输出 | 两版都明确禁止 `stream` + `response_schema`；若将来要支持「流式 JSON 校验」，需要在 `biz.Stream` 里累积 delta、结束时校验，再决定是否发 `response.completed` |
| 进程内存储 | trace、metrics、限流窗口均在内存，重启清空、多实例不共享；多实例部署需换 Redis（脚手架已有 `data.redis` 配置但未接入） |
| gRPC 健康检查 / 反射 | 脚手架默认开启 reflection 与内置 health server，已随 `NewGRPCServer` 保留，验收未覆盖 |
| Python 版遗留 | `service/provider.py` 无引用未删除（Python 版遗留项，与本步无关） |
