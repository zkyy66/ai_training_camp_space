# LLM Gateway（Go 版，基于 Kratos v3）

> 本文记录在 `golang_version/llm_gateway` 上重新实现 Python 版 LLM Gateway 时的差异点、注意事项与落地顺序，供改造对照使用。
> **实施进度**：四步全部完成，并已按评审反馈修复；验收脚本 `scripts/verify.py` **32/32 通过**（真实 DeepSeek 22 项 + 假上游韧性 10 项），单测 76 项通过（另 1 项 live 默认跳过，`go test ./internal/... -race` 全绿）。
> - 第 ① 步：LLM 配置块、对外契约、DB 强依赖移除、工具链升级（`docs/step1-changes.md`）
> - 第 ② 步：`biz` 接口与 DO、双协议适配器（OpenAI Responses / Anthropic Messages）与工厂（`docs/step2-changes.md`）
> - 第 ③ 步：限流、指数退避重试、模板渲染、结构化校验、trace / metrics、service 校验与统一错误信封（`docs/step3-changes.md`）
> - 第 ④ 步：原生 SSE handler（`POST /v1/llm/stream`）、gRPC 错误映射、验收脚本、README（`docs/step4-changes.md`）
> - 评审修复：统一入口 `POST /v1/llm` 按 `stream` 分派 SSE、流式成功终态、用量分类与 `usage_known`、退避抖动上限、流式预检、限流窗口可配置与恢复（`docs/step5-review-fixes.md`、`../../评审反馈修复变更说明.md`、`../../作业评审反馈与问题核实及分析.md`）

## 一、目标与现状

功能目标与 Python 版（`week01/python_version/llm_gateway`）对齐，六大功能验收标准一致：

| 项 | Python 版已落地能力 | Go 版需要对齐 |
|---|---|---|
| 两模型双协议 | 统一抽象层 + 适配器工厂，按 `model` 路由 | 协议差异止步于适配器，biz 不感知具体协议 |
| 流式输出 | `/v1/llm` 的 `stream=true` 与 `/v1/llm/stream` 均走 SSE（`content.delta`、`response.completed`），必须收到成功终态，末尾带 usage 明细与 TTFT | 保持同一 SSE 事件格式；统一入口按 `stream` 分派，别名保留 |
| 结构化输出 | `response_schema` / `response_format` 兼容，`jsonschema.validate` 兜底 | 必须原生支持 `json_schema` + 网关层校验 |
| 提示词版本管理 | 模板外置 `prompts/templates.json`，`${var}` 替换，`GET /v1/prompts` 查询 | 沿用同一份 JSON 模板样例 |
| 可观测性 | `CallTrace` 含 token / 成本 / 延迟 / TTFT / 协议 / 模板版本；`/v1/metrics` 分类统计 | 对外接口与字段名保持一致 |
| 韧性基础 | 统一错误码、3 次总尝试指数退避（jitter 在上限内）、按模型独立滑动窗口限流（429 + `Retry-After`，窗口可配置） | 行为与错误体结构一致；窗口用 `llm.rate_window` 配置 |

### 模型与协议映射

| 请求 `model` | 上游协议 | 端点 | 上游模型 ID |
|---|---|---|---|
| `deepseek-v4-pro` | OpenAI Responses API | `POST /responses` | `deepseek-v4-pro` |
| `deepseek-v4-flash` | Anthropic Messages API | `POST /anthropic/v1/messages` | `deepseek-flash` |

### 对外接口契约（沿用 Python 版，验收脚本可直接复用）

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/llm` | 统一入口：默认非流式 JSON（`content` / `parsed` / `usage` / `attempts` 等）；`stream=true` 时同路径返回 SSE |
| POST | `/v1/llm/stream` | SSE 兼容别名，事件 `content.delta` / `response.completed` / `response.failed` |
| GET | `/v1/prompts` | 模板列表，支持 `?name=` / `?version=` 过滤，含变量列表 |
| GET | `/v1/traces` | 调用审计记录（含 token、成本、延迟、TTFT、协议、模板版本） |
| GET | `/v1/metrics` | 按模型 / 协议 / 模板 / 错误码分类统计 |

统一错误响应：`{"detail": {"code": "...", "message": "..."}}`；限流 429 附带 `Retry-After` 头。

### 脚手架现状（改造起点）

- Kratos v3 + proto-first（buf 生成）+ Wire 依赖注入 + Ent/MySQL；`AGENTS.md` 规定了 service / biz / data 三层依赖约束。
- 示例资源 `Todo`（`api/todo/v1`）演示了 CRUD、`WatchTodos` 服务端流与 `SyncTodos` 双向流；`internal/server/http.go` 已挂 `recovery` 与 `fieldbehavior` 校验中间件。
- `configs/config.yaml`：HTTP `0.0.0.0:8000`、gRPC `0.0.0.0:9000`，**两者超时均为 `1s`**；`data.database` 默认连本机 MySQL 且 `auto_migrate: true`。
- `api/gateway/v1/gateway.proto` 仅有空 `message LLMRequest {}`，契约待定义。

## 二、必须优先解决的硬坑

| 坑 | 现状 | 处理方式 |
|---|---|---|
| 流式 SSE 不是 Kratos 默认格式 | Todo 示例的 `WatchTodos` 走 proto server-streaming，Kratos HTTP 传输输出的不是标准 `text/event-stream` 的 `data: {...}` 帧 | `/v1/llm` 与 `/v1/llm/stream` 不走生成代码：在 `internal/server/sse.go` 用 `srv.Route("/").POST(...)` 注册原生 handler（`/v1/llm` 按 `stream` 分派 JSON / SSE），手写 `Content-Type: text/event-stream`、`data: ...\n\n` 与 `Flusher.Flush()`；`gateway.proto` 去掉 `CreateLLMResponse` 的 `google.api.http` 绑定，避免同路径重复注册导致先注册路由不可达（gorilla/mux first-match）；其它接口仍走生成 handler |
| `configs/config.yaml` 超时 1 秒 | `server.http.timeout: 1s`、`grpc.timeout: 1s` | 流式与上游调用常超过 1 秒，会被 Kratos 中间件直接掐断。启动前调大或去掉，超时改由请求 `timeout_seconds` + `context.WithTimeout` 控制 |
| 错误响应契约不兼容 | Kratos 默认错误体为 `{"code": 5, "reason": "...", "message": "..."}`；Python 版验收断言的是 `detail.code`，429 还要 `Retry-After` | 自定义 `http.ErrorEncoder` 输出 `{"detail":{"code","message"}}` 并附 `Retry-After`；错误码枚举放 `api/gateway/v1/error_reason.proto`，业务错误用 `errors.BadRequest` / `errors.TooManyRequests` 等携带 reason |
| 契约还没定义 | `gateway.proto` 只有空 `LLMRequest` | 先定义 `LLMRequest` / `LLMResponse` / `Usage` / `CallTrace` / `PromptSelection` / `PromptTemplateView` 与对应 RPC，再 `make api` |

## 三、契约与配置细节

- **字段名要对齐**：proto3 JSON 默认 camelCase 且零值省略；`response_schema`、`response_format`、`timeout_seconds` 等用 `json_name` 固定为 snake_case，否则同一份 curl / 验收脚本跑不通。`response_format` 的兼容拆包（`{"type":"json_schema","json_schema":{"schema":...}}`）放在 service 层 DTO→DO 转换里，不要用 oneof 改坏脚本输入格式。
- **校验要自己写**：没有 Pydantic，`messages` 非空、`timeout_seconds` 0~120 等规则在 service 层校验；`stream` 与 `response_schema` 互斥放在 `biz.Stream` 预检（两个流式入口统一 400 `unsupported_combination`）；现有 `fieldbehavior.ValidateRequiredFields` 中间件只检查 `REQUIRED` 标记。
- **密钥与环境变量**：`configs/config.yaml` 支持 `${VAR:default}` 展开；`DEEPSEEK_API_KEY` 走环境变量，不写进 yaml（`AGENTS.md` 硬规定）。本地 `.env` 需 godotenv 或 shell export。
- **配置块**：`internal/conf/conf.proto` 增加 LLM 配置块（base_url、pro/flash 上游模型 ID、RPM、重试次数与基数、`rate_window` 限流滑动窗口、模板文件路径），改完 `make config`；生成文件（`*.pb.go`、`wire_gen.go`）一律不手改，改完 `make all`。
- **别被 DB 拖住启动**：现有 `data.NewData` 启动即 `ent.Open` 连 MySQL 并 `auto_migrate`，没起数据库进程直接失败。网关不需要存储，把 `NewData` 从 `data.ProviderSet` 去掉或换成只持有 `*http.Client` 的轻量实现。
- **Go 1.27 工具链**：脚手架原依赖 `grpc v1.81.1` + `x/net v0.54.0` 在 Go 1.27 下编译失败（`http2.TrailerPrefix` 未定义，`ent generate` 也因旧 `x/tools` 报错）。已升级到 `grpc v1.86.0`、`x/net v0.63.0`（`go.mod` 的 go 指令随之变为 1.26.0），`make all` 恢复可用。

## 四、分层与模块落位（遵守 AGENTS.md）

| 层 | 放什么 | 对应 Python 版 |
|---|---|---|
| `api/gateway/v1/*.proto` | DTO 契约、错误码枚举 | `model/schemas.py` |
| `internal/conf` + `configs/config.yaml` | LLM / 限流 / 重试 / 模板路径配置 | `model/config.py` + `.env` |
| `internal/service` | DTO ↔ DO、参数校验、错误码映射 | `api/main.py` + `model/schemas.py` |
| `internal/biz` | `LLMUsecase`（限流、重试、模板、metrics/traces 编排）、DO、`LLMProvider` 接口、错误定义 | `gateway_service.py`、`prompt_service.py`、`rate_limit.py`、`retry.py`、`metrics.py`、`error_codes.py` |
| `internal/data` | `OpenAIResponsesAdapter`、`AnthropicMessagesAdapter`、`*http.Client`、Provider 工厂 | `service/adapters/*` |
| `prompts/templates.json` | 外置模板库（与 Python 版共用样例：`knowledge_decision` v1/v2、`support_reply` v1） | `prompts/templates.json` |
| `internal/server` | HTTP / gRPC 组装、中间件、原生 SSE 路由 | `api/main.py` 入口 |

约束要点（来自 `AGENTS.md`）：

- `service` 只 import `api/...` 与 `biz`，不碰 `data`；`biz` 只为了 error reason 枚举 import `api`；`data` 实现 `biz` 声明的接口，不 import DTO。
- 适配器视为「外部系统客户端」：`biz` 声明 `LLMProvider` 接口与 `ProviderFactory`，`data` 实现并按协议注册；`*Data` 持有长生命周期 `*http.Client`。
- 限流、重试、模板、metrics 是 `biz` 内的内存组件，通过 Wire 注入；`GET /v1/prompts` 直接读外置 JSON。
- 任何依赖注入变化都走 `make all` 重新生成 `wire_gen.go`。

## 五、Go 实现细节（容易踩的点）

- `context` 贯穿全链路：上游请求用 `http.NewRequestWithContext`；流式读循环、重试等待都要能响应 `ctx.Done()`；退避用 `time.NewTimer` + `select`，不用 `time.Sleep`。
- SSE 解析用 `bufio.Scanner`，必要时用 `scanner.Buffer` 调大单行上限（默认 64KB）；按 `data:` 行的 JSON `type` 字段分流，不依赖 `event:` 行。
- 内存中的 metrics / traces / 限流窗口要 `sync.Mutex` 保护（建议跑 `go test -race`）；单实例内存即可，多实例再改脚手架已有的 Redis 配置。
- JSON Schema 校验标准库没有，引第三方库（如 `santhosh-tekuri/jsonschema/v6`）。
- 上游错误统一成自定义 error 类型（带 `Retryable() bool`），用 `errors.As` 判断，不分散在适配器里判字符串。
- 两条 Python 实测结论照搬：两个模型默认都输出 reasoning / thinking 块，只取 `output_text` 或 `type=text` 块；DeepSeek 原生 `json_schema` 不稳定强制字段名，仍需叠加系统级 schema 约束。

## 六、建议落地顺序

1. ✅ 改 `configs/config.yaml`（超时、LLM 配置块）、去掉 `NewData` 的 DB 强依赖、定义 `api/gateway/v1/gateway.proto` 并 `make all`，确认 `go run ./cmd/llm_gateway -conf ./configs` 能启动（见 `docs/step1-changes.md`）。
2. ✅ `biz` 声明 `LLMProvider` / `ProviderFactory` 接口、DO 与 `GatewayError`；`data` 实现两个协议适配器（异常归一化、SSE、usage、TTFT）并注册进 `NewProviderFactory`，单测与真实接口均验证通过。
3. ✅ `biz` 编排限流 / 指数退避 / 模板 / metrics；`service` 加参数校验、错误码映射与自定义 `ErrorEncoder`；补齐 4 个非流式接口（见 `docs/step3-changes.md`）。
4. ✅ 原生 SSE handler、gRPC 错误映射、验收脚本（对照 Python 版覆盖六大功能，另含限流 / 重试 / 流式失败用例）、更新 README（见 `docs/step4-changes.md`）。
5. ✅ 评审反馈修复：统一入口分派、流式成功终态、用量明细与 `usage_known`、退避抖动上限、流式预检、限流窗口可配置与恢复断言（见 `docs/step5-review-fixes.md`，双版本合并说明见 `../../评审反馈修复变更说明.md`）。

## 七、Go 版落地结果与验收

### 接口状态

| 方法 | 路径 | 状态 | 说明 |
|---|---|---|---|
| POST | `/v1/llm` | ✅ | 统一入口（原生 handler）：默认非流式 JSON；`stream=true` 时返回 SSE |
| POST | `/v1/llm/stream` | ✅ | SSE 兼容别名（同一原生 handler，`forceStream`） |
| GET | `/v1/prompts` | ✅ | 返回 `{"prompts":[...]}`，支持 `?name=` / `?version=` |
| GET | `/v1/traces` | ✅ | 返回 `{"traces":[...]}` |
| GET | `/v1/metrics` | ✅ | `totals` / `by_model` / `by_protocol` / `by_prompt` / `by_error_code` |
| gRPC | `GatewayService/StreamLLM` | ✅ | 与 HTTP SSE 共用 `service.StreamEvents`；错误走 gRPC 状态映射 |
| gRPC | `GatewayService/CreateLLMResponse` | ✅ | 一元调用；`stream=true` 仍拒绝并提示改用 `StreamLLM`（SSE 分派只在 HTTP 层） |

### SSE 帧格式（`POST /v1/llm` 且 `stream=true`，或别名 `POST /v1/llm/stream`）

响应头：`Content-Type: text/event-stream; charset=utf-8`、`Cache-Control: no-cache`、`X-Accel-Buffering: no`；每帧 `data: <json>\n\n`，立即 `Flush`。

```text
data: {"type":"content.delta","delta":"你好"}

data: {"type":"content.delta","delta":"世界"}

data: {"type":"response.completed","model":"deepseek-v4-pro","usage":{"input_tokens":87,"output_tokens":34,"cached_tokens":0,"reasoning_tokens":41,"cache_creation_tokens":0,"usage_known":true},"first_token_latency_ms":1422}

```

- `content.delta`：仅 `type` + `delta`，与 Python 版一致。
- `response.completed`：`type` + `model` + `usage` + `first_token_latency_ms`（上游无文本块时为 `null`）。`usage` 含 `input_tokens` / `output_tokens` / `cached_tokens` / `reasoning_tokens` / `cache_creation_tokens` / `usage_known`；上游未报用量时 `usage_known=false`、计数为 0 占位。
- `response.failed`：`type` + `code` + `error`（HTTP 线格式沿用 Python 的 `error` 键；gRPC 的 `LLMEvent` 用 `error_message` 字段承载同一消息）。
- **成功终态**：Responses 必须收到 `response.completed`，Anthropic 必须收到 `message_stop`；上游提前 EOF 或 `response.incomplete` 归为 `upstream_stream_incomplete`（502，可重试）。首块前按退避重试，首块后不再重试、流内 `response.failed`；失败 trace 保留已收到的用量（`usage_known` 视是否收到用量事件而定）。
- **首帧前出错**：响应头不落盘，按统一错误信封返回 HTTP 状态码 + `{"detail":{"code","message"}}`（例如未知模型 400、`stream` + schema 400 `unsupported_combination`、限流 429 + `Retry-After`、首块前上游失败/超时 504/502），不会先 200 再发失败帧。预检顺序：schema 组合 → 模型 → 限流 → 模板渲染 → 适配器。
- **首帧后出错**：不再重试，发一帧 `response.failed` 后正常结束流；trace 记为失败。

### 运行

```bash
# 编译并启动（本地 .env 提供 DEEPSEEK_API_KEY）
go build -o bin/llm_gateway ./cmd/llm_gateway
./bin/llm_gateway -conf ./configs
```

限流窗口在 `configs/config.yaml` 的 `llm.rate_window` 配置（默认 `60s`），退避基数为 `llm.retry_base_delay`（抖动限制在当次指数上限 `[cap/2, cap]` 内）。

### curl 示例

5 个 HTTP 接口全部可用，路径与请求字段和 Python 版一致；`/v1/prompts`、`/v1/traces` 返回包装对象（`{"prompts":[...]}` / `{"traces":[...]}`），`/v1/metrics` 结构相同。

#### 1. 两个模型非流式（`POST /v1/llm`）

```bash
curl -s -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"只说：你好"}]}'

curl -s -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4-flash","messages":[{"role":"user","content":"只说：你好"}]}'
```

#### 2. 流式 SSE（统一入口 `stream=true`，两版通用）

```bash
# 统一入口 /v1/llm + stream=true 返回 SSE
curl -N -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4-flash","stream":true,"messages":[{"role":"user","content":"只说：你好世界"}]}'

# 兼容别名 /v1/llm/stream（等价）
curl -N -X POST http://127.0.0.1:8000/v1/llm/stream \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4-flash","messages":[{"role":"user","content":"只说：你好世界"}]}'
```

末尾 `response.completed` 帧带 `usage`（含明细与 `usage_known`）与 `first_token_latency_ms`；帧格式见上一节。

#### 3. 结构化输出（`response_schema` / `response_format` 均可）

```bash
# response_schema（直接给 JSON Schema）
curl -s -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{
    "model":"deepseek-v4-pro",
    "messages":[{"role":"user","content":"返回JSON：名字小明，年龄18"}],
    "response_schema":{
      "type":"object",
      "properties":{"name":{"type":"string"},"age":{"type":"integer"}},
      "required":["name","age"],
      "additionalProperties":false
    }
  }'

# response_format（json_schema 包装，service 层会拆包成 response_schema）
curl -s -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{
    "model":"deepseek-v4-flash",
    "messages":[{"role":"user","content":"返回JSON：名字小明，年龄18"}],
    "response_format":{
      "type":"json_schema",
      "json_schema":{"name":"person","strict":true,"schema":{
        "type":"object",
        "properties":{"name":{"type":"string"},"age":{"type":"integer"}},
        "required":["name","age"],
        "additionalProperties":false
      }}
    }
  }'
```

两个模型都会返回 `parsed={"name":"小明","age":18}`。

#### 4. 提示词模板（`GET /v1/prompts` + 请求里的 `prompt` 字段）

```bash
# 列出外置模板库（可按 name / version 过滤，返回 {"prompts":[...]}）
curl -s http://127.0.0.1:8000/v1/prompts
curl -s "http://127.0.0.1:8000/v1/prompts?name=knowledge_decision"

# 引用 v1
curl -s -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{
    "model":"deepseek-v4-flash",
    "messages":[{"role":"user","content":"只说：收到"}],
    "prompt":{"name":"knowledge_decision","version":"v1","variables":{"product_name":"示例系统"}}
  }'

# 引用 v2（多变量）
curl -s -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{
    "model":"deepseek-v4-pro",
    "messages":[{"role":"user","content":"只说：收到"}],
    "prompt":{"name":"knowledge_decision","version":"v2","variables":{"product_name":"示例系统","audience":"内部运营","tone":"简洁"}}
  }'

# 缺变量 → 400 missing_prompt_variable；未知模板 → 400 unknown_prompt_template
curl -s -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{
    "model":"deepseek-v4-pro",
    "messages":[{"role":"user","content":"只说：收到"}],
    "prompt":{"name":"knowledge_decision","version":"v2","variables":{"product_name":"示例系统"}}
  }'
```

#### 5. 可观测数据（`GET /v1/traces`、`GET /v1/metrics`）

```bash
curl -s http://127.0.0.1:8000/v1/traces
curl -s http://127.0.0.1:8000/v1/metrics
```

`/v1/traces` 返回 `{"traces":[...]}`；`/v1/metrics` 返回 `totals` / `by_model` / `by_protocol` / `by_prompt` / `by_error_code`。

#### 6. 错误契约与 429 限流

```bash
# 未知模型 → 400 unknown_model（统一错误信封）
curl -s -i -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}'

# 流式入口同样：预检错误直接给 HTTP 状态码 + JSON，不会先 200 再发失败帧
curl -s -i -X POST http://127.0.0.1:8000/v1/llm/stream \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}'

# stream=true + response_schema：统一入口与别名都返回 400 unsupported_combination
curl -s -i -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4-pro","stream":true,"messages":[{"role":"user","content":"hi"}],"response_schema":{"type":"object"}}'
```

限流验证需要一个低阈值实例（改临时配置里的 `rpm`，把 pro 调成 2，flash 不动；`.env` 由当前目录加载，所以仍在项目目录内启动）：

```bash
mkdir -p /tmp/llm-gateway-rpm2
python3 - <<'PY'
src = open("configs/config.yaml").read()
first = src.replace("rpm: 60", "rpm: 2", 1)
open("/tmp/llm-gateway-rpm2/config.yaml", "w").write(first)
PY
./bin/llm_gateway -conf /tmp/llm-gateway-rpm2 &

# pro 连发 3 次：200 / 200 / 429，429 带 Retry-After（默认窗口 60s 时为 60；
# 把临时配置里的 rate_window 改成 1s 可观察到 1 秒后恢复 200）
for i in 1 2 3; do
  curl -s -o /dev/null -w "%{http_code}\n" -X POST http://127.0.0.1:8000/v1/llm \
    -H "Content-Type: application/json" \
    -d '{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"hi"}]}'
done

# flash 不受影响：仍为 200
curl -s -o /dev/null -w "%{http_code}\n" -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4-flash","messages":[{"role":"user","content":"hi"}]}'
```

### 验收脚本

```bash
# 只用 Python 3 标准库；32 项检查
python3 scripts/verify.py                # 真实 DeepSeek 22 项 + 假上游韧性 10 项
python3 scripts/verify.py --skip-real    # 无密钥时只跑假上游：限流 / 重试 / 流式失败 / 缺终态
python3 scripts/verify.py --bin ./bin/llm_gateway   # 复用已编译二进制
```

`scripts/verify.py` 为每个阶段生成临时配置、选择空闲端口启动独立网关进程，结束后回收：

- **真实阶段**（需 `DEEPSEEK_API_KEY`，环境变量或 `.env`）：两模型调用（断言 `usage_known=true` 与明细字段齐全）、两模型 SSE + TTFT、结构化输出（两模型 × `response_schema` / `response_format`）、模板存储 / 过滤 / 4 次模板引用 / 缺变量、`/v1/traces` 与 `/v1/metrics` 分类统计、错误契约（未知模型、`stream+schema` 两个入口 400、统一入口 `stream=true` 走 SSE）、流式预检（缺模板变量在别名入口与统一入口都返回 400 JSON）。
- **韧性阶段**：脚本内置假上游（实现 `/responses` 与 `/anthropic/v1/messages` 的 JSON 与 SSE 响应，提示词里带 `FAIL_TWICE_ONCE` / `FAIL_TWICE_STREAM` / `FAIL_AFTER_DELTA` / `FAIL_ALWAYS` / `STREAM_EOF_AFTER_DELTA` / `STREAM_EOF_BEFORE_DELTA` 标记触发 503、流内失败或缺少成功终态），验证按模型独立限流（`pro rpm=2`、`rate_window=1s` → 200/200/429 + `Retry-After: 1`，flash 不受影响，窗口过期后恢复 200）、流式入口限流返回 429 JSON、指数退避 3 次总尝试（抖动在 `[cap/2, cap]` 内）、持续失败 trace 保留 `attempts=3` 与 `usage_known=false`、流式首块前重试、首块后流内 `response.failed`（不重试）、流式缺成功终态的三种情况（`response.incomplete` 流内失败 `usage_known=false`；缺 `message_stop` 流内失败保留已收 input/cache 用量；首块前缺终态重试 3 次后 502 JSON）、流式预检未知模型 400 JSON。

### 与 Python 版的已知差异（汇总）

| 项 | Python 版 | Go 版 | 原因 |
|---|---|---|---|
| `/v1/prompts`、`/v1/traces` 响应 | 裸数组 | `{"prompts":[...]}` / `{"traces":[...]}` | proto 响应必须是 message，验收脚本已按包装结构断言 |
| trace 未赋值字符串 | `null` | `""` | proto3 字符串没有 null；聚合时归入 `unknown` / `none` |
| `stream` + schema | 两个入口统一 400 `unsupported_combination`（流式预检） | 两个入口统一 400 `unsupported_combination`（`biz.Stream` 预检） | 两版一致的统一错误码 |
| 未知字段 | 422 `invalid_request` | 400 `invalid_request` | protojson `DiscardUnknown=false` |
| 流式入口预检错误（限流、模板变量、首块前上游失败） | HTTP 状态码 + JSON 错误体（`prepare_stream` 前置） | HTTP 状态码 + JSON 错误体（`biz.Stream` 预检 + 首帧懒提交响应头） | 两版一致，不会先 200 再发失败帧 |
| `stream=true` 打到 `/v1/llm` | 200 SSE（统一入口分派） | 200 SSE（原生 handler 分派） | 对齐题面要求，`/v1/llm/stream` 为兼容别名 |
| 用量字段 | `input_tokens` / `output_tokens` / `cached_tokens` / `reasoning_tokens` / `cache_creation_tokens` / `usage_known` | 同左 | 口径一致；成本仍按 input/output 总价计算 |
| 流式缺成功终态 / `response.incomplete` | `upstream_stream_incomplete`（502，可重试） | 同左 | 两版都检查 `response.completed` / `message_stop` |
| 限流窗口配置 | `GATEWAY_RATE_WINDOW_SECONDS` | `llm.rate_window` | 默认 60 秒，验收脚本用 1 秒窗口验证恢复 |
| `timeout_seconds` | httpx 逐次读超时 | 整次调用总超时（含读完整个流） | `context.WithTimeout` 贯穿上游请求与读流 |
| `response.failed` 消息字段 | `error` | HTTP SSE 为 `error`，gRPC 为 `error_message` | HTTP 对齐 Python 线格式，gRPC 用 proto 字段 |
| gRPC 错误 | 无 gRPC | `*biz.GatewayError` → gRPC 状态（400→`InvalidArgument`、429→`ResourceExhausted`、502/503→`Unavailable`、504→`DeadlineExceeded`），`ErrorInfo{reason=枚举名, metadata={code,retry_after}}` | Kratos v3 无 gRPC 错误编码器，用一元 / 流拦截器补齐；502 不委托 `ToGRPCCode`（它会落到 `Unknown`） |

---

# 附：Kratos 脚手架原有说明

A project template for creating new Kratos services with HTTP and gRPC
transports, protobuf-first APIs, Wire dependency injection, OpenAPI generation,
and a small CRUD example.

Use this repository as a starting point for a new service. The included sample
resource is only reference code for API shape, layering, code generation, and
testing. Replace it with your own domain model when creating a real project.

## Create a New Project

1. Copy or generate a repository from this template.
2. Update the Go module path:

```bash
go mod edit -module github.com/your-org/your-service
```

3. Replace existing import paths that reference this template module.
4. Rename the command, service metadata, and sample API package to match your
   service.
5. Replace the sample CRUD resource with your own resource.
6. Regenerate code and verify the project:

```bash
make all
go test ./...
```

## What Is Included

- Kratos HTTP and gRPC server setup.
- Protobuf API definitions and generated Go code.
- OpenAPI generation.
- Wire-based dependency injection.
- Layered `service`, `biz`, and `data` packages.
- A lightweight in-memory repository for the sample resource.
- Unit tests for the service layer.
- Server-streaming and bidirectional-streaming examples.

## Project Layout

```text
api/                  Protobuf APIs and generated bindings
cmd/                  Application entrypoints
configs/              Local configuration
internal/server/      HTTP and gRPC server construction
internal/service/     Transport-facing service methods
internal/biz/         Usecases, entities, errors, repository interfaces
internal/data/        Repository implementations
third_party/          Protobuf dependencies
openapi.yaml          Generated OpenAPI document
```

## API Template Practices

The sample CRUD API demonstrates common conventions for Kratos projects:

- Resource-oriented methods: create, get, list, update, delete.
- HTTP annotations with `google.api.http`.
- Required fields with `google.api.field_behavior`.
- List requests with `page_size`, `page_token`, `filter`, and `order_by`.
- Pagination with `go.einride.tech/aip/pagination`.
- Partial updates with `google.protobuf.FieldMask` and `fieldmask.Update`.
- Streaming RPC definitions for one-way and bidirectional streams.

The in-memory data layer intentionally stays simple. It demonstrates flow across
layers, but does not implement a full query engine. Real repositories can apply
parsed filters and ordering in SQL, Ent, or another storage layer.

## Development Commands

Install generators:

```bash
make init
```

Regenerate API bindings and OpenAPI:

```bash
make api
```

Regenerate config protobufs:

```bash
make config
```

Run all generation steps, Wire, and module cleanup:

```bash
make all
```

Build:

```bash
make build
```

Test:

```bash
go test ./...
```

## Run Locally

```bash
go run ./cmd/llm_gateway -conf ./configs
```

Default local ports are configured in `configs/config.yaml`:

- HTTP: `0.0.0.0:8000`
- gRPC: `0.0.0.0:9000`

## Docker

```bash
docker build -t <your-image-name> .
docker run --rm -p 8000:8000 -p 9000:9000 \
  -v </path/to/your/configs>:/data/conf \
  <your-image-name>
```
