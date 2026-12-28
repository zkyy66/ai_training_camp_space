# Week 01 · LLM Gateway（Python / Go 双版本）

同一道训练题（见 [`practice_exercises.md`](./practice_exercises.md)）用两种语言各实现一遍：**统一抽象层 + 双协议适配器**的 LLM 网关，支持流式输出、结构化输出、提示词版本管理、可观测性与韧性基础。

| 版本 | 路径 | 技术栈 | 验收状态 |
|---|---|---|---|
| Python 版 | [`python_version/llm_gateway`](./python_version/llm_gateway) | FastAPI + uvicorn + httpx + Pydantic + jsonschema | `scripts/verify.py` 24/24 通过，单测 19 项 |
| Go 版 | [`golang_version/llm_gateway`](./golang_version/llm_gateway) | Kratos v3 + Wire + Proto (buf) + net/http + gRPC | `scripts/verify.py` 32/32 通过，单测 76 项通过（另 1 项 live 跳过，`-race`） |

两版共用同一份对外契约：接口路径、请求字段名（`response_schema` / `response_format` / `timeout_seconds`）、统一错误体、SSE 帧格式都对齐，所以同一套 curl 和验收思路可以互相对照；差异集中在**实现层**与**少数被语言/框架约束的边界行为**。

---

## 一、项目流程

两版都按同样的四步推进，先立契约与配置，再写协议适配器，再补横切能力，最后接流式与验收。

| 步骤 | 做什么 | Python 版落点 | Go 版落点 | Go 版变更说明 |
|---|---|---|---|---|
| ① 配置 + 抽象与工厂 | 模型/协议/RPM 配置、Provider 接口、适配器工厂、启动入口 | `model/config.py`、`model/schemas.py`、`service/adapters/base.py`、`factory.py` | `internal/conf/conf.proto` + `configs/config.yaml`、`api/gateway/v1/*.proto`、`internal/data/data.go`（去 DB 强依赖） | `docs/step1-changes.md` |
| ② 双协议适配器 | OpenAI Responses / Anthropic Messages 两套实现：鉴权、请求体、响应解析、异常归一化、usage、TTFT | `service/adapters/openai_responses.py`、`anthropic_messages.py`、`common.py` | `internal/biz/gateway.go`（`LLMProvider` 接口与 DO）、`internal/biz/gateway_error.go`、`internal/data/{llm_common,openai_responses,anthropic_messages,llm_factory}.go` | `docs/step2-changes.md` |
| ③ 横切层 | 按模型限流、指数退避重试、统一错误码、模板渲染、结构化校验、trace / metrics、参数校验与统一错误信封 | `service/{gateway_service,error_codes,rate_limit,retry,metrics,trace_service,prompt_service}.py`、`api/main.py`、`prompts/templates.json` | `internal/biz/{ratelimit,retry,prompt,trace,metrics,llm_usecase}.go`、`internal/service/gateway.go`、`internal/server/http.go` | `docs/step3-changes.md` |
| ④ 流式 + 验收 + 文档 | 原生 SSE 端点、验收脚本、README | `api/main.py` 的 `/v1/llm/stream`（`StreamingResponse`）、`scripts/verify.py`、`README.md` | `internal/server/sse.go`、`internal/server/grpc_errors.go`、`internal/server/grpc.go`、`scripts/verify.py`、`README.md` | `docs/step4-changes.md` |
| ⑤ 评审反馈修复 | 统一入口分派 SSE、流式成功终态、用量分类与 `usage_known`、退避抖动上限、流式预检前置、限流窗口可配置与恢复断言 | `api/main.py`、`service/{gateway_service,rate_limit,retry,error_codes,metrics,trace_service}.py`、`service/adapters/*`、`tests/test_gateway.py`、`scripts/verify.py` | `internal/server/sse.go`、`internal/biz/{llm_usecase,ratelimit,retry,trace,metrics,gateway_error}.go`、`internal/data/*`、`internal/service/gateway.go`、`scripts/verify.py` | [`评审反馈修复变更说明.md`](./评审反馈修复变更说明.md)（双版本统一变更说明）、`作业评审反馈与问题核实及分析.md`（含实施记录） |

模型与协议映射（两版一致）：

| 请求 `model` | 上游协议 | 端点 | 上游模型 ID |
|---|---|---|---|
| `deepseek-v4-pro` | OpenAI Responses API | `POST /responses` | `deepseek-v4-pro` |
| `deepseek-v4-flash` | Anthropic Messages API | `POST /anthropic/v1/messages` | `deepseek-flash` |

---

## 二、架构

两版是同一个分层，只是边界的约束方式不同（Python 靠约定，Go 靠 `AGENTS.md` + 包可见性 + Wire）。

```
HTTP 客户端（curl / 验收脚本）
   │
   ▼
入口层
   Python: api/main.py（FastAPI 路由 + 异常处理器，/v1/llm 按 stream 分派 JSON / SSE）
   Go:     internal/server/sse.go（/v1/llm 与 /v1/llm/stream）+ api/gateway/v1 生成的 handler
   │  校验 / DTO→DO / response_format 拆包
   ▼
用例编排层（限流 · 退避重试 · 模板渲染 · 结构化校验 · trace/metrics）
   Python: service/gateway_service.py + prompt/rate_limit/retry/metrics/trace
   Go:     internal/biz/llm_usecase.go + ratelimit/retry/prompt/trace/metrics
   │  按 protocol 取适配器
   ▼
适配器工厂（ProviderFactory）
   │
   ├──► OpenAI Responses 适配器 ──► DeepSeek /responses（deepseek-v4-pro）
   │
   └──► Anthropic Messages 适配器 ─► DeepSeek /anthropic/v1/messages（deepseek-flash）
```

一次非流式调用的完整链路：

1. **入口校验与分派**：统一入口 `/v1/llm` 默认走非流式 JSON，`stream=true` 时同路径切到 SSE（`/v1/llm/stream` 保留为兼容别名）；模型在白名单里、`messages` 非空、`timeout_seconds` 在 0~120、`stream` 与 `response_schema` 互斥（两个入口统一 400 `unsupported_combination`）；`response_format`（含 `json_schema` 包装）拆包成内部 `response_schema`。
2. **限流**：按 `model` 独立滑动窗口（默认 60 秒；Python 用 `GATEWAY_RATE_WINDOW_SECONDS`、Go 用 `llm.rate_window` 配置），超限返回 429 + `Retry-After`；一次请求只扣一次额度，重试不重复扣。
3. **模板渲染**：若带 `prompt{name, version, variables}`，按 `(name, version)` 从 `prompts/templates.json` 取模板、用 `${var}` 替换，未知模板 / 缺变量直接报错。
4. **路由**：由 `model` 查出 `protocol`，从工厂取对应适配器；协议差异（鉴权头、`system` 位置、`max_tokens`、结构化字段名、流式事件名、usage 位置）全部止步于适配器。
5. **调用**：适配器发请求，超时由请求 `timeout_seconds` 控制；拿到完整响应后只取 `output_text` / `type=text` 内容（两个模型默认都会输出 reasoning/thinking 块，必须过滤）。
6. **重试**：仅对可重试的上游错误（连接错误、超时、5xx、上游 429、流式缺成功终态）做指数退避 + jitter，最多 3 次总尝试（含首次）；jitter 限制在当次指数上限内 `[cap/2, cap]`；网关自身限流 429 不重试。持续失败时 trace 记录真实 attempts 与 `usage_known=false`。
7. **结构化校验**：若指定了 schema，先用系统级 schema 约束提高命中率，再在网关层用 JSON Schema 库校验：非法 JSON → `invalid_json`，不满足 schema → `schema_validation_failed`（校验在拿到完整结果后进行，不重试）。
8. **审计与统计**：每次调用写一条 trace（request_id、model、protocol、prompt 版本、token 明细与 `usage_known`、成本、延迟、TTFT、attempts、status、error_code），`/v1/metrics` 按 model / protocol / prompt / error_code 聚合，并统计 `unknown_usage_calls`。

流式链路与上面相同，差别在第 5 步起：两版都先在写响应头之前完成预检（模型 / 限流 / 模板 / 适配器 / 组合校验），预检失败按统一错误信封返回 HTTP 状态码 + JSON（429 带 `Retry-After`）；首块前失败可重试，已发出文本块后失败不重试，改为在流内发 `response.failed` 后再结束。必须收到协议的成功终态（Responses `response.completed`、Anthropic `message_stop`）才算成功，上游提前 EOF 或 `response.incomplete` 归为 `upstream_stream_incomplete`（502，可重试）；流式 usage（含明细与 `usage_known`）与 TTFT 在 `response.completed` 帧返回，失败时 trace 保留已收到的用量。

Python 模块与 Go 包的对应关系：

| 关注点 | Python（`llm_gateway/` 下） | Go（`internal/` 下，另见 `api/`、`configs/`、`prompts/`） |
|---|---|---|
| 对外契约 | `model/schemas.py` | `api/gateway/v1/gateway.proto`、`error_reason.proto` |
| 配置 | `model/config.py` + `.env` | `conf/conf.proto` + `configs/config.yaml`（密钥仍走 `.env`） |
| 入口 | `api/main.py` | `server/http.go`、`server/sse.go`、`server/grpc.go`、`server/grpc_errors.go` |
| DTO 校验与转换 | `api/main.py` + Pydantic | `service/gateway.go` |
| 用例编排 | `service/gateway_service.py`、`prompt_service.py`、`rate_limit.py`、`retry.py`、`metrics.py`、`trace_service.py`、`error_codes.py` | `biz/llm_usecase.go`、`prompt.go`、`ratelimit.go`、`retry.go`、`metrics.go`、`trace.go`、`gateway_error.go` |
| 协议适配 | `service/adapters/*` | `data/*`（`llm_common.go`、`openai_responses.go`、`anthropic_messages.go`、`llm_factory.go`） |
| 模板库 | `prompts/templates.json` | `prompts/templates.json`（同一份样例，3 个模板） |

---

## 三、两版差异

### 1. 实现与框架

| 维度 | Python 版 | Go 版 |
|---|---|---|
| 语言 / 版本 | Python 3.13 | Go 1.27 |
| Web 框架 | FastAPI + uvicorn，接口与校验直接用 Pydantic 声明 | Kratos v3：HTTP + gRPC 双协议，契约 proto-first（buf 生成） |
| 上游客户端 | `httpx`（异步） | 共享 `*http.Client` + `context` 贯穿 |
| 配置方式 | `.env` + 环境变量，`model/config.py` 读入 | `configs/config.yaml`（proto 生成 `conf`），支持 `${VAR:default}` 占位；密钥由 godotenv 从 `.env` 注入，不写进 yaml |
| 依赖注入 | 模块级单例与直接 import | Wire 生成 `wire_gen.go`，改依赖后 `make all` |
| 校验 | Pydantic 自动校验，Schema 违规 → 422 `invalid_request`；`stream+schema` 在流式预检统一 400 `unsupported_combination` | `internal/service/gateway.go` 手写校验，违规 → 400 `invalid_request`；`stream+schema` 两个入口统一 400 `unsupported_combination`（`biz.Stream` 预检阶段） |
| 代码生成 | 无需生成步骤 | `api/`、`conf`、`openapi.yaml`、`wire_gen.go` 由 `make all` 生成，生成物不手改 |

### 2. 行为与契约差异（对接时需要知道）

| 项 | Python 版 | Go 版 | 原因 |
|---|---|---|---|
| `/v1/prompts`、`/v1/traces` 响应 | 裸数组 | `{"prompts":[...]}` / `{"traces":[...]}` | proto 响应必须是 message，不能是 repeated 顶层 |
| `/v1/metrics` | `totals` / `by_model` / `by_protocol` / `by_prompt` / `by_error_code` | 同键名、同结构 | 有意对齐 |
| trace 中未赋值的字符串 | `null` | `""` | proto3 字符串没有 null；聚合时归入 `unknown` / `none` |
| 整数与可选字段的 JSON 输出 | 数字、`null` | protojson 默认把 int64 输出成字符串、省略 optional；已加响应编码器改回数字并补 `null` | protojson 默认行为 |
| 流式入口的**首块前**错误（未知模型、限流、缺模板变量、上游失败） | HTTP 状态码 + JSON 错误体（400 / 429 + `Retry-After` / 502 / 504） | HTTP 状态码 + JSON 错误体（同左） | 两版都已把预检前置到写响应头之前 |
| 流式入口的**首块后**错误 | `response.failed` 帧 | `response.failed` 帧（`{"type","code","error"}`），正常结束流 | 两版一致，不重试、不重复文本 |
| `timeout_seconds` 语义 | httpx 逐次读超时（整个流可超过该值） | 整次调用总超时（含读完整个流），`context.WithTimeout` 贯穿 | 语言/客户端差异 |
| `stream=true` 打到 `/v1/llm` | 200 SSE（统一入口按 `stream` 分派；`/v1/llm/stream` 保留为别名） | 200 SSE（同左；HTTP 原生 handler 分派） | 对齐题面「`/v1/llm` 支持 `stream=true`」 |
| `stream` + `response_schema` | 两个入口统一 400 `unsupported_combination` | 两个入口统一 400 `unsupported_combination` | 两版都在流式预检阶段拒绝（Go 的 gRPC 一元 `CreateLLMResponse` 仍拒绝 `stream=true`） |
| 用量字段 | `input_tokens` / `output_tokens` / `cached_tokens` / `reasoning_tokens` / `cache_creation_tokens` / `usage_known` | 同左 | 两版口径一致；成本仍按 input/output 总价计算，明细仅记录 |
| 流式缺成功终态 / `response.incomplete` | `upstream_stream_incomplete`（502，可重试） | 同左 | 两版适配器都要求成功终态；首块前重试，首块后流内 `response.failed` |
| 限流窗口配置 | `GATEWAY_RATE_WINDOW_SECONDS`（默认 60） | `llm.rate_window`（默认 `60s`） | 窗口可配置，验收脚本用 1 秒窗口验证过期恢复 |
| 额外字段 | 422 `invalid_request` | 400 `invalid_request`（protojson 不丢弃未知字段） | 校验实现不同 |
| gRPC | 无 | `GatewayService/StreamLLM` 等，错误映射成 gRPC 状态并附 `ErrorInfo{reason, metadata:{code, retry_after}}`；gRPC 一元 `CreateLLMResponse` 仍拒绝 `stream=true`（流式走 `StreamLLM`） | Go 版用的是 Kratos 双协议脚手架；HTTP 统一入口的 SSE 分派只在 HTTP 层做 |
| GET `/v1/llm/stream` | 405 | 404（Kratos 路由器把 MethodNotAllowed 交给默认 mux） | 框架行为，已验证 |

### 3. 工程与测试

| 维度 | Python 版 | Go 版 |
|---|---|---|
| 并发安全 | asyncio 单线程，状态在内存即可 | 多用 goroutine：limiter / traces / metrics 全部 `sync.Mutex` 保护，跑 `-race` |
| 测试方式 | `scripts/verify.py` 24 项（真实接口 + 受控故障注入），另有 `tests/test_gateway.py` 单测 19 项（退避区间、尝试次数、用量未知、流式终态、流式预检 HTTP、限流窗口恢复） | 单测 76 项通过（biz 24 / data 19 / server 18 / service 15，另 1 项 live 默认跳过；mock 上游 + 真实 gRPC server），另有 `scripts/verify.py` 32 项（真实 22 项 + 内置假上游韧性 10 项） |
| 依赖数据库 | 无 | 脚手架原本启动即连 MySQL + auto_migrate；已改成 `DB()` 惰性打开，不连库也能启动（`Todo` 示例保留） |
| 工具链注意 | 仅需 venv + requirements | Go 1.27 下原 `grpc v1.81.1` / `x/net v0.54.0` 编译失败，已升到 `grpc v1.86.0` / `x/net v0.63.0` |
| 遗留 | `service/provider.py` 未被引用，可删 | 无 |

### 4. 为什么这些差异可以接受

对外契约（路径、字段名、错误体、SSE 事件）都已对齐，验收脚本断言的是行为而非实现。剩下的差异分两类：一类是框架强约束（protojson 的 int64、404/405、proto 无 null），已在编码器或客户端断言中明确处理；另一类是刻意取舍（流式预检错误用 HTTP 状态码、超时改为总超时），都记进了两版各自的 README 与 `docs/step*-changes.md`。

---

## 四、快速开始

两版默认都占 **8000 端口**，同时跑时给其中一个换端口。都需要 `DEEPSEEK_API_KEY`，`.env` 已在 `.gitignore` 中，不要提交。

### Python 版

```bash
cd week01/python_version/llm_gateway

# 1. 依赖（项目内 .venv 已存在时可跳过）
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# 2. 凭据
cat > .env <<'EOF'
DEEPSEEK_API_KEY=你的密钥
DEEPSEEK_BASE_URL=https://api.deepseek.com
PRO_RPM=60
FLASH_RPM=60
EOF

# 3. 在 llm_gateway 目录内启动（导入路径是 from model... / from service...）
.venv/bin/uvicorn api.main:app --reload --port 8000

# 4. 验收
.venv/bin/python scripts/verify.py
```

可选环境变量：`GATEWAY_MAX_ATTEMPTS`（默认 3）、`GATEWAY_RETRY_BASE_DELAY`（默认 0.5 秒）、`GATEWAY_RATE_WINDOW_SECONDS`（限流滑动窗口，默认 60 秒）、`PRO_PROVIDER_MODEL` / `FLASH_PROVIDER_MODEL`。

### Go 版

```bash
cd week01/golang_version/llm_gateway

# 1. 凭据（在当前项目目录建 .env，godotenv 自动读取；baseUrl 变量名是 LLM_BASE_URL）
cat > .env <<'EOF'
DEEPSEEK_API_KEY=你的密钥
LLM_BASE_URL=https://api.deepseek.com
EOF

# 2. 启动（HTTP :8000，gRPC :9000）
go run ./cmd/llm_gateway -conf ./configs
# 或 go build -o bin/llm_gateway ./cmd/llm_gateway && ./bin/llm_gateway -conf ./configs

# 3. 验收（只用 Python 3 标准库）
python3 scripts/verify.py                 # 真实 22 项 + 假上游韧性 10 项
python3 scripts/verify.py --skip-real     # 无密钥时只跑假上游：限流 / 重试 / 流式失败 / 缺终态
python3 scripts/verify.py --bin ./bin/llm_gateway   # 复用已编译二进制

# 4. 改过 proto / conf / 依赖注入后
make all
```

### 共用的 curl 冒烟（两版通用，端口按实际改）

```bash
# 非流式
curl -s -X POST http://127.0.0.1:8000/v1/llm -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"只说：你好"}]}'

# 流式（SSE，统一入口 stream=true；两版都支持）
curl -N -X POST http://127.0.0.1:8000/v1/llm -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-v4-flash","stream":true,"messages":[{"role":"user","content":"只说：你好世界"}]}'

# 兼容别名（等价）
curl -N -X POST http://127.0.0.1:8000/v1/llm/stream -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-v4-flash","messages":[{"role":"user","content":"只说：你好世界"}]}'

# 结构化输出
curl -s -X POST http://127.0.0.1:8000/v1/llm -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"返回JSON：名字小明，年龄18"}],
       "response_schema":{"type":"object","properties":{"name":{"type":"string"},"age":{"type":"integer"}},
       "required":["name","age"],"additionalProperties":false}}'

# 模板 / 审计 / 统计
curl -s http://127.0.0.1:8000/v1/prompts
curl -s http://127.0.0.1:8000/v1/traces
curl -s http://127.0.0.1:8000/v1/metrics
```

---

## 五、接口契约（两版共用）

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/llm` | 统一入口：默认非流式 JSON（返回 `request_id` / `model` / `content` / `parsed` / `usage` / `latency_ms` / `attempts`）；`stream=true` 时同路径返回 SSE |
| POST | `/v1/llm/stream` | SSE 兼容别名，帧类型 `content.delta` / `response.completed` / `response.failed` |
| GET | `/v1/prompts` | 模板列表与变量，支持 `?name=&version=`；Go 版包装为 `{"prompts":[...]}` |
| GET | `/v1/traces` | 调用审计；Go 版包装为 `{"traces":[...]}` |
| GET | `/v1/metrics` | 按模型 / 协议 / 模板 / 错误码聚合 |

统一错误体：`{"detail":{"code":"...","message":"..."}}`，限流 429 带 `Retry-After`。

用量口径：`usage` 含 `input_tokens` / `output_tokens` / `cached_tokens` / `reasoning_tokens` / `cache_creation_tokens` / `usage_known`；上游未报用量时 `usage_known=false`、计数为 0 占位。流式缺少成功终态或收到 `response.incomplete` 返回 `upstream_stream_incomplete`（502，可重试）。

---

## 六、踩坑记录（两版共通 + Go 特有）

- 两个模型默认都会输出 reasoning / thinking 块，响应与流式都只取 `output_text` / `type=text`。
- DeepSeek 的 `json_schema` 不稳定强制字段名（常返回中文键），两版都在适配器里叠加系统级 schema 约束 + 网关层校验双保险。
- `deepseek-v4-flash` 走 Anthropic 协议时上游 ID 是 `deepseek-flash`，端点必须带 `/anthropic` 前缀（`/v1/messages` 返回 404）。
- Go 版：Kratos HTTP server 的 `timeout` 默认是 **1 秒**，删掉 yaml 里的配置也不会关；代码里对未配置的情况显式传 `http.Timeout(0)`，否则真实调用全部超时。
- Go 版：`-conf` 传目录时 Kratos 的 file source 会解析目录下**所有文件**，日志文件不能放在配置目录里（验收脚本已改用系统临时目录）。
- Go 版：`string(枚举)` 得到的是数字字符，写错误 reason 要用 `.String()`。
- 测试脚本会自己起临时网关进程、选空闲端口；`pkill` 掉的后台进程退出码 143 属正常清理。
- Go 版：Kratos `srv.Route` 对同一路径重复注册时先注册的 handler 不会命中（gorilla/mux first-match），因此 `gateway.proto` 不再给 `CreateLLMResponse` 声明 `google.api.http`，`/v1/llm` 与 `/v1/llm/stream` 统一由 `internal/server/sse.go` 的原生 handler 承接；`openapi.yaml` 只反映生成路由，这两个入口以 README 为准。
- Python 版：FastAPI 的 `StreamingResponse` 一旦开始发送就无法改状态码，流式预检必须在构造响应前完成（`prepare_stream`）。
