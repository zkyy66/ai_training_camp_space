# 作业评审反馈 · 问题核实与分析

> 范围：`week01` 的 Python 版与 Go 版 LLM Gateway
> 状态：**分析已完成；评审项已按 ④ → ① → ③ → ② → ⑤ 全部落地并验证（见文末「五、实施记录」）**
> 日期：2026-12-28

## 一、核实总览

逐条对照两版代码，评审给出的五条缺点**全部属实**，但分布不完全一样：
第 ③ 条后半（`attempts=0`）只影响 Python，第 ④ 条（流式限流返回 200）Go 版已经正确。

| # | 点评 | Python 版 | Go 版 | 关键位置 |
|---|---|---|---|---|
| ①a | 普通调用入口拒绝 `stream=true` | 属实，400 `invalid_request` | 属实，400 `invalid_request` | `api/main.py` `/v1/llm`；`internal/service/gateway.go` |
| ①b | 上游没有成功终态就 EOF，仍发 `response.completed` | 属实 | 属实 | `service/adapters/openai_responses.py:113-123`、`anthropic_messages.py:118-133`；`internal/data/openai_responses.go:219-234`、`anthropic_messages.go:232-252` |
| ②a | 只记录 input/output，缺少缓存、推理分类 | 属实 | 属实 | 两版 `Usage` 只有两个字段；`usage_from_tokens` / `usageFromResponses` / `usageFromAnthropic` |
| ②b | 上游没有提供 usage 时记 0，文档未说明 | 属实 | 属实 | `service/adapters/common.py:usage_from_tokens`、`service/gateway_service.py:119`；Go `usageFrom*(nil)=Usage{}` |
| ②c | 结构化校验失败时丢弃已收到的 usage | 属实 | 属实 | `service/gateway_service.py:34`（`_failed_trace` 写死 0）；`internal/biz/llm_usecase.go:237`（`failTrace` 写死 `Usage{}`） |
| ③a | 抖动加在指数等待值之上，超过当次退避上限 | 属实 | 属实 | `service/retry.py:20`（`cap + rand(0,0.1)`）；`internal/biz/retry.go:55-56`（`cap + rand.N(100ms)`） |
| ③b | 持续失败的调用 trace 显示 `attempts=0` | 属实 | **不成立**，Go 记录的是 3 | `service/gateway_service.py:54/67`（`retry_call` 抛异常时不返回 attempts）；Go `retry.Do` 返回真实次数 |
| ④ | Python 流式本地限流返回 HTTP 200，仅在 SSE 事件中报失败 | 属实，**范围更大** | 正确（429 + JSON） | Python 预检全在生成器内（`gateway_service.py:99-104`）；Go 在 `biz.Stream` 预检 + `sse.go` 懒提交响应头 |
| ⑤ | 验证脚本没有配额窗口恢复的断言 | 属实 | 属实 | Python `scripts/verify.py:179-214` 用 `_hits.pop` 清掉记录；Go `scripts/verify.py:682-730` 只测 200/200/429 与 flash 不受影响 |

## 二、逐条分析

### ① 统一入口与流式终态

**①a 普通入口拒绝 `stream=true`**
- 题面要求是「支持 `stream=true`，以 SSE 格式逐块返回」，两版却都在 `/v1/llm` 直接拒绝，并另开 `/v1/llm/stream`。
- 按题面写的客户端发 `{"stream": true}` 到 `/v1/llm` 会拿到 400，这是**契约偏离**，不是风格选择。
- `week01/README.md` 目前把这条写成了「两版一致行为」，也需要一并修改。

**①b 流式未校验成功终态**
- 根因在适配器：循环结束后无条件 `yield StreamResult(...)`（Python 中 `yield StreamResult(usage=...)` 写在 `for` 之外；Go 的 `streamSSE` 返回 `nil` 后直接返回 `StreamResult`），没有任何「是否见过成功终态」的标记。
- Responses 的成功终态是 `response.completed`，Anthropic 是 `message_stop`。两版只是把 `response.completed` / `message_delta` 当作 usage 来源，并没有把它当成「已成功」的凭据；`response.incomplete`、`message_stop` 完全没识别。
- 后果：上游正常断开（finish 之前断连）或返回 `response.incomplete` 时，调用方收到 `content.delta...` + `response.completed`，trace 记为 `status=success`。

### ② 用量口径

**②a 分类丢失**
- 两版 `Usage` 只有 `input_tokens` / `output_tokens`，协议里明确的明细全被丢弃：
  - Responses：`input_tokens_details.cached_tokens`、`output_tokens_details.reasoning_tokens`
  - Anthropic：`cache_read_input_tokens`、`cache_creation_input_tokens`
- `cache` 是 input 的子集、`reasoning` 是 output 的子集，属于**拆分维度**而非叠加。成本公式（目前只有 input/output 两档单价）是否按缓存折扣计价是待定决策。

**②b 「记 0」没有区分「上游报了 0」与「上游没报」**
- 要显式表达「未知」，需要 `usage_known` 标记或把字段改为可空。
- Go 是 proto3（`optional int64`，现有编码器已会把 optional 补成 `null`）；Python 的 `Usage` 带 `ge=0` 校验，改动会影响 response_model、trace、聚合三处。

**②c 结构化校验失败丢用量**
- 非流式：Go 在 `parseAndValidateStructured` 失败后走 `failTrace(Usage{})`，此时 `completion.Usage` 就在作用域里；Python 的校验异常被外层 `except` 接住走 `_failed_trace`，`usage` 变量同样在手边。
- 流式更吃亏：Anthropic `message_start` 已经给出 `input_tokens`，流中断后依然记 0。

### ③ 退避与 attempts

**③a 抖动超出上限**
- 当前写法是「cap + 正向随机」：attempt=1 的 0.5s 会变成 0.5~0.6s。
- 点评要求「抖动不得超过当次指数上限」，例如 `uniform(0, cap)` 或 `cap × [0.5, 1]`。
- 两版是同一写法（Go 还多了一个与 base 无关的固定 100ms 上限）。

**③b `attempts=0` 仅 Python 非流式**
- `retry_call` 只在成功时返回 `(值, attempt)`，异常直接向上抛，外层 `attempts` 永远是初值 0。
- Python 流式不受影响（`attempts` 在 `while` 里先自增）；Go `retry.Do` 在失败路径也返回 attempt，所以只有 Python 需要修。

### ④ Python 流式预检

- `api/main.py` 的 `/v1/llm/stream` 只在返回 `StreamingResponse` 之前做了 `validate_model`；`rate_limiter.acquire`、`build_messages`（模板渲染 / 缺变量）、`get_provider` 全在 `stream_with_fallback` 生成器内部。
- Starlette 先发送响应头再迭代生成器，因此**限流、未知模板、缺模板变量、未配置凭据全部变成 200 + `response.failed` 帧**，范围比点评提到的 429 一条更广。
- Go 的 `biz.Stream` 把所有预检放在 `emit` 之前，`sse.go` 首帧才写头，所以能返回 429 / 400 / 503 JSON。

### ⑤ 限流窗口恢复断言

- 两版验收脚本都只验证了「超限返回 429、其他模型不受影响」，没有「窗口过期后恢复」。
- Python 用例甚至主动 `_hits.pop` 清掉记录，等于把窗口行为绕过去了；且窗口 60s 是常量。
- Go 的 `ModelRateLimiter` 已有 `nowFunc` 字段（未导出，同包单测可直接替换）；Python 直接用 `time.monotonic()`，需要 monkeypatch 或注入 clock。
- 真实等 60 秒不适合放进验收脚本，需要可注入时钟或可配置窗口。

## 三、改动方案与取舍

| 项 | 建议做法 | 注意事项 |
|---|---|---|
| ①a 统一入口 | Python：`/v1/llm` 收到 `stream=true` 时返回 `StreamingResponse`（去掉该路由的 `response_model` 或改手工序列化）；Go：`/v1/llm` 换成手写 HTTP handler（按 `stream` 分流 JSON / SSE），替换生成的 `CreateLLMResponse` handler，`/v1/llm/stream` 保留为兼容别名 | Go 属于动协议层，需保留现有 JSON 行为（protojson 修正、错误信封），gRPC 不变 |
| ①b 终态 | 两个适配器记录 `sawTerminal` / `sawSuccess`：Responses 认 `response.completed`，Anthropic 认 `message_stop`；EOF 时未见终态返回可重试错误（首块之后表现为 `response.failed`，不重试）；`response.incomplete` 归失败。测试：mock 上游分别给「正常终态」「只发 delta 就断」「显式 failed/incomplete」三组对照 | 需定「缺终态」错误码：复用 `upstream_stream_failed` 还是新增（要改 `error_reason.proto` 与 Python 错误目录）；Anthropic `stop_reason=max_tokens` 算成功还是失败需拍板 |
| ② 用量 | `Usage` 增加 `cached_tokens`（或 `cache_read_tokens`）、`reasoning_tokens` 与 `usage_known`；适配器按协议解析明细；未知用显式标记，trace / metrics 增加对应字段与 unknown 口径；失败分支带上已有 usage；文档补口径说明 | 响应 JSON 多字段，属对外契约扩展；成本是否按缓存 / 推理分类计价需加配置项；`metrics` totals 键增加后 Go proto 的 `MetricsSummary` 也要加字段 |
| ③ 退避 | 抖动改为上限内（`uniform(0, cap)` 或 `cap × [0.5, 1)`）；Python `retry_call` 失败时携带 attempts（自定义异常或返回结构）；测试用受控时钟 / 可注入 sleeper 核对等待区间与 `attempts=3` | Go 的 `backoff` 直接 `time.NewTimer`，需抽出 clock / sleep 注入；Python 可用 `unittest.mock` 拦 `asyncio.sleep` |
| ④ Python 流式预检 | 把 `validate_model` / `acquire` / 模板渲染 / 取 provider 提到生成器外，端点同步执行，失败直接抛 `GatewayError` 交给统一处理器（429 带 `Retry-After`）；通过后再构造 `StreamingResponse` | 与 ①a 合并：统一入口的流式分支同样必须先预检再写头 |
| ⑤ 恢复断言 | 限流时钟可注入（Python monkeypatch / Go `nowFunc`），断言「A 超限 → B 正常 → 时钟推进 61s → A 恢复 200」连续三拍；验收脚本作为可选快速用例，不真等 60s | Python 限流窗口 60s 写死，建议提成常量或参数以便单测 |

**建议实施顺序**：④（Python 预检）→ ①（统一入口 + 终态，Go 的 HTTP 层改动最大）→ ③（小且独立）→ ②（跨 schema / 响应 / metrics，改动面最广，最后做）→ ⑤（测试补齐，可随各项一起加）。

## 四、动手前需要拍板的点

1. `/v1/llm/stream` 是否保留为兼容别名（倾向保留，统一入口新增能力不破坏旧调用）。
2. `Usage` 新增字段的命名与「未知」表达：`usage_known: false` + 三个数字字段记 0，还是字段改可空（Go proto `optional` / Python `int | None`）？后者更准确，但会改响应值类型。
3. 成本是否按缓存、推理分类分别计价（要加配置项），还是仅保留明细、成本仍按 input/output 总价算？
4. 流内缺终态用哪个错误码；Anthropic `stop_reason=max_tokens` 算成功还是失败。
5. 窗口 60s 是否允许做成可配置（如 `GATEWAY_RATE_WINDOW_SECONDS`）以便验收脚本真实验证恢复。

## 五、实施记录（已落地）

按第三节建议的顺序 **④ → ① → ③ → ② → ⑤** 完成，第五节的 5 个待拍板点按下表结论执行：

| 拍板点 | 结论 |
|---|---|
| 1. `/v1/llm/stream` 是否保留 | 保留为兼容别名；`POST /v1/llm` 收到 `stream=true` 时同路径返回 SSE（两版一致，gRPC 一元 `CreateLLMResponse` 仍拒绝 `stream=true`） |
| 2. 「未知」表达 | `usage_known: false` + `cached_tokens` / `reasoning_tokens` / `cache_creation_tokens` 记 0 占位（字段类型不变，响应兼容） |
| 3. 成本口径 | 仅保留明细，不按缓存 / 推理单独计价；成本仍按 `input_tokens` / `output_tokens` 两档单价计算 |
| 4. 缺终态错误码 | 新增 `upstream_stream_incomplete`（502，可重试）；`response.incomplete` 与提前 EOF 都归入此码，Anthropic 以「缺 `message_stop`」判定 |
| 5. 窗口是否可配置 | 可配置：Python `GATEWAY_RATE_WINDOW_SECONDS`（默认 60），Go `llm.rate_window`（默认 `60s`）；验收脚本用 1 秒窗口验证恢复 |

### 逐项落点

| # | 落地结果 | 关键位置 |
|---|---|---|
| ①a 统一入口 | Python `/v1/llm` 按 `stream` 分派 `StreamingResponse` / JSON；Go 去掉 proto 的 `CreateLLMResponse` HTTP 绑定，`/v1/llm` 与 `/v1/llm/stream` 由 `internal/server/sse.go` 原生 handler 承接 | `python_version/.../api/main.py`；`golang_version/.../internal/server/sse.go`、`internal/service/gateway.go` |
| ①b 流式终态 | `response.completed` / `message_stop` 作为成功凭据；EOF 缺终态、`response.incomplete` → `upstream_stream_incomplete`（502，可重试）；首块前重试、首块后流内 `response.failed` | `service/adapters/*`；`internal/biz/gateway_error.go`、`internal/data/*` |
| ② 用量 | `Usage` 增 4 字段与 `usage_known`；trace / metrics 同步并统计 `unknown_usage_calls`；结构化校验失败与流式中断保留已收用量 | `model/schemas.py`、`service/{gateway_service,metrics,trace_service}.py`；`internal/biz/{gateway,llm_usecase,trace,metrics}.go`、`api/gateway/v1/gateway.proto` |
| ③ 退避与 attempts | 抖动落在 `[cap/2, cap]`；Python `retry_call` 在异常上挂真实 `attempts`；Go `sleep` / `jitter` 可注入 | `service/retry.py`；`internal/biz/retry.go`、`llm_usecase.go` |
| ④ Python 流式预检 | `prepare_stream` 在构造 `StreamingResponse` 前完成组合校验 → 模型 → 限流 → 模板 → 适配器；失败按统一错误信封返回 HTTP 状态码 + JSON（429 带 `Retry-After`） | `python_version/.../service/gateway_service.py`、`api/main.py` |
| ⑤ 窗口恢复 | 窗口可配置 + 可注入时钟；单测控制时钟验证 `[429, 窗口后 200]`；验收脚本真实等待 1 秒后断言恢复与 `by_error_code.rate_limited` 增量 | `service/rate_limit.py`、`tests/test_gateway.py`、`scripts/verify.py`；`internal/biz/ratelimit.go`、`internal/biz/llm_usecase_test.go`、`scripts/verify.py` |

### 验证结果

- Python：`scripts/verify.py` **24/24 通过**（真实 DeepSeek）；`unittest` **19 项**全绿。
- Go：`scripts/verify.py` **32/32 通过**（真实 22 + 假上游韧性 10）；`go test ./internal/... -race` 全绿（76 项通过，1 项 live 默认跳过）。
- 详细变更说明见 `golang_version/llm_gateway/docs/step5-review-fixes.md`；两版 README 与 `week01/README.md` 的接口契约、差异表、验收计数已同步更新。
