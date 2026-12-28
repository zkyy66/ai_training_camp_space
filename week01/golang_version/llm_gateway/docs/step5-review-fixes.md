# 评审反馈修复变更说明（Python / Go 双版本）

- 项目：`week01/golang_version/llm_gateway`（同步修改 `week01/python_version/llm_gateway`）
- 对应分析：`week01/review_feedback_analysis.md`
- 目标：按 ④ → ① → ③ → ② → ⑤ 的顺序，把作业评审的 5 条缺点与 5 条改进全部落地，并补单测与验收脚本断言
- 状态：已完成并验证
  - Python：`scripts/verify.py` **24/24 通过**；`unittest` **19 项**全绿
  - Go：`scripts/verify.py` **32/32 通过**（真实 22 + 假上游韧性 10）；`go test ./internal/... -race` 全绿（76 项通过，1 项 live 跳过）

## 一、拍板结论

1. `/v1/llm/stream` 保留为兼容别名；`POST /v1/llm` 收到 `stream=true` 时同一路径返回 SSE。
2. 「用量未知」用 `usage_known: false` 表达，`cached_tokens` / `reasoning_tokens` / `cache_creation_tokens` 记 0 占位。
3. 成本仍按 `input_tokens` / `output_tokens` 两档单价计算；新增的拆分维度只记录、不单独计价。
4. 流式缺成功终态与 `response.incomplete` 统一新增错误码 `upstream_stream_incomplete`（502，可重试）。
5. 限流滑动窗口可配置：Go `llm.rate_window`，Python `GATEWAY_RATE_WINDOW_SECONDS`，默认 60 秒。

## 二、Go 版改了什么

| 层次 | 文件 | 类型 | 说明 |
|---|---|---|---|
| proto | `api/gateway/v1/gateway.proto` | 修改 | `Usage` 加 `cached_tokens` / `reasoning_tokens` / `cache_creation_tokens` / `usage_known`；`CallTrace` 14~19、`MetricsBucket` 11~14 补对应字段；删除 `CreateLLMResponse` 的 `google.api.http` 绑定（`/v1/llm` 改由原生 handler 分派） |
| proto | `api/gateway/v1/error_reason.proto` | 修改 | 新增 `UPSTREAM_STREAM_INCOMPLETE = 20` |
| conf | `internal/conf/conf.proto`、`configs/config.yaml` | 修改 | `LLM.rate_window`（默认 `60s`），重新 `buf generate` |
| biz 契约 | `internal/biz/gateway.go`、`gateway_error.go` | 修改 | `Usage` 新字段、`UnknownUsage()` / `Known()`；错误目录加入 `UPSTREAM_STREAM_INCOMPLETE`（502、可重试）与 `UpstreamStreamIncomplete()` |
| biz 编排 | `internal/biz/llm_usecase.go` | 修改 | 限流器注入配置窗口；`Stream` 增加组合预检（schema → 模型 → 限流 → 模板 → 适配器）；`failTrace` 带 usage（结构化校验失败保留已消耗用量）；流式失败保留适配器返回的部分用量；`recordTrace` 写明细与 `UsageKnown` |
| biz 韧性 | `internal/biz/retry.go`、`ratelimit.go` | 修改 | 删除固定 100ms 抖动，等待落在 `[cap/2, cap]`；`sleep` / `jitter` 可注入便于单测；`NewModelRateLimiter(window)` 接收配置窗口，`<=0` 回落 60s |
| biz 观测 | `internal/biz/trace.go`、`metrics.go` | 修改 | trace 增明细与 `usage_known`；metrics 增明细与 `unknown_usage_calls` |
| 适配器 | `internal/data/openai_responses.go`、`anthropic_messages.go` | 修改 | 解析明细用量；缺 usage 返回 `UnknownUsage()`；流式必须见到 `response.completed` / `message_stop`，`response.incomplete` 或提前 EOF 返回 `UpstreamStreamIncomplete`；出错时返回非 nil `*StreamResult` 携带已收用量 |
| service | `internal/service/gateway.go` | 修改 | 移除 DTO 阶段的 `stream+schema` 校验（改由 `biz.Stream` 统一预检）；`encodeUsage` 映射新字段；`ListTraces` / `encodeMetricsBucket` 补字段；gRPC 一元 `CreateLLMResponse` 仍拒绝 `stream=true` |
| server HTTP | `internal/server/sse.go` | 修改 | 原生 handler 注册 `POST /v1/llm/stream`（`forceStream`）与 `POST /v1/llm`（按 `stream` 分派：SSE 或走 `ctx.Middleware` + `CreateLLMResponse` 的 JSON 响应）；SSE `usage` 帧补 4 个字段 |
| 测试 | `internal/biz/llm_usecase_test.go` | 修改 | 退避区间 / 可注入 sleep 与 jitter / 限流窗口与恢复 / 用量明细与未知 / 结构化失败保留用量 / 流式部分用量 / 缺终态重试 / 流式 schema 预检 |
| 测试 | `internal/data/llm_adapters_test.go` | 修改 | 两协议明细用量；EOF 缺终态、`response.incomplete`、Anthropic 缺 `message_stop` 保留部分用量；缺 usage → `usage_known=false` |
| 测试 | `internal/service/gateway_test.go`、`internal/server/gateway_sse_test.go` | 修改 | 预检组合校验迁移；流式用量映射；统一入口 `stream=true`；两入口 `stream+schema` 400；SSE 未知用量；可配置窗口恢复（80ms） |
| 验收脚本 | `scripts/verify.py` | 修改 | 见第四节 |

## 三、Python 版改了什么（对照）

- `model/schemas.py`：`Usage` 增加 4 个字段与 `Usage.unknown()`；`LLMRequest` 移除 `stream+schema` 的 model_validator，改由 `prepare_stream` 统一返回 400 `unsupported_combination`。
- `service/error_codes.py`：新增 `upstream_stream_incomplete`（502，可重试）。
- `service/adapters/{base,common,openai_responses,anthropic_messages}.py`：`UpstreamError` 携带已收 `usage`；解析明细用量、缺 usage 标未知；流式要求成功终态，`response.incomplete` / 提前 EOF 返回 `upstream_stream_incomplete`，Anthropic 合并 `message_start` 与 `message_delta` 用量。
- `service/retry.py`：等待落在 `[cap/2, cap]`；`retry_call` 把真实 `attempts` 挂到异常上。
- `service/rate_limit.py`：`ModelRateLimiter(window_seconds=...)` 读取 `GATEWAY_RATE_WINDOW_SECONDS`。
- `service/gateway_service.py`：`StreamSession` + `prepare_stream` 把预检前置到写响应头之前；失败 trace 保留已收用量；统一失败帧保留已收用量。
- `api/main.py`：`/v1/llm` 按 `stream` 分派 SSE / JSON；`/v1/llm/stream` 直接走 `_open_stream`。
- `tests/test_gateway.py`：新增 19 项 unittest；`scripts/verify.py` 扩展到 24 项（含 1 秒窗口恢复与持续失败 attempts 断言）。

## 四、验收脚本新增断言

- 真实阶段：模型 / 流式响应必须带 `usage_known=true` 与 `cached_tokens` / `reasoning_tokens` / `cache_creation_tokens`；统一入口 `POST /v1/llm` + `stream=true` 返回 SSE；`stream+schema` 在统一入口与别名都返回 400 `unsupported_combination`；缺模板变量在流式别名与统一入口都返回 400 JSON（不先回 200）。
- 韧性阶段（Go 假上游新增 `FAIL_ALWAYS`、`STREAM_EOF_AFTER_DELTA`、`STREAM_EOF_BEFORE_DELTA` 标记）：
  - `rate_window=1s` + `rpm=2`：200/200/429（`Retry-After: 1`），flash 不受影响，等待 1.05s 后恢复 200，`by_error_code.rate_limited` 增量断言；
  - 退避耗时限制在 `[base*0.5*3, base*3]` 区间；持续失败 trace 保留 `attempts=3` 与 `usage_known=false`；
  - `response.incomplete`（首块后）→ 流内 `response.failed`，`code=upstream_stream_incomplete`，trace `usage_known=false`；
  - Anthropic `message_start` 后缺 `message_stop` → 流内失败且 trace 保留 `input_tokens=5`、`cached_tokens=2`、`usage_known=true`；
  - 首块前缺终态 → 重试 3 次后 HTTP 502 JSON，trace `attempts=3`。

## 五、验证命令与结果

| 项 | 命令 | 结果 |
|---|---|---|
| Go 编译与静态检查 | `go build ./... && go vet ./...` | 通过 |
| Go 单测（竞态） | `go test ./internal/... -race -count=1` | 全部 ok（biz 24 / data 19 / server 18 / service 15 通过，另 1 项 live 跳过） |
| Go 验收脚本（完整） | `python3 scripts/verify.py` | **32/32 通过** |
| Python 单测 | `.venv/bin/python -m unittest discover -s tests` | 19 项 OK |
| Python 验收脚本 | `.venv/bin/python scripts/verify.py` | **24/24 通过**（真实 DeepSeek） |
