# Agent LLM Gateway

统一抽象层 + 双协议适配器（OpenAI Responses API / Anthropic Messages API）的 LLM 网关，提供流式输出、结构化输出、提示词版本管理、可观测性与韧性基础。

> 本文件正文为使用指南；**改造前的现状差距清单、两种协议的区别、目标架构、选型决策与四步落地顺序完整保留在文末「附录」**。

## 一、快速开始

```bash
cd /Users/yaoyuan/soft/ai_training/ai_training_camp_space/week01/python_version/llm_gateway

# 1. 安装依赖（项目 .venv 已就绪时可跳过）
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# 2. 配置凭据（.env 已被 .gitignore 排除，勿提交）
cat > .env <<'EOF'
DEEPSEEK_API_KEY=你的密钥
DEEPSEEK_BASE_URL=https://api.deepseek.com
PRO_RPM=60
FLASH_RPM=60
EOF

# 3. 在 llm_gateway 目录内启动（导入路径为 from model... / from service...）
.venv/bin/uvicorn api.main:app --reload --port 8000
```

> PyCharm 中把 `llm_gateway` 目录标为 **Sources Root**，解释器选项目内 `.venv`。

### 环境变量

| 变量 | 默认值 | 说明 |
|---|---|---|
| `DEEPSEEK_API_KEY` | 必填 | 两种协议共用凭据 |
| `DEEPSEEK_BASE_URL` | `https://api.deepseek.com` | 上游根地址 |
| `PRO_RPM` / `FLASH_RPM` | `60` | 按模型独立限流阈值（每分钟请求数） |
| `GATEWAY_MAX_ATTEMPTS` | `3` | 最大尝试次数（含首次） |
| `GATEWAY_RETRY_BASE_DELAY` | `0.5` | 指数退避基数（秒）；jitter 限制在当次上限 `[cap/2, cap]` 内 |
| `GATEWAY_RATE_WINDOW_SECONDS` | `60` | 按模型限流的滑动窗口长度（秒） |
| `PRO_PROVIDER_MODEL` / `FLASH_PROVIDER_MODEL` | `deepseek-v4-pro` / `deepseek-flash` | 上游模型 ID 覆盖 |

### 模型与协议映射

| 请求 `model` | 上游协议 | 端点 | 上游模型 ID |
|---|---|---|---|
| `deepseek-v4-pro` | OpenAI Responses API | `POST /responses` | `deepseek-v4-pro` |
| `deepseek-v4-flash` | Anthropic Messages API | `POST /anthropic/v1/messages` | `deepseek-flash` |

## 二、接口一览

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/llm` | 统一入口：默认非流式 JSON 响应；`stream=true` 时同路径返回 SSE |
| POST | `/v1/llm/stream` | SSE 兼容别名，事件为 `content.delta` / `response.completed` / `response.failed` |
| GET | `/v1/prompts` | 外置模板库中的模板、版本与 `${var}` 变量，支持 `?name=` / `?version=` 过滤 |
| GET | `/v1/traces` | 每次调用的审计记录（含 token、成本、延迟、TTFT、协议、模板版本） |
| GET | `/v1/metrics` | 按模型 / 协议 / 模板 / 错误码分类统计 token、成本、延迟、TTFT |

统一错误响应：`{"detail": {"code": "...", "message": "..."}}`；限流 429 附带 `Retry-After` 头。

## 三、curl 示例

### 1. 两个模型调用

```bash
curl -s -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"只说：你好"}]}'

curl -s -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4-flash","messages":[{"role":"user","content":"只说：你好"}]}'
```

### 2. 流式输出（SSE + TTFT）

```bash
curl -N -X POST http://127.0.0.1:8000/v1/llm/stream \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4-flash","messages":[{"role":"user","content":"只说：你好世界"}]}'
```

末尾 `response.completed` 事件包含 `usage` 与 `first_token_latency_ms`：

- `usage` 字段：`input_tokens` / `output_tokens` / `cached_tokens` / `reasoning_tokens` / `cache_creation_tokens` / `usage_known`。上游没报用量时 `usage_known=false`、计数为 0 占位（不代表真实 0），trace / metrics 的 `unknown_usage_calls` 同步统计；成本仍按 input/output 总价计算。
- 成功终态：Responses 必须是 `response.completed`，Anthropic 必须是 `message_stop`；上游提前 EOF 或 `response.incomplete` 归为 `upstream_stream_incomplete`（502，可重试）。首块前失败按退避重试，首块后失败在流内发 `response.failed` 并保留已收到的用量。
- 流式预检（组合校验、模型、限流、模板、适配器）在写响应头之前完成：失败按统一错误信封返回 HTTP 状态码 + JSON（429 带 `Retry-After`），不会先回 200 再在 SSE 里报错。

### 3. 结构化输出（`response_format` / `response_schema` 均为合法字段）

```bash
curl -s -X POST http://127.0.0.1:8000/v1/llm \
  -H "Content-Type: application/json" \
  -d '{
    "model":"deepseek-v4-pro",
    "messages":[{"role":"user","content":"返回JSON：名字小明，年龄18"}],
    "response_format":{
      "type":"object",
      "properties":{"name":{"type":"string"},"age":{"type":"integer"}},
      "required":["name","age"],
      "additionalProperties":false
    }
  }'
```

### 4. 提示词模板存储、版本引用与变量替换

```bash
# 查看外置模板库（可按 name / version 过滤）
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
```

模板外置在 `prompts/templates.json`，由 `service/prompt_service.py` 按 `(name, version)` 加载索引，使用 `${var}` 占位符；内置 `knowledge_decision:v1`、`knowledge_decision:v2`、`support_reply:v1` 三个样例，可直接在 JSON 中增删模板或版本。

### 5. 可观测数据

```bash
curl -s http://127.0.0.1:8000/v1/traces
curl -s http://127.0.0.1:8000/v1/metrics
```

### 6. 限流 429 验证

另起一个低阈值实例，连发 3 次即可看到第 3 次返回 `429 rate_limited` 与 `Retry-After`，且另一模型不受影响：

```bash
PRO_RPM=2 .venv/bin/uvicorn api.main:app --port 8001
for i in 1 2 3; do
  curl -s -i -X POST http://127.0.0.1:8001/v1/llm \
    -H "Content-Type: application/json" \
    -d '{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"hi"}]}' | head -n 1
done
```

## 四、验证脚本

覆盖全部六大功能（两模型调用、流式、结构化、模板、可观测、重试与限流），其中重试与限流采用受控故障注入，其余均打真实接口：

```bash
.venv/bin/python scripts/verify.py
```

最近一次运行结果：**24/24 通过**（含流式预检 HTTP 契约、统一入口 `stream=true`、未知用量标记、限流窗口过期恢复与持续失败 `attempts` 断言）。

单元测试（`unittest`，19 项，覆盖退避上限内抖动、失败 attempts、用量未知与保留、流式成功终态 / 缺终态 / `response.incomplete`、流式预检 HTTP 响应、限流窗口恢复）：

```bash
.venv/bin/python -m unittest discover -s tests -v
```

### 评审反馈修复（已落地）

| 项 | 落地做法 |
|---|---|
| 统一入口 | `/v1/llm` 按 `stream` 分派 SSE / JSON；`/v1/llm/stream` 保留别名 |
| 流式终态 | 适配器要求 `response.completed` / `message_stop`；缺终态与 `response.incomplete` → `upstream_stream_incomplete`（502，可重试） |
| 用量口径 | `Usage` 增加 `cached_tokens` / `reasoning_tokens` / `cache_creation_tokens` / `usage_known`；trace / metrics 同步字段与 `unknown_usage_calls`；结构化校验失败与流式中断保留已收用量 |
| 退避 | jitter 限制在 `[cap/2, cap]`；`retry_call` 在异常上保留真实 `attempts`，失败 trace 不再显示 0 |
| 流式预检 | `prepare_stream` 在 `StreamingResponse` 之前完成全部预检（含 `stream` + schema 的 400 `unsupported_combination`） |
| 限流窗口 | 窗口可配置（`GATEWAY_RATE_WINDOW_SECONDS`），验收脚本用 1 秒窗口验证 429 → 过期恢复 200 |

## 五、项目结构

```
api/main.py                      FastAPI 入口、统一错误码处理、/v1/prompts、/v1/metrics
model/config.py                  模型配置、协议类型、RPM、计费
model/schemas.py                 Pydantic 请求/响应/模板/Trace 模型、GatewayError
prompts/templates.json           外置提示词模板库（多模板、多版本、${var} 占位符）
service/adapters/base.py         Provider 抽象接口、StreamResult、UpstreamError
service/adapters/factory.py      适配器注册表与工厂（按 protocol 路由）
service/adapters/common.py       httpx 直调、异常归一化、SSE 解析、TTFT 计时
service/adapters/openai_responses.py   OpenAI Responses API 适配器
service/adapters/anthropic_messages.py Anthropic Messages API 适配器
service/gateway_service.py       预检、限流、退避重试、结构化校验、SSE 编排
service/error_codes.py           统一错误码目录（含 upstream_stream_incomplete）
service/rate_limit.py            按模型独立的滑动窗口（默认 60 秒，可配置）
service/retry.py                 指数退避重试（jitter 在 [cap/2, cap] 内）
service/metrics.py               分类统计聚合
service/trace_service.py         调用审计落内存并打日志
service/prompt_service.py        外置模板加载、列表查询与变量替换
tests/test_gateway.py            19 项 unittest（退避 / 用量 / 流式终态 / 流式预检 / 限流窗口）
scripts/verify.py                24 项验收脚本
```

---

## 附录：改造分析与协议区别

> 以下完整保留改造前梳理的差异点、两种协议的区别、目标架构、选型决策与落地顺序，并标注实际落地状态，供教学复盘。

### A. 现状与要求对照

| 要求 | 改造前代码 | 改造内容（计划） | 实际落地 |
|---|---|---|---|
| 两种 API 协议 | `MODEL_CONFIGS` 只有 `general-primary` / `general-backup`，都指向 `api.deepseek.com`；`provider` 是模块级单例 `OpenAICompatibleProvider()`，走 `chat.completions.create` | `ModelConfig` 加 `protocol` 字段；新增 `service/adapters/`（Responses / Anthropic 两套实现）+ 工厂按 `model` 动态路由 | ✅ 已落地 |
| 统一抽象层 | `Provider` Protocol 已定义 `complete` / `stream`，方向正确，但 `gateway_service.py` 直接 `from openai import ...` 判异常，抽象被漏穿 | 异常归一化到 `GatewayError` / `UpstreamError`，`gateway_service` 不 import 任何厂商 SDK | ✅ 已落地 |
| 流式 SSE | 已有 `encode_sse` + `stream_with_fallback`，只解 Chat Completions 的 delta；流式 usage 写死 0、没有首 Token 延迟 | 两套适配器各自把上游事件流翻译成统一 `content.delta`；末尾事件带回真实 usage 和 TTFT | ✅ 已落地 |
| 结构化输出 | 请求字段叫 `response_schema`（不是 `response_format`），且 `extra="forbid"`；支持 `json_schema` / `json_object` + `jsonschema.validate` 兜底 | 兼容 `response_format` 字段名；Responses 用 `text.format`，Anthropic 用 `output_format` / 提示约束 + 网关层校验 | ✅ 已落地（另加系统级 schema 约束） |
| 提示词版本管理 | `PROMPT_TEMPLATES` 硬编码在 `config.py`，仅 `knowledge_decision v1`；`${var}` 变量替换、版本引用已可用 | 模板外置成 JSON / 独立模块，补多版本样例；加 `/v1/prompts` 便于验收证明「模板存储」 | ✅ 已落地：`prompts/templates.json` 外置 3 个样例（含 `knowledge_decision` v1/v2），`service/prompt_service.py` 加载与渲染，`GET /v1/prompts` 查询，trace / metrics 记录模板版本 |
| 可观测性 | `CALL_TRACES` 内存列表 + `logger.info`，有单次 token / cost / latency；没有分类统计、没有 TTFT | `CallTrace` 加 `first_token_latency_ms`；新增 `/v1/metrics` 按 model / 协议 / 模板 / 状态汇总 token、延迟、成本 | ✅ 已落地（并加 `protocol`） |
| 韧性基础 | `is_retryable` 只认 OpenAI SDK 异常；重试 `range(2)` 即仅 2 次尝试、固定 `sleep(0.1)`；完全没有限流和 429 | 统一错误码表 + 指数退避（带 jitter）+ 按 model 独立滑动窗口，超限返回 HTTP 429 + `Retry-After` | ✅ 已落地（默认 60 秒，可用 `GATEWAY_RATE_WINDOW_SECONDS` 配置；jitter 在 `[cap/2, cap]` 内） |

### B. 两种上游 API 协议的区别（实测确认）

训练要求将两个模型映射到不同协议，这是适配器层存在的理由：

- **DeepSeek v4 pro → OpenAI Responses API**：`POST https://api.deepseek.com/responses`，模型 ID `deepseek-v4-pro`
- **DeepSeek V4 flash → Anthropic Messages API**：`POST https://api.deepseek.com/anthropic/v1/messages`，模型 ID `deepseek-flash`（`/v1/messages` 返回 404）

| 维度 | OpenAI Responses API (`deepseek-v4-pro`) | Anthropic Messages API (`deepseek-flash`) |
|---|---|---|
| 端点 | `/responses` | `/anthropic/v1/messages` |
| 鉴权 | `Authorization: Bearer <key>` | `x-api-key` + `anthropic-version: 2023-06-01` |
| 请求输入 | `input`（字符串或消息数组） | `messages`，`system` 为顶层字段 |
| 必填字段 | `model` | `model` + `max_tokens` |
| 结构化输出 | `text.format = {"type": "json_schema", "name": ..., "strict": true, "schema": ...}` | `output_format = {"type": "json_schema", "schema": ...}` |
| 流式事件 | `response.output_text.delta` / `response.completed` | `message_start` / `content_block_delta` / `message_delta` |
| usage 字段 | `input_tokens` / `output_tokens`（`response.completed`） | `input_tokens`（`message_start`）+ `output_tokens`（`message_delta`） |

**实测踩坑点**：两个模型默认都会输出 reasoning / thinking 块，适配器只取 `output_text` / `type == "text"`，流式忽略 `reasoning_text.delta` / `thinking_delta`；原生 `json_schema` 在 DeepSeek 上不稳定强制字段名（常返回中文键），故两个适配器都叠加了 `schema_constraint` 系统约束作为双保险。这些差异全部止步于 `service/adapters/`，`api/main.py` 与 `gateway_service.py` 不感知具体协议。

### C. 目标架构

```
FastAPI 入口 (/v1/llm, /v1/llm/stream, /v1/prompts, /v1/traces, /v1/metrics)
  ↓
横切层：按模型限流(429) · 指数退避重试(≤3) · 统一错误码 · Token / TTFT 采集
  ↓
Provider 抽象接口 + 适配器工厂：complete() / stream()，按 model 动态路由
  ↓                                  ↓
OpenAI Responses Adapter        Anthropic Messages Adapter
(DeepSeek v4 pro)               (DeepSeek V4 flash)
```

### D. 选型决策（已落地）

1. **`response_format` 字段名**：与 `response_schema` 均接受，统一映射到内部 `response_schema`（同时兼容 `{"type":"json_schema","json_schema":{"schema":...}}` 包装形式）。
2. **Anthropic 端点**：已实测官方同时支持两种协议，共用 `DEEPSEEK_API_KEY`，无需代理。
3. **重试语义**：最多 3 次总尝试（含首次），指数退避 + jitter；仅对可重试的上游错误（超时、连接错误、5xx、上游 429）重试，网关自身限流 429 不重试。
4. **主备 fallback**：关闭自动跨协议切换，按 `model` 固定路由（配置中保留 `fallback_model` 字段备用）。
5. **限流阈值**：每模型独立滑动窗口（默认 60 秒，`GATEWAY_RATE_WINDOW_SECONDS` 可改），默认 60 RPM，通过 `PRO_RPM` / `FLASH_RPM` 配置，超限 429 + `Retry-After`。

### E. 建议落地顺序（均已执行）

1. ✅ 配置 + 适配器抽象与工厂
2. ✅ 两个协议适配器（含异常归一化、usage、TTFT）
3. ✅ 横切层（限流、退避重试、统一错误码、metrics 统计）
4. ✅ README（启动指南 + curl 示例）+ 覆盖全部功能点的验证脚本（`scripts/verify.py`，24/24 通过）+ 单元测试 19 项
5. ✅ 评审反馈修复：统一入口 `stream=true` 分派 SSE、流式成功终态校验、用量分类与 `usage_known`、退避抖动上限、流式预检前置、限流窗口可配置与恢复断言
