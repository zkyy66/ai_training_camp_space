# aI_training_camp_space

AI 训练空间：每周一道训练题，用不同语言各实现一遍，重在对照"同一份契约在两种技术栈下长什么样"。

## 背景说明

- **Python 版**：以前跟着同事学过一点，有基础但不深。学完老师的第 1.6 节课后，看到整体的 gateway 文件比较大，就结合自己的经验提前做了手动工程化（拆分模块与目录）。后面看到 1.7 节课时，工程化后的目录结构和老师给出的不太一样，但也能顺着自己的结构继续做下去；本次作业就是在之前手动工程化过的版本上做的改动。具体代码分两部分：一部分是手写的（参考老师的代码手动编写，目的是加快 Python 的学习、理解每段代码到底在做什么），另一部分是借助 AI 完成的，主要是遇到卡点、又不太知道该怎么把问题描述清楚的时候。
- **Go 版**：选用了以前工作中常用的 Kratos 框架。用 Kratos 命令行新建项目时，没注意到 Kratos 已经升级到 v3（v2 对 Go 版本有限制，而本机是 Go 1.27），脚手架按 v3 生成，后续就基于 Kratos v3 继续实现。代码是自己先写了一部分，发现整体代码量确实不少，图省事就让 CodeBuddy 基于 Python 版做了改造和编写。

## 目录结构

```text
week01/
├── practice_exercises.md                第 1 周题目：LLM API、Prompt 与结构化输出
├── README.md                            双版本总览：项目流程 / 架构 / 差异 / 快速开始
├── 作业评审反馈与问题核实及分析.md      评审反馈逐条核实、根因分析与实施记录
├── 评审反馈修复变更说明.md              评审修复的双版本（Python / Go）统一变更说明
├── python_version/llm_gateway/          Python 版（FastAPI，验收 24/24，单测 19 项）
└── golang_version/llm_gateway/          Go 版（Kratos v3，验收 32/32，单测 76 项通过）
```

## 运行前置：在各自项目目录新建 `.env`

两版都从 `.env` 读取凭据，**必须在各自的项目目录下新建**（不是本仓库根目录，也不是 `week01/` 根目录），填入自己的 DeepSeek API Key 和 Base URL：

- `week01/python_version/llm_gateway/.env`
- `week01/golang_version/llm_gateway/.env`

```bash
# Python 版
cat > week01/python_version/llm_gateway/.env <<'EOF'
DEEPSEEK_API_KEY=你的密钥
DEEPSEEK_BASE_URL=https://api.deepseek.com
EOF

# Go 版
cat > week01/golang_version/llm_gateway/.env <<'EOF'
DEEPSEEK_API_KEY=你的密钥
LLM_BASE_URL=https://api.deepseek.com
EOF
```

| 项 | Python 版 | Go 版 |
|---|---|---|
| API Key | `DEEPSEEK_API_KEY` | `DEEPSEEK_API_KEY` |
| Base URL | `DEEPSEEK_BASE_URL` | `LLM_BASE_URL`（对应 `configs/config.yaml` 的 `llm.base_url: ${LLM_BASE_URL:https://api.deepseek.com}`） |
| 读取方式 | `python-dotenv` 在 `model/config.py` 导入时加载 | `godotenv/autoload` 从启动时的当前工作目录加载 |
| 默认 Base URL | `https://api.deepseek.com` | `https://api.deepseek.com`（不写即用默认值） |

注意：

- 两版的 API Key 变量名相同，都是 `DEEPSEEK_API_KEY`；**Base URL 变量名不同**，Go 版读的是 `LLM_BASE_URL`，写 `DEEPSEEK_BASE_URL` 不会生效。
- 使用中转或代理地址时，把 Base URL 换成对应端点，密钥要与该 Base URL 匹配。
- `.env` 已在两版的 `.gitignore` 中，不要提交到仓库。
- Go 版 `.env` 按启动目录加载，要在 `golang_version/llm_gateway` 目录下启动（`-conf ./configs` 同理）。

## 已完成

| 周次 | 题目 | 版本 | 入口 |
|---|---|---|---|
| week01 | 统一抽象层 + 双协议 LLM 网关（流式 / 结构化输出 / 提示词版本 / 可观测性 / 限流重试） | Python · Go | [`week01/README.md`](./week01/README.md) |

week01 两版共用同一份对外契约（接口路径、字段名、错误体、SSE 帧格式），差异（框架、校验、响应包装、流式预检错误、超时语义、gRPC）与踩坑记录都汇总在 [`week01/README.md`](./week01/README.md)；各版本内部细节见 `python_version/llm_gateway/README.md`、`golang_version/llm_gateway/README.md` 及 `golang_version/llm_gateway/docs/step1~4-changes.md`、`step5-review-fixes.md`。

## 评审反馈与修复

week01 提交后收到作业评审反馈。逐条对照两版代码核实后，五条缺点均属实（分布略有不同：`attempts=0` 只影响 Python，流式限流返回 200 也只有 Python 有问题，Go 的流式预检原本就返回 429 + JSON）。按 **④ 流式预检 → ① 统一入口与流式终态 → ③ 退避与 attempts → ② 用量口径 → ⑤ 限流窗口恢复** 的顺序在两版中修复，并补了单测与验收脚本断言。

### 评审指出的问题 → 改后

| # | 评审指出的问题 | 改后（两版一致） |
|---|---|---|
| ①a | 统一调用入口 `/v1/llm` 拒绝 `stream=true`，与题面「支持 `stream=true` 以 SSE 返回」不符 | `POST /v1/llm` 按 `stream` 分派：`true` 返回 200 SSE，默认走 JSON；`/v1/llm/stream` 保留为兼容别名 |
| ①b | 流式上游没有成功终态就 EOF，仍照发 `response.completed` 并记成功 | 必须收到成功终态（Responses `response.completed`、Anthropic `message_stop`）；`response.incomplete` 或提前 EOF → 新错误码 `upstream_stream_incomplete`（502，可重试）；首块前重试，首块后流内 `response.failed` |
| ②a | 用量只记 `input_tokens` / `output_tokens`，缓存与推理明细丢失 | 新增 `cached_tokens` / `reasoning_tokens` / `cache_creation_tokens`；它们是 input/output 的子集，只记账不单独计价，成本公式不变 |
| ②b | 上游未报用量时记 0，与「确实为 0」无法区分，文档也未说明 | 新增 `usage_known`：`false` 表示上游未报用量、计数为 0 占位；trace / metrics / SSE 帧同步，metrics 增加 `unknown_usage_calls` |
| ②c | 结构化校验失败、流式中断时丢弃已收到的 usage | 结构化校验失败保留当次完整 usage；流式中断保留已收到的部分用量（如 Anthropic `message_start` 的 input / cache） |
| ③a | 退避抖动加在指数等待值之上，等待超过当次上限 | 等待落在 `[cap/2, cap]`，`cap = base × 2^(attempt-1)`，不超上限 |
| ③b | Python 持续失败时 trace 的 `attempts` 显示 0（Go 原本正确） | Python `retry_call` 把真实尝试次数挂在异常上，失败 trace 记录真实 attempts |
| ④ | Python 流式本地限流返回 HTTP 200，只在 SSE 事件里报失败（实际还波及模板变量、凭据预检） | 两版都在写响应头之前完成预检（组合校验 → 模型 → 限流 → 模板 → 适配器），失败返回 HTTP 状态码 + JSON 错误体（429 带 `Retry-After`）；`stream` + `response_schema` 两入口统一 400 `unsupported_combination` |
| ⑤ | 验收脚本未断言限流窗口过期后的恢复，窗口写死 60 秒 | 窗口可配置：Python `GATEWAY_RATE_WINDOW_SECONDS`、Go `llm.rate_window`（默认 60s）；验收脚本用 1 秒窗口断言 200/200/429 → 过期后恢复 200，单测注入时钟验证恢复 |

### 调用方需要知道的行为变更

- `POST /v1/llm` + `stream=true` 从 400 变为 **200 SSE**；`/v1/llm/stream` 仍可用。
- `stream` + `response_schema` / `response_format`：两版、两入口统一返回 400 `unsupported_combination`（Python 统一入口原为 422）。
- 流式缺少成功终态不再静默成功，返回 `upstream_stream_incomplete`（502，可重试）。
- 上游未报用量时 `usage_known=false`，各 token 计数为 0 占位。
- 新增配置 `llm.rate_window`（Go）与 `GATEWAY_RATE_WINDOW_SECONDS`（Python），默认 60 秒，旧配置无需改动。

### 验证结果

| 版本 | 单测 | 验收脚本 |
|---|---|---|
| Python | `unittest` 19 项全绿（退避区间、失败 attempts/usage、流式终态、流式预检 HTTP、窗口恢复） | `scripts/verify.py` **24/24 通过**（真实 DeepSeek + 假上游） |
| Go | `go test ./internal/... -race` **76 项通过**（另 1 项 live 跳过） | `scripts/verify.py` **32/32 通过**（真实 22 项 + 假上游韧性 10 项） |

详细内容：

- 问题核实、根因分析与实施记录：[`week01/作业评审反馈与问题核实及分析.md`](./week01/作业评审反馈与问题核实及分析.md)
- 双版本统一变更说明（行为变化、逐项落地、文件清单、测试与验收、兼容性）：[`week01/评审反馈修复变更说明.md`](./week01/评审反馈修复变更说明.md)
- Go 的评审修复分步入口：`week01/golang_version/llm_gateway/docs/step5-review-fixes.md`（短入口，指向合并后的变更说明）
- 两版 README 与 [`week01/README.md`](./week01/README.md) 的接口说明、差异表、验收计数已同步更新。
