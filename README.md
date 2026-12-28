# aI_training_camp_space

AI 训练空间：每周一道训练题，用不同语言各实现一遍，重在对照"同一份契约在两种技术栈下长什么样"。

## 背景说明

- **Python 版**：以前跟着同事学过一点，有基础但不深。学完老师的第 1.6 节课后，看到整体的 gateway 文件比较大，就结合自己的经验提前做了手动工程化（拆分模块与目录）。后面看到 1.7 节课时，工程化后的目录结构和老师给出的不太一样，但也能顺着自己的结构继续做下去；本次作业就是在之前手动工程化过的版本上做的改动。具体代码分两部分：一部分是手写的（参考老师的代码手动编写，目的是加快 Python 的学习、理解每段代码到底在做什么），另一部分是借助 AI 完成的，主要是遇到卡点、又不太知道该怎么把问题描述清楚的时候。
- **Go 版**：选用了以前工作中常用的 Kratos 框架。用 Kratos 命令行新建项目时，没注意到 Kratos 已经升级到 v3（v2 对 Go 版本有限制，而本机是 Go 1.27），脚手架按 v3 生成，后续就基于 Kratos v3 继续实现。代码是自己先写了一部分，发现整体代码量确实不少，图省事就让 CodeBuddy 基于 Python 版做了改造和编写。

## 目录结构

```text
week01/
├── practice_exercises.md    第 1 周题目：LLM API、Prompt 与结构化输出
├── README.md                双版本总览：项目流程 / 架构 / 差异 / 快速开始
├── python_version/llm_gateway/   Python 版（FastAPI，验收 24/24，单测 19 项）
└── golang_version/llm_gateway/   Go 版（Kratos v3，验收 32/32，单测 76 项通过）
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

week01 两版共用同一份对外契约（接口路径、字段名、错误体、SSE 帧格式），差异（框架、校验、响应包装、流式预检错误、超时语义、gRPC）与踩坑记录都汇总在 [`week01/README.md`](./week01/README.md)；各版本内部细节见 `python_version/llm_gateway/README.md`、`golang_version/llm_gateway/README.md` 及 `golang_version/llm_gateway/docs/step1~4-changes.md`。
