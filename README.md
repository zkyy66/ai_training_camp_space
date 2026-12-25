# aI_training_camp_space

AI 训练空间：每周一道训练题，用不同语言各实现一遍，重在对照"同一份契约在两种技术栈下长什么样"。

## 目录结构

```text
week01/
├── practice_exercises.md    第 1 周题目：LLM API、Prompt 与结构化输出
├── README.md                双版本总览：项目流程 / 架构 / 差异 / 快速开始
├── python_version/llm_gateway/   Python 版（FastAPI，验收 19/19）
└── golang_version/llm_gateway/   Go 版（Kratos v3，验收 25/25，单测 58 项）
```

## 已完成

| 周次 | 题目 | 版本 | 入口 |
|---|---|---|---|
| week01 | 统一抽象层 + 双协议 LLM 网关（流式 / 结构化输出 / 提示词版本 / 可观测性 / 限流重试） | Python · Go | [`week01/README.md`](./week01/README.md) |

week01 两版共用同一份对外契约（接口路径、字段名、错误体、SSE 帧格式），差异（框架、校验、响应包装、流式预检错误、超时语义、gRPC）与踩坑记录都汇总在 [`week01/README.md`](./week01/README.md)；各版本内部细节见 `python_version/llm_gateway/README.md`、`golang_version/llm_gateway/README.md` 及 `golang_version/llm_gateway/docs/step1~4-changes.md`。
