from dataclasses import dataclass


@dataclass(frozen=True)
class ErrorSpec:
    status_code: int
    message: str
    retryable: bool = False


ERROR_CATALOG: dict[str, ErrorSpec] = {
    "unknown_model": ErrorSpec(400, "模型不在 Gateway 允许列表中"),
    "unsupported_combination": ErrorSpec(400, "流式输出不支持 response_schema"),
    "invalid_request": ErrorSpec(400, "请求参数不合法"),
    "structured_output_unsupported": ErrorSpec(400, "模型不支持 Structured Output"),
    "unknown_prompt_template": ErrorSpec(400, "Prompt 模板不存在"),
    "missing_prompt_variable": ErrorSpec(400, "缺少 Prompt 变量"),
    "prompt_template_invalid": ErrorSpec(500, "Prompt 模板文件不合法"),
    "rate_limited": ErrorSpec(429, "超过模型调用频率限制"),
    "upstream_rate_limited": ErrorSpec(429, "上游模型限流"),
    "upstream_timeout": ErrorSpec(504, "上游请求超时", True),
    "upstream_connection_error": ErrorSpec(502, "上游连接失败", True),
    "upstream_server_error": ErrorSpec(502, "上游服务错误", True),
    "upstream_bad_request": ErrorSpec(400, "上游请求被拒绝"),
    "upstream_stream_failed": ErrorSpec(502, "上游流式响应失败", True),
    "upstream_stream_incomplete": ErrorSpec(502, "上游流式响应未正常结束", True),
    "invalid_json": ErrorSpec(502, "模型没有返回合法 JSON"),
    "schema_validation_failed": ErrorSpec(502, "模型结果不符合 response_schema"),
    "gateway_misconfigured": ErrorSpec(503, "Gateway 模型凭据未配置"),
    "adapter_not_registered": ErrorSpec(503, "协议适配器未注册"),
    "model_unavailable": ErrorSpec(503, "模型暂不可用", True),
}


def error_spec(code: str) -> ErrorSpec:
    return ERROR_CATALOG.get(code, ErrorSpec(502, "Gateway 内部错误"))
