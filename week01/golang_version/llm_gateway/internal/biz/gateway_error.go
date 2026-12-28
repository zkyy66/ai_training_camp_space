package biz

import (
	"context"
	"errors"
	"fmt"
	"strings"

	v1 "llm_gateway/api/gateway/v1"
)

// GatewayError is the unified error carried from biz and data to the transport
// layer. Code is the lowercase form of Reason (for example "rate_limited"),
// which is what the HTTP error body exposes as detail.code.
type GatewayError struct {
	Reason     v1.ErrorReason
	Code       string
	Message    string
	HTTPStatus int
	Retryable  bool
	// RetryAfter is the number of seconds a client should wait before
	// retrying. Zero means the Retry-After header is omitted.
	RetryAfter int
}

// Error implements the error interface.
func (e *GatewayError) Error() string { return e.Message }

// IsRetryable reports whether a retry layer may attempt the call again.
func (e *GatewayError) IsRetryable() bool { return e.Retryable }

type errorSpec struct {
	status    int
	retryable bool
}

// errorCatalog mirrors Python's ERROR_CATALOG: every error reason has a fixed
// HTTP status and retryability. It is the single source of truth for the
// status codes the transport layer renders.
var errorCatalog = map[v1.ErrorReason]errorSpec{
	v1.ErrorReason_UNKNOWN_MODEL:                 {status: 400},
	v1.ErrorReason_UNSUPPORTED_COMBINATION:       {status: 400},
	v1.ErrorReason_INVALID_REQUEST:               {status: 400},
	v1.ErrorReason_STRUCTURED_OUTPUT_UNSUPPORTED: {status: 400},
	v1.ErrorReason_UNKNOWN_PROMPT_TEMPLATE:       {status: 400},
	v1.ErrorReason_MISSING_PROMPT_VARIABLE:       {status: 400},
	v1.ErrorReason_PROMPT_TEMPLATE_INVALID:       {status: 500},
	v1.ErrorReason_RATE_LIMITED:                  {status: 429},
	v1.ErrorReason_UPSTREAM_RATE_LIMITED:         {status: 429, retryable: true},
	v1.ErrorReason_UPSTREAM_TIMEOUT:              {status: 504, retryable: true},
	v1.ErrorReason_UPSTREAM_CONNECTION_ERROR:     {status: 502, retryable: true},
	v1.ErrorReason_UPSTREAM_SERVER_ERROR:         {status: 502, retryable: true},
	v1.ErrorReason_UPSTREAM_BAD_REQUEST:          {status: 400},
	v1.ErrorReason_UPSTREAM_STREAM_FAILED:        {status: 502, retryable: true},
	v1.ErrorReason_UPSTREAM_STREAM_INCOMPLETE:    {status: 502, retryable: true},
	v1.ErrorReason_INVALID_JSON:                  {status: 502},
	v1.ErrorReason_SCHEMA_VALIDATION_FAILED:      {status: 502},
	v1.ErrorReason_GATEWAY_MISCONFIGURED:         {status: 503},
	v1.ErrorReason_ADAPTER_NOT_REGISTERED:        {status: 503},
	v1.ErrorReason_MODEL_UNAVAILABLE:             {status: 503, retryable: true},
}

// NewGatewayError builds a GatewayError with the status and retryability from
// the error catalog.
func NewGatewayError(reason v1.ErrorReason, message string) *GatewayError {
	spec, ok := errorCatalog[reason]
	if !ok {
		spec = errorSpec{status: 502}
	}
	return &GatewayError{
		Reason:     reason,
		Code:       strings.ToLower(reason.String()),
		Message:    message,
		HTTPStatus: spec.status,
		Retryable:  spec.retryable,
	}
}

// AdapterNotRegistered reports a protocol with no registered adapter.
func AdapterNotRegistered(protocol Protocol) *GatewayError {
	return NewGatewayError(
		v1.ErrorReason_ADAPTER_NOT_REGISTERED,
		fmt.Sprintf("协议 %s 尚未注册适配器", protocol),
	)
}

// GatewayMisconfigured reports missing gateway-side configuration such as an
// unset API key environment variable.
func GatewayMisconfigured(message string) *GatewayError {
	return NewGatewayError(v1.ErrorReason_GATEWAY_MISCONFIGURED, message)
}

// UpstreamRateLimited normalizes an upstream 429.
func UpstreamRateLimited(message string) *GatewayError {
	return NewGatewayError(v1.ErrorReason_UPSTREAM_RATE_LIMITED, "上游限流: "+message)
}

// UpstreamTimeout normalizes an upstream timeout or deadline.
func UpstreamTimeout() *GatewayError {
	return NewGatewayError(v1.ErrorReason_UPSTREAM_TIMEOUT, "上游请求超时")
}

// UpstreamConnectionError normalizes a transport-level failure.
func UpstreamConnectionError(err error) *GatewayError {
	return NewGatewayError(v1.ErrorReason_UPSTREAM_CONNECTION_ERROR, fmt.Sprintf("上游连接失败: %v", err))
}

// UpstreamServerError normalizes an upstream 5xx or malformed success body.
func UpstreamServerError(message string) *GatewayError {
	return NewGatewayError(v1.ErrorReason_UPSTREAM_SERVER_ERROR, "上游服务错误: "+message)
}

// UpstreamBadRequest normalizes a non-retryable upstream 4xx. The upstream
// status is preserved when it is a valid 4xx so the gateway does not turn an
// authentication failure into a generic 400.
func UpstreamBadRequest(status int, message string) *GatewayError {
	e := NewGatewayError(v1.ErrorReason_UPSTREAM_BAD_REQUEST, "上游请求被拒绝: "+message)
	if status >= 400 && status < 500 {
		e.HTTPStatus = status
	}
	return e
}

// UpstreamStreamFailed normalizes an error event inside an upstream stream.
func UpstreamStreamFailed(message string) *GatewayError {
	return NewGatewayError(v1.ErrorReason_UPSTREAM_STREAM_FAILED, message)
}

// UpstreamStreamIncomplete reports an upstream stream that ended (EOF or
// response.incomplete) before its success terminal event.
func UpstreamStreamIncomplete(message string) *GatewayError {
	return NewGatewayError(v1.ErrorReason_UPSTREAM_STREAM_INCOMPLETE, message)
}

// InvalidRequest reports a malformed or out-of-range request parameter.
func InvalidRequest(message string) *GatewayError {
	return NewGatewayError(v1.ErrorReason_INVALID_REQUEST, message)
}

// UnknownModel reports a model name that is not configured on the gateway.
func UnknownModel(model string) *GatewayError {
	return NewGatewayError(v1.ErrorReason_UNKNOWN_MODEL, fmt.Sprintf("模型不在 Gateway 允许列表中: %s", model))
}

// UnsupportedCombination reports mutually exclusive request options.
func UnsupportedCombination(message string) *GatewayError {
	return NewGatewayError(v1.ErrorReason_UNSUPPORTED_COMBINATION, message)
}

// UnknownPromptTemplate reports a prompt selection whose (name, version) does
// not exist in the template library.
func UnknownPromptTemplate(name, version string) *GatewayError {
	return NewGatewayError(v1.ErrorReason_UNKNOWN_PROMPT_TEMPLATE, fmt.Sprintf("Prompt 模板不存在: %s:%s", name, version))
}

// MissingPromptVariable reports a ${var} placeholder with no supplied value.
func MissingPromptVariable(name string) *GatewayError {
	return NewGatewayError(v1.ErrorReason_MISSING_PROMPT_VARIABLE, "缺少 Prompt 变量: "+name)
}

// PromptTemplateInvalid reports an unreadable or malformed template file.
func PromptTemplateInvalid(message string) *GatewayError {
	return NewGatewayError(v1.ErrorReason_PROMPT_TEMPLATE_INVALID, "Prompt 模板文件不合法: "+message)
}

// RateLimited reports the gateway's own per-model RPM limit. RetryAfter is the
// number of seconds until the oldest hit leaves the sliding window.
func RateLimited(model string, rpm, retryAfter int) *GatewayError {
	e := NewGatewayError(v1.ErrorReason_RATE_LIMITED, fmt.Sprintf("模型 %s 超过限流阈值 %d RPM", model, rpm))
	e.RetryAfter = retryAfter
	return e
}

// InvalidJSON reports that the model did not return valid JSON while
// structured output was requested.
func InvalidJSON() *GatewayError {
	return NewGatewayError(v1.ErrorReason_INVALID_JSON, "模型没有返回合法 JSON")
}

// SchemaValidationFailed reports a structured output that does not satisfy the
// caller supplied response schema.
func SchemaValidationFailed(detail string) *GatewayError {
	message := "模型结果不符合 response_schema"
	if detail != "" {
		message += ": " + detail
	}
	return NewGatewayError(v1.ErrorReason_SCHEMA_VALIDATION_FAILED, message)
}

// asGatewayError converts any error into a *GatewayError. Caller-initiated
// cancellation keeps a stable error code for trace/transport purposes but is
// marked non-retryable so it can never be retried by accident.
func asGatewayError(err error) *GatewayError {
	var gatewayErr *GatewayError
	if errors.As(err, &gatewayErr) {
		return gatewayErr
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		e := NewGatewayError(v1.ErrorReason_UPSTREAM_CONNECTION_ERROR, "请求已取消: "+err.Error())
		e.Retryable = false
		return e
	}
	return UpstreamConnectionError(err)
}
