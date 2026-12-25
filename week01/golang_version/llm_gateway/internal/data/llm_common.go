package data

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"llm_gateway/internal/biz"
)

const (
	// maxErrorBodyBytes bounds how much of an upstream error body is read for
	// the normalized error message.
	maxErrorBodyBytes = 1 << 20 // 1 MiB
	// maxResponseBodyBytes bounds a non-streaming success body.
	maxResponseBodyBytes = 8 << 20 // 8 MiB
	// sseScannerBuffer is the per-line SSE buffer limit. bufio.Scanner defaults
	// to 64 KiB; long JSON events (large schemas, completions) can exceed it.
	sseScannerBuffer = 1 << 20 // 1 MiB
)

// apiKey reads the upstream API key from the environment variable named in the
// model config. The key itself never lives in configs/config.yaml.
func apiKey(cfg *biz.ModelConfig) (string, error) {
	if cfg.APIKeyEnv == "" {
		return "", biz.GatewayMisconfigured("模型未配置 api_key_env")
	}
	key := os.Getenv(cfg.APIKeyEnv)
	if key == "" {
		return "", biz.GatewayMisconfigured(fmt.Sprintf("Gateway 模型凭据未配置: 环境变量 %s 为空", cfg.APIKeyEnv))
	}
	return key, nil
}

// endpointURL joins the configured base URL with a protocol path.
func endpointURL(baseURL, path string) string {
	return strings.TrimRight(baseURL, "/") + path
}

// withTimeout derives a context bounded by timeout. An existing, tighter
// deadline is preserved.
func withTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return ctx, func() {}
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= timeout {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// normalizeTransportError maps a net/http or context error onto a
// GatewayError. Caller-initiated cancellation is returned as context.Canceled
// so retry layers can tell it apart from an upstream failure.
func normalizeTransportError(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return biz.UpstreamTimeout()
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return biz.UpstreamTimeout()
	}
	return biz.UpstreamConnectionError(err)
}

// normalizeHTTPStatusError maps an upstream non-2xx response onto a
// GatewayError: 429 -> upstream_rate_limited (retryable), 5xx ->
// upstream_server_error (retryable), other 4xx -> upstream_bad_request
// (non-retryable, upstream status preserved).
func normalizeHTTPStatusError(status int, body []byte) *biz.GatewayError {
	message := upstreamErrorMessage(body)
	switch {
	case status == http.StatusTooManyRequests:
		return biz.UpstreamRateLimited(message)
	case status >= http.StatusInternalServerError:
		return biz.UpstreamServerError(message)
	default:
		return biz.UpstreamBadRequest(status, message)
	}
}

// upstreamErrorMessage extracts a human readable message from an upstream
// error body, covering both Anthropic/OpenAI shapes ({"error":{"message":..}}
// and {"message":..}) and falling back to the raw text.
func upstreamErrorMessage(body []byte) string {
	trimmed := strings.TrimSpace(string(body))
	if trimmed == "" {
		return "上游返回空错误响应"
	}
	var payload struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &payload); err == nil {
		if msg := strings.TrimSpace(payload.Error.Message); msg != "" {
			return msg
		}
		if msg := strings.TrimSpace(payload.Message); msg != "" {
			return msg
		}
	}
	if len(trimmed) > 500 {
		trimmed = trimmed[:500]
	}
	return trimmed
}

// doJSON posts a JSON payload and returns the raw 2xx body. Timeouts and
// upstream status codes are normalized onto *biz.GatewayError.
func doJSON(
	ctx context.Context,
	client *http.Client,
	url string,
	headers map[string]string,
	payload any,
	timeout time.Duration,
) ([]byte, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode upstream request: %w", err)
	}
	ctx, cancel := withTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build upstream request: %w", err)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, normalizeTransportError(ctx, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	if err != nil {
		return nil, normalizeTransportError(ctx, err)
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return nil, normalizeHTTPStatusError(resp.StatusCode, respBody)
	}
	return respBody, nil
}

// streamSSE posts a JSON payload and reads the response as Server-Sent Events.
// handle is called once per complete event with its data payload; returning an
// error stops reading and surfaces that error unchanged. Non-2xx responses and
// transport failures are normalized onto *biz.GatewayError.
func streamSSE(
	ctx context.Context,
	client *http.Client,
	url string,
	headers map[string]string,
	payload any,
	timeout time.Duration,
	handle func(data []byte) error,
) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode upstream request: %w", err)
	}
	ctx, cancel := withTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build upstream request: %w", err)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}

	resp, err := client.Do(req)
	if err != nil {
		return normalizeTransportError(ctx, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= http.StatusBadRequest {
		errorBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		return normalizeHTTPStatusError(resp.StatusCode, errorBody)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), sseScannerBuffer)

	var dataLines []string
	dispatch := func() error {
		if len(dataLines) == 0 {
			return nil
		}
		data := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		return handle([]byte(data))
	}
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case line == "":
			if err := dispatch(); err != nil {
				return err
			}
		case strings.HasPrefix(line, "data:"):
			// Only the data payload is used: both protocols carry the event
			// kind inside the JSON body, so the "event:" line is redundant.
			dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
	}
	if err := scanner.Err(); err != nil {
		return normalizeTransportError(ctx, err)
	}
	return dispatch()
}

// firstTokenTimer marks how long the first text delta takes.
type firstTokenTimer struct {
	started time.Time
	firstMs *int64
}

func newFirstTokenTimer() *firstTokenTimer {
	return &firstTokenTimer{started: time.Now()}
}

func (t *firstTokenTimer) mark() {
	if t.firstMs == nil {
		ms := time.Since(t.started).Milliseconds()
		t.firstMs = &ms
	}
}

// schemaConstraint is appended as a system instruction whenever a structured
// output schema is requested. Measured against DeepSeek: the native json_schema
// on both protocols does not reliably enforce field names (the model returned
// localized keys), so the constraint is a second layer of defense alongside the
// adapter-level schema option and the gateway's own validation.
func schemaConstraint(schema map[string]any) string {
	raw, err := json.Marshal(schema)
	if err != nil {
		raw = []byte("{}")
	}
	return "只返回一个合法 JSON 对象，字段名和类型必须严格符合下列 JSON Schema，" +
		"不要使用其他键名，不要输出 Markdown 或额外文字：" + string(raw)
}
