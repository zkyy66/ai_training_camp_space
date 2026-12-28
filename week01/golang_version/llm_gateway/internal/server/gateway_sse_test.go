package server

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"llm_gateway/internal/biz"
	"llm_gateway/internal/conf"

	"google.golang.org/protobuf/types/known/durationpb"
)

const streamRequestBody = `{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"只说：你好"}]}`

// parseSSEFrames splits an SSE body into decoded JSON frames, asserting the
// exact `data: <json>\n\n` framing along the way.
func parseSSEFrames(t *testing.T, body string) []map[string]any {
	t.Helper()
	if !strings.HasSuffix(body, "\n\n") {
		t.Fatalf("SSE body must end with a blank line: %q", body)
	}
	chunks := strings.Split(strings.TrimSuffix(body, "\n\n"), "\n\n")
	frames := make([]map[string]any, 0, len(chunks))
	for _, chunk := range chunks {
		if !strings.HasPrefix(chunk, "data: ") {
			t.Fatalf("frame is not prefixed with \"data: \": %q", chunk)
		}
		if strings.Contains(chunk, "\n") {
			t.Fatalf("frame contains an embedded newline: %q", chunk)
		}
		var frame map[string]any
		if err := json.Unmarshal([]byte(strings.TrimPrefix(chunk, "data: ")), &frame); err != nil {
			t.Fatalf("frame is not valid JSON: %q: %v", chunk, err)
		}
		frames = append(frames, frame)
	}
	return frames
}

func frameKeys(frame map[string]any) []string {
	keys := make([]string, 0, len(frame))
	for key := range frame {
		keys = append(keys, key)
	}
	return keys
}

func TestGatewaySSEStreamSuccess(t *testing.T) {
	ttft := int64(37)
	provider := &httpTestProvider{
		streamFn: func(_ context.Context, _ *biz.CompletionRequest, onDelta func(string) error) (*biz.StreamResult, error) {
			if err := onDelta("你"); err != nil {
				return nil, err
			}
			if err := onDelta("好 <世界>"); err != nil {
				return nil, err
			}
			return &biz.StreamResult{
				Usage: biz.Usage{
					InputTokens:     12,
					OutputTokens:    6,
					CachedTokens:    3,
					ReasoningTokens: 2,
				},
				FirstTokenLatencyMs: &ttft,
			}, nil
		},
	}
	srv := newTestHTTPServer(t, provider, nil)

	rec := doRequest(t, srv, http.MethodPost, "/v1/llm/stream", streamRequestBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("content-type = %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("cache-control = %q", cc)
	}
	if rec.Header().Get("X-Accel-Buffering") != "no" {
		t.Errorf("x-accel-buffering = %q", rec.Header().Get("X-Accel-Buffering"))
	}
	// Non-ASCII and markup characters must not be escaped in the payload.
	if raw := rec.Body.String(); !strings.Contains(raw, "好 <世界>") {
		t.Errorf("delta was escaped in the SSE body: %s", raw)
	}

	frames := parseSSEFrames(t, rec.Body.String())
	if len(frames) != 3 {
		t.Fatalf("frame count = %d, want 3: %v", len(frames), frames)
	}

	first := frames[0]
	if first["type"] != "content.delta" || first["delta"] != "你" {
		t.Errorf("frame[0] = %v", first)
	}
	if keys := frameKeys(first); len(keys) != 2 {
		t.Errorf("delta frame should only carry type and delta, got %v", keys)
	}
	second := frames[1]
	if second["type"] != "content.delta" || second["delta"] != "好 <世界>" {
		t.Errorf("frame[1] = %v", second)
	}
	completed := frames[2]
	if completed["type"] != "response.completed" || completed["model"] != "deepseek-v4-pro" {
		t.Errorf("frame[2] = %v", completed)
	}
	if completed["first_token_latency_ms"] != float64(37) {
		t.Errorf("first_token_latency_ms = %v", completed["first_token_latency_ms"])
	}
	usage, ok := completed["usage"].(map[string]any)
	if !ok || usage["input_tokens"] != float64(12) || usage["output_tokens"] != float64(6) {
		t.Errorf("usage = %v", completed["usage"])
	}
	if usage["cached_tokens"] != float64(3) || usage["reasoning_tokens"] != float64(2) ||
		usage["cache_creation_tokens"] != float64(0) || usage["usage_known"] != true {
		t.Errorf("usage details = %v, want cached=3 reasoning=2 cache_creation=0 usage_known=true", usage)
	}

	// The streaming call is audited like a non-streaming one, with TTFT.
	tracesRec := doRequest(t, srv, http.MethodGet, "/v1/traces", "")
	traces := decodeJSON(t, tracesRec)["traces"].([]any)
	if len(traces) != 1 {
		t.Fatalf("traces = %v", traces)
	}
	trace := traces[0].(map[string]any)
	if trace["status"] != "success" || trace["protocol"] != "openai_responses" {
		t.Errorf("trace = %v", trace)
	}
	if trace["first_token_latency_ms"] != float64(37) {
		t.Errorf("trace ttft = %v", trace["first_token_latency_ms"])
	}
	if trace["input_tokens"] != float64(12) || trace["output_tokens"] != float64(6) {
		t.Errorf("trace tokens = %v", trace)
	}
	if trace["cached_tokens"] != float64(3) || trace["reasoning_tokens"] != float64(2) ||
		trace["cache_creation_tokens"] != float64(0) || trace["usage_known"] != true {
		t.Errorf("trace usage details = %v", trace)
	}
}

func TestGatewaySSEPreflightErrors(t *testing.T) {
	t.Run("unknown model returns JSON 400 before any frame", func(t *testing.T) {
		provider := &httpTestProvider{
			streamFn: func(context.Context, *biz.CompletionRequest, func(string) error) (*biz.StreamResult, error) {
				t.Error("provider must not be called for an unknown model")
				return nil, nil
			},
		}
		srv := newTestHTTPServer(t, provider, nil)
		rec := doRequest(t, srv, http.MethodPost, "/v1/llm/stream",
			`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Errorf("content-type = %q", ct)
		}
		if code := errorCode(t, decodeJSON(t, rec)); code != "unknown_model" {
			t.Errorf("code = %q", code)
		}
		if provider.StreamCalls() != 0 {
			t.Errorf("provider called %d times", provider.StreamCalls())
		}
	})

	t.Run("stream and response_schema is unsupported", func(t *testing.T) {
		srv := newTestHTTPServer(t, &httpTestProvider{}, nil)
		rec := doRequest(t, srv, http.MethodPost, "/v1/llm/stream",
			`{"model":"deepseek-v4-pro","stream":true,"messages":[{"role":"user","content":"hi"}],"response_schema":{"type":"object"}}`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if code := errorCode(t, decodeJSON(t, rec)); code != "unsupported_combination" {
			t.Errorf("code = %q", code)
		}
	})

	t.Run("malformed body and unknown field are invalid_request", func(t *testing.T) {
		srv := newTestHTTPServer(t, &httpTestProvider{}, nil)
		for _, body := range []string{
			`{"model":`,
			`{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"hi"}],"bogus":1}`,
		} {
			rec := doRequest(t, srv, http.MethodPost, "/v1/llm/stream", body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("body %q status = %d, resp = %s", body, rec.Code, rec.Body.String())
			}
			if code := errorCode(t, decodeJSON(t, rec)); code != "invalid_request" {
				t.Errorf("body %q code = %q", body, code)
			}
		}
	})

	t.Run("rate limited stream returns 429 JSON with Retry-After", func(t *testing.T) {
		provider := &httpTestProvider{
			completeFn: func(context.Context, *biz.CompletionRequest) (*biz.Completion, error) {
				return &biz.Completion{Content: "ok", Usage: biz.Usage{InputTokens: 1, OutputTokens: 1}}, nil
			},
			streamFn: func(_ context.Context, _ *biz.CompletionRequest, onDelta func(string) error) (*biz.StreamResult, error) {
				if err := onDelta("ok"); err != nil {
					return nil, err
				}
				return &biz.StreamResult{Usage: biz.Usage{InputTokens: 1, OutputTokens: 1}}, nil
			},
		}
		srv := newTestHTTPServer(t, provider, func(cfg *conf.LLM) {
			cfg.Models[0].Rpm = 1
		})
		if rec := doRequest(t, srv, http.MethodPost, "/v1/llm", streamRequestBody); rec.Code != http.StatusOK {
			t.Fatalf("first call status = %d, body = %s", rec.Code, rec.Body.String())
		}
		rec := doRequest(t, srv, http.MethodPost, "/v1/llm/stream", streamRequestBody)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("stream status = %d, body = %s", rec.Code, rec.Body.String())
		}
		retryAfter, err := strconv.Atoi(rec.Header().Get("Retry-After"))
		if err != nil || retryAfter < 1 || retryAfter > 60 {
			t.Errorf("Retry-After = %q", rec.Header().Get("Retry-After"))
		}
		if code := errorCode(t, decodeJSON(t, rec)); code != "rate_limited" {
			t.Errorf("code = %q", code)
		}
		if provider.StreamCalls() != 0 {
			t.Errorf("provider stream called %d times, want 0", provider.StreamCalls())
		}
	})
}

func TestGatewaySSEFailureAfterFirstDeltaIsInBand(t *testing.T) {
	provider := &httpTestProvider{
		streamFn: func(_ context.Context, _ *biz.CompletionRequest, onDelta func(string) error) (*biz.StreamResult, error) {
			if err := onDelta("部分"); err != nil {
				return nil, err
			}
			return nil, biz.UpstreamStreamFailed("上游连接中断")
		},
	}
	srv := newTestHTTPServer(t, provider, nil)

	rec := doRequest(t, srv, http.MethodPost, "/v1/llm/stream", streamRequestBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	frames := parseSSEFrames(t, rec.Body.String())
	if len(frames) != 2 {
		t.Fatalf("frame count = %d, want 2: %v", len(frames), frames)
	}
	if frames[0]["type"] != "content.delta" || frames[0]["delta"] != "部分" {
		t.Errorf("frame[0] = %v", frames[0])
	}
	failed := frames[1]
	if failed["type"] != "response.failed" || failed["code"] != "upstream_stream_failed" {
		t.Errorf("frame[1] = %v", failed)
	}
	if failed["error"] != "上游连接中断" {
		t.Errorf("failed.error = %v", failed["error"])
	}
	if keys := frameKeys(failed); len(keys) != 3 {
		t.Errorf("failed frame should carry type, code, error only, got %v", keys)
	}
	// Retrying after text has been emitted would duplicate output.
	if provider.StreamCalls() != 1 {
		t.Errorf("provider stream calls = %d, want 1", provider.StreamCalls())
	}

	traces := decodeJSON(t, doRequest(t, srv, http.MethodGet, "/v1/traces", ""))["traces"].([]any)
	trace := traces[0].(map[string]any)
	if trace["status"] != "failed" || trace["error_code"] != "upstream_stream_failed" {
		t.Errorf("trace = %v", trace)
	}
}

func TestGatewaySSEFailureBeforeFirstDeltaReturnsHTTPError(t *testing.T) {
	provider := &httpTestProvider{
		streamFn: func(context.Context, *biz.CompletionRequest, func(string) error) (*biz.StreamResult, error) {
			return nil, biz.UpstreamTimeout()
		},
	}
	srv := newTestHTTPServer(t, provider, nil)

	rec := doRequest(t, srv, http.MethodPost, "/v1/llm/stream", streamRequestBody)
	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("content-type = %q", ct)
	}
	payload := decodeJSON(t, rec)
	if code := errorCode(t, payload); code != "upstream_timeout" {
		t.Errorf("code = %q", code)
	}
	if provider.StreamCalls() != 3 {
		t.Errorf("provider stream calls = %d, want 3 (first attempt + 2 retries)", provider.StreamCalls())
	}
	traces := decodeJSON(t, doRequest(t, srv, http.MethodGet, "/v1/traces", ""))["traces"].([]any)
	trace := traces[0].(map[string]any)
	if trace["attempts"] != float64(3) || trace["error_code"] != "upstream_timeout" {
		t.Errorf("trace = %v", trace)
	}
}

func TestGatewaySSEIsPostOnly(t *testing.T) {
	srv := newTestHTTPServer(t, &httpTestProvider{}, nil)
	// Kratos points gorilla/mux's MethodNotAllowedHandler at http.DefaultServeMux,
	// so a wrong method on a registered path surfaces as 404 rather than 405.
	for _, method := range []string{http.MethodGet, http.MethodPut} {
		rec := doRequest(t, srv, method, "/v1/llm/stream", "")
		if rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s status = %d, body = %s", method, rec.Code, rec.Body.String())
		}
	}
}

// TestGatewayHTTPUnifiedStreamFlag covers the unified entry point: POST /v1/llm
// dispatches to SSE when stream=true and to the JSON unary response otherwise.
func TestGatewayHTTPUnifiedStreamFlag(t *testing.T) {
	provider := &httpTestProvider{
		streamFn: func(_ context.Context, _ *biz.CompletionRequest, onDelta func(string) error) (*biz.StreamResult, error) {
			if err := onDelta("你好"); err != nil {
				return nil, err
			}
			return &biz.StreamResult{Usage: biz.Usage{InputTokens: 5, OutputTokens: 2}}, nil
		},
	}
	srv := newTestHTTPServer(t, provider, nil)

	rec := doRequest(t, srv, http.MethodPost, "/v1/llm",
		`{"model":"deepseek-v4-pro","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("content-type = %q, want text/event-stream", ct)
	}
	frames := parseSSEFrames(t, rec.Body.String())
	if len(frames) != 2 || frames[0]["type"] != "content.delta" || frames[1]["type"] != "response.completed" {
		t.Fatalf("frames = %v", frames)
	}
	if provider.StreamCalls() != 1 {
		t.Errorf("stream calls = %d, want 1", provider.StreamCalls())
	}
}

func TestGatewayHTTPStreamSchemaRejectedOnBothRoutes(t *testing.T) {
	srv := newTestHTTPServer(t, &httpTestProvider{}, nil)
	cases := []struct {
		name string
		path string
		body string
	}{
		{
			name: "unified entry with stream=true",
			path: "/v1/llm",
			body: `{"model":"deepseek-v4-pro","stream":true,"messages":[{"role":"user","content":"hi"}],"response_schema":{"type":"object"}}`,
		},
		{
			name: "alias without stream flag",
			path: "/v1/llm/stream",
			body: `{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"hi"}],"response_schema":{"type":"object"}}`,
		},
		{
			name: "alias with response_format alias",
			path: "/v1/llm/stream",
			body: `{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"hi"}],"response_format":{"type":"object"}}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doRequest(t, srv, http.MethodPost, tc.path, tc.body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
			if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
				t.Errorf("content-type = %q, want JSON preflight error", ct)
			}
			if code := errorCode(t, decodeJSON(t, rec)); code != "unsupported_combination" {
				t.Errorf("code = %q", code)
			}
		})
	}
}

func TestGatewaySSEUnknownUsageIsReported(t *testing.T) {
	provider := &httpTestProvider{
		streamFn: func(_ context.Context, _ *biz.CompletionRequest, onDelta func(string) error) (*biz.StreamResult, error) {
			if err := onDelta("ok"); err != nil {
				return nil, err
			}
			return &biz.StreamResult{Usage: biz.UnknownUsage()}, nil
		},
	}
	srv := newTestHTTPServer(t, provider, nil)
	rec := doRequest(t, srv, http.MethodPost, "/v1/llm/stream", streamRequestBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	frames := parseSSEFrames(t, rec.Body.String())
	usage, ok := frames[len(frames)-1]["usage"].(map[string]any)
	if !ok || usage["usage_known"] != false {
		t.Fatalf("completed usage = %v, want usage_known=false", frames[len(frames)-1]["usage"])
	}
	trace := decodeJSON(t, doRequest(t, srv, http.MethodGet, "/v1/traces", ""))["traces"].([]any)[0].(map[string]any)
	if trace["usage_known"] != false {
		t.Errorf("trace usage_known = %v, want false", trace["usage_known"])
	}
	metrics := decodeJSON(t, doRequest(t, srv, http.MethodGet, "/v1/metrics", ""))
	totals := metrics["totals"].(map[string]any)
	if totals["unknown_usage_calls"] != float64(1) {
		t.Errorf("unknown_usage_calls = %v, want 1", totals["unknown_usage_calls"])
	}
}

// TestGatewayHTTPRateLimitWindowConfigurableAndRecovers sets a short
// llm.rate_window, checks the 429 Retry-After and that the quota recovers once
// the configured window has passed.
func TestGatewayHTTPRateLimitWindowConfigurableAndRecovers(t *testing.T) {
	provider := &httpTestProvider{
		completeFn: func(context.Context, *biz.CompletionRequest) (*biz.Completion, error) {
			return &biz.Completion{Content: "ok", Usage: biz.Usage{InputTokens: 1, OutputTokens: 1}}, nil
		},
	}
	srv := newTestHTTPServer(t, provider, func(cfg *conf.LLM) {
		cfg.Models[0].Rpm = 1
		cfg.RateWindow = durationpb.New(80 * time.Millisecond)
	})
	body := `{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"hi"}]}`
	if rec := doRequest(t, srv, http.MethodPost, "/v1/llm", body); rec.Code != http.StatusOK {
		t.Fatalf("first call status = %d, body = %s", rec.Code, rec.Body.String())
	}
	limited := doRequest(t, srv, http.MethodPost, "/v1/llm", body)
	if limited.Code != http.StatusTooManyRequests {
		t.Fatalf("second call status = %d, body = %s", limited.Code, limited.Body.String())
	}
	retryAfter, err := strconv.Atoi(limited.Header().Get("Retry-After"))
	if err != nil || retryAfter != 1 {
		t.Errorf("Retry-After = %q, want 1 for an 80ms window", limited.Header().Get("Retry-After"))
	}
	time.Sleep(120 * time.Millisecond)
	if rec := doRequest(t, srv, http.MethodPost, "/v1/llm", body); rec.Code != http.StatusOK {
		t.Fatalf("call after window status = %d, body = %s", rec.Code, rec.Body.String())
	}
}
