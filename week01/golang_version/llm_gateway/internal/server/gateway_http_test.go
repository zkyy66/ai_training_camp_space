package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"llm_gateway/internal/biz"
	"llm_gateway/internal/conf"
	"llm_gateway/internal/service"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"google.golang.org/protobuf/types/known/durationpb"
)

type httpTestProvider struct {
	protocol biz.Protocol

	mu          sync.Mutex
	lastReq     *biz.CompletionRequest
	streamCalls int
	completeFn  func(ctx context.Context, req *biz.CompletionRequest) (*biz.Completion, error)
	streamFn    func(ctx context.Context, req *biz.CompletionRequest, onDelta func(string) error) (*biz.StreamResult, error)
}

func (p *httpTestProvider) Protocol() biz.Protocol { return p.protocol }

func (p *httpTestProvider) Complete(ctx context.Context, req *biz.CompletionRequest) (*biz.Completion, error) {
	p.mu.Lock()
	p.lastReq = req
	p.mu.Unlock()
	if p.completeFn != nil {
		return p.completeFn(ctx, req)
	}
	return &biz.Completion{Content: "ok", Usage: biz.Usage{InputTokens: 10, OutputTokens: 5}}, nil
}

func (p *httpTestProvider) Stream(
	ctx context.Context,
	req *biz.CompletionRequest,
	onDelta func(string) error,
) (*biz.StreamResult, error) {
	p.mu.Lock()
	p.lastReq = req
	p.streamCalls++
	p.mu.Unlock()
	if p.streamFn != nil {
		return p.streamFn(ctx, req, onDelta)
	}
	return nil, biz.UpstreamStreamFailed("not implemented in HTTP tests")
}

// StreamCalls returns how many times the streaming transport reached the
// provider (useful to assert retry behaviour).
func (p *httpTestProvider) StreamCalls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.streamCalls
}

type httpTestFactory struct {
	providers map[biz.Protocol]biz.LLMProvider
}

func (f *httpTestFactory) ForProtocol(protocol biz.Protocol) (biz.LLMProvider, error) {
	if provider, ok := f.providers[protocol]; ok {
		return provider, nil
	}
	return nil, biz.AdapterNotRegistered(protocol)
}

func newTestGatewayService(t *testing.T, provider *httpTestProvider, configure func(*conf.LLM)) *service.GatewayService {
	t.Helper()
	if provider.protocol == "" {
		provider.protocol = biz.ProtocolOpenAIResponses
	}
	cfg := &conf.LLM{
		BaseUrl:        "http://upstream.invalid",
		ApiKeyEnv:      "TEST_LLM_KEY",
		PromptsFile:    "../../prompts/templates.json",
		MaxAttempts:    3,
		RetryBaseDelay: durationpb.New(time.Millisecond),
		DefaultTimeout: durationpb.New(30 * time.Second),
		Models: []*conf.LLM_Model{
			{
				Name: "deepseek-v4-pro", ProviderModel: "deepseek-v4-pro",
				Protocol: string(biz.ProtocolOpenAIResponses), Rpm: 60,
				InputPricePerMillion: 1.0, OutputPricePerMillion: 4.0,
			},
		},
	}
	if configure != nil {
		configure(cfg)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	uc, err := biz.NewLLMUsecase(cfg, &httpTestFactory{providers: map[biz.Protocol]biz.LLMProvider{provider.protocol: provider}}, logger)
	if err != nil {
		t.Fatalf("NewLLMUsecase() error = %v", err)
	}
	return service.NewGatewayService(uc)
}

func newTestHTTPServer(t *testing.T, provider *httpTestProvider, configure func(*conf.LLM)) *khttp.Server {
	t.Helper()
	return NewHTTPServer(&conf.Server{Http: &conf.Server_HTTP{}}, nil, newTestGatewayService(t, provider, configure))
}

func doRequest(t *testing.T, srv http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func decodeJSON(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response body %q: %v", rec.Body.String(), err)
	}
	return payload
}

func errorCode(t *testing.T, payload map[string]any) string {
	t.Helper()
	detail, ok := payload["detail"].(map[string]any)
	if !ok {
		t.Fatalf("payload has no detail object: %v", payload)
	}
	code, _ := detail["code"].(string)
	return code
}

const structuredRequestBody = `{
  "model": "deepseek-v4-pro",
  "messages": [{"role": "user", "content": "返回JSON：名字小明，年龄18"}],
  "response_schema": {
    "type": "object",
    "properties": {"name": {"type": "string"}, "age": {"type": "integer"}},
    "required": ["name", "age"],
    "additionalProperties": false
  }
}`

func TestGatewayHTTPComplete(t *testing.T) {
	provider := &httpTestProvider{
		completeFn: func(context.Context, *biz.CompletionRequest) (*biz.Completion, error) {
			return &biz.Completion{
				Content: `{"name":"小明","age":18}`,
				Usage:   biz.Usage{InputTokens: 12, OutputTokens: 6},
			}, nil
		},
	}
	srv := newTestHTTPServer(t, provider, nil)

	rec := doRequest(t, srv, http.MethodPost, "/v1/llm", structuredRequestBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("content-type = %q", ct)
	}
	raw := rec.Body.String()
	for _, key := range []string{`"request_id"`, `"latency_ms"`, `"input_tokens"`, `"output_tokens"`, `"parsed"`} {
		if !strings.Contains(raw, key) {
			t.Errorf("response body missing %s: %s", key, raw)
		}
	}

	payload := decodeJSON(t, rec)
	if payload["model"] != "deepseek-v4-pro" || payload["content"] != `{"name":"小明","age":18}` {
		t.Errorf("payload = %v", payload)
	}
	if payload["attempts"] != float64(1) {
		t.Errorf("attempts = %v", payload["attempts"])
	}
	usage := payload["usage"].(map[string]any)
	if usage["input_tokens"] != float64(12) || usage["output_tokens"] != float64(6) {
		t.Errorf("usage = %v", usage)
	}
	parsed, ok := payload["parsed"].(map[string]any)
	if !ok || parsed["name"] != "小明" || parsed["age"] != float64(18) {
		t.Errorf("parsed = %v", payload["parsed"])
	}

	// The provider receives the caller's schema unchanged.
	if provider.lastReq == nil || provider.lastReq.ResponseSchema["type"] != "object" {
		t.Errorf("provider schema = %#v", provider.lastReq)
	}
}

func TestGatewayHTTPResponseFormatAlias(t *testing.T) {
	provider := &httpTestProvider{
		completeFn: func(context.Context, *biz.CompletionRequest) (*biz.Completion, error) {
			return &biz.Completion{Content: `{"name":"小明"}`, Usage: biz.Usage{InputTokens: 8, OutputTokens: 4}}, nil
		},
	}
	srv := newTestHTTPServer(t, provider, nil)

	body := `{
	  "model": "deepseek-v4-pro",
	  "messages": [{"role": "user", "content": "返回JSON"}],
	  "response_format": {
	    "type": "json_schema",
	    "json_schema": {"name": "person", "strict": true, "schema": {
	      "type": "object",
	      "properties": {"name": {"type": "string"}},
	      "required": ["name"]
	    }}
	  }
	}`
	rec := doRequest(t, srv, http.MethodPost, "/v1/llm", body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	payload := decodeJSON(t, rec)
	parsed, ok := payload["parsed"].(map[string]any)
	if !ok || parsed["name"] != "小明" {
		t.Errorf("parsed = %v", payload["parsed"])
	}
	// The wrapper must be unwrapped before reaching the adapter.
	schema := provider.lastReq.ResponseSchema
	if schema == nil || schema["type"] != "object" {
		t.Fatalf("provider schema = %#v", schema)
	}
	if _, wrapped := schema["json_schema"]; wrapped {
		t.Errorf("provider received the wrapper instead of the inner schema: %#v", schema)
	}
}

func TestGatewayHTTPErrorEnvelope(t *testing.T) {
	t.Run("unknown model", func(t *testing.T) {
		srv := newTestHTTPServer(t, &httpTestProvider{}, nil)
		rec := doRequest(t, srv, http.MethodPost, "/v1/llm", `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		payload := decodeJSON(t, rec)
		if code := errorCode(t, payload); code != "unknown_model" {
			t.Errorf("code = %q", code)
		}
		if detail := payload["detail"].(map[string]any); detail["message"] == "" {
			t.Errorf("message is empty: %v", detail)
		}
	})

	t.Run("malformed json body", func(t *testing.T) {
		srv := newTestHTTPServer(t, &httpTestProvider{}, nil)
		rec := doRequest(t, srv, http.MethodPost, "/v1/llm", `{"model":`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if code := errorCode(t, decodeJSON(t, rec)); code != "invalid_request" {
			t.Errorf("code = %q", code)
		}
	})

	t.Run("unknown field is rejected", func(t *testing.T) {
		srv := newTestHTTPServer(t, &httpTestProvider{}, nil)
		rec := doRequest(t, srv, http.MethodPost, "/v1/llm", `{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"hi"}],"bogus":1}`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if code := errorCode(t, decodeJSON(t, rec)); code != "invalid_request" {
			t.Errorf("code = %q", code)
		}
	})

	t.Run("stream and schema are mutually exclusive", func(t *testing.T) {
		srv := newTestHTTPServer(t, &httpTestProvider{}, nil)
		rec := doRequest(t, srv, http.MethodPost, "/v1/llm",
			`{"model":"deepseek-v4-pro","stream":true,"messages":[{"role":"user","content":"hi"}],"response_schema":{"type":"object"}}`)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if code := errorCode(t, decodeJSON(t, rec)); code != "unsupported_combination" {
			t.Errorf("code = %q", code)
		}
	})

	t.Run("upstream server error is 502", func(t *testing.T) {
		provider := &httpTestProvider{
			completeFn: func(context.Context, *biz.CompletionRequest) (*biz.Completion, error) {
				return nil, biz.UpstreamServerError("boom")
			},
		}
		srv := newTestHTTPServer(t, provider, nil)
		rec := doRequest(t, srv, http.MethodPost, "/v1/llm", `{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"hi"}]}`)
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if code := errorCode(t, decodeJSON(t, rec)); code != "upstream_server_error" {
			t.Errorf("code = %q", code)
		}
	})
}

func TestGatewayHTTPServerHasNoDefaultTimeout(t *testing.T) {
	var hasDeadline bool
	provider := &httpTestProvider{
		completeFn: func(ctx context.Context, _ *biz.CompletionRequest) (*biz.Completion, error) {
			_, hasDeadline = ctx.Deadline()
			return &biz.Completion{Content: "ok", Usage: biz.Usage{InputTokens: 1, OutputTokens: 1}}, nil
		},
	}
	srv := newTestHTTPServer(t, provider, nil)
	rec := doRequest(t, srv, http.MethodPost, "/v1/llm", `{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	// Kratos would otherwise inject a 1s deadline; the gateway must pass the
	// caller's context through and let the adapter apply timeout_seconds.
	if hasDeadline {
		t.Error("request context carries a server-level deadline; expected none")
	}
}

func TestGatewayHTTPRateLimit(t *testing.T) {
	provider := &httpTestProvider{}
	srv := newTestHTTPServer(t, provider, func(cfg *conf.LLM) {
		cfg.Models[0].Rpm = 1
	})
	body := `{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"hi"}]}`
	if rec := doRequest(t, srv, http.MethodPost, "/v1/llm", body); rec.Code != http.StatusOK {
		t.Fatalf("first call status = %d, body = %s", rec.Code, rec.Body.String())
	}
	rec := doRequest(t, srv, http.MethodPost, "/v1/llm", body)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second call status = %d, body = %s", rec.Code, rec.Body.String())
	}
	retryAfter, err := strconv.Atoi(rec.Header().Get("Retry-After"))
	if err != nil || retryAfter < 1 || retryAfter > 60 {
		t.Errorf("Retry-After = %q", rec.Header().Get("Retry-After"))
	}
	if code := errorCode(t, decodeJSON(t, rec)); code != "rate_limited" {
		t.Errorf("code = %q", code)
	}
}

func TestGatewayHTTPPrompts(t *testing.T) {
	srv := newTestHTTPServer(t, &httpTestProvider{}, nil)

	rec := doRequest(t, srv, http.MethodGet, "/v1/prompts", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	payload := decodeJSON(t, rec)
	prompts, ok := payload["prompts"].([]any)
	if !ok || len(prompts) != 3 {
		t.Fatalf("prompts = %v", payload)
	}
	first := prompts[0].(map[string]any)
	if first["name"] != "knowledge_decision" || first["version"] != "v1" || first["system_template"] == "" {
		t.Errorf("first prompt = %v", first)
	}
	variables, ok := first["variables"].([]any)
	if !ok || len(variables) != 1 || variables[0] != "product_name" {
		t.Errorf("variables = %v", first["variables"])
	}

	filteredRec := doRequest(t, srv, http.MethodGet, "/v1/prompts?name=knowledge_decision", "")
	filtered := decodeJSON(t, filteredRec)
	if filteredPrompts, ok := filtered["prompts"].([]any); !ok || len(filteredPrompts) != 2 {
		t.Errorf("filtered prompts = %v", filtered)
	}
}

func TestGatewayHTTPTracesAndMetrics(t *testing.T) {
	provider := &httpTestProvider{
		completeFn: func(context.Context, *biz.CompletionRequest) (*biz.Completion, error) {
			return &biz.Completion{Content: "ok", Usage: biz.Usage{InputTokens: 10, OutputTokens: 5}}, nil
		},
	}
	srv := newTestHTTPServer(t, provider, nil)

	okRec := doRequest(t, srv, http.MethodPost, "/v1/llm", `{"model":"deepseek-v4-pro","messages":[{"role":"user","content":"hi"}]}`)
	if okRec.Code != http.StatusOK {
		t.Fatalf("call status = %d, body = %s", okRec.Code, okRec.Body.String())
	}
	badRec := doRequest(t, srv, http.MethodPost, "/v1/llm", `{"model":"nope","messages":[{"role":"user","content":"hi"}]}`)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("unknown model status = %d", badRec.Code)
	}

	tracesRec := doRequest(t, srv, http.MethodGet, "/v1/traces", "")
	if tracesRec.Code != http.StatusOK {
		t.Fatalf("traces status = %d, body = %s", tracesRec.Code, tracesRec.Body.String())
	}
	raw := tracesRec.Body.String()
	for _, key := range []string{`"traces"`, `"request_id"`, `"requested_model"`, `"actual_model"`, `"input_tokens"`, `"cost_usd"`, `"latency_ms"`, `"first_token_latency_ms"`, `"error_code"`} {
		if !strings.Contains(raw, key) {
			t.Errorf("traces body missing %s: %s", key, raw)
		}
	}
	traces := decodeJSON(t, tracesRec)["traces"].([]any)
	if len(traces) != 2 {
		t.Fatalf("traces = %v", traces)
	}
	successTrace := traces[0].(map[string]any)
	if successTrace["status"] != "success" || successTrace["protocol"] != "openai_responses" || successTrace["attempts"] != float64(1) {
		t.Errorf("success trace = %v", successTrace)
	}
	if successTrace["input_tokens"] != float64(10) || successTrace["output_tokens"] != float64(5) {
		t.Errorf("success trace tokens = %v", successTrace)
	}
	if successTrace["first_token_latency_ms"] != nil {
		t.Errorf("non-stream ttft = %v, want null", successTrace["first_token_latency_ms"])
	}
	failedTrace := traces[1].(map[string]any)
	if failedTrace["status"] != "failed" || failedTrace["error_code"] != "unknown_model" || failedTrace["attempts"] != float64(0) {
		t.Errorf("failed trace = %v", failedTrace)
	}

	metricsRec := doRequest(t, srv, http.MethodGet, "/v1/metrics", "")
	if metricsRec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, body = %s", metricsRec.Code, metricsRec.Body.String())
	}
	metrics := decodeJSON(t, metricsRec)
	totals := metrics["totals"].(map[string]any)
	if totals["calls"] != float64(2) || totals["success"] != float64(1) || totals["failed"] != float64(1) || totals["total_tokens"] != float64(15) {
		t.Errorf("totals = %v", totals)
	}
	byModel := metrics["by_model"].(map[string]any)
	pro := byModel["deepseek-v4-pro"].(map[string]any)
	if pro["calls"] != float64(1) || pro["success"] != float64(1) || pro["total_tokens"] != float64(15) {
		t.Errorf("by_model[pro] = %v", pro)
	}
	if _, exists := metrics["by_model"].(map[string]any)["nope"]; !exists {
		t.Errorf("by_model missing requested model fallback: %v", byModel)
	}
	byProtocol := metrics["by_protocol"].(map[string]any)
	if _, exists := byProtocol["openai_responses"]; !exists {
		t.Errorf("by_protocol = %v", byProtocol)
	}
	byPrompt := metrics["by_prompt"].(map[string]any)
	if _, exists := byPrompt["none"]; !exists {
		t.Errorf("by_prompt = %v", byPrompt)
	}
	byError := metrics["by_error_code"].(map[string]any)
	if byError["unknown_model"] != float64(1) {
		t.Errorf("by_error_code = %v", byError)
	}
}
