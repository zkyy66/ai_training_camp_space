package biz

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"llm_gateway/internal/conf"

	v1 "llm_gateway/api/gateway/v1"

	"google.golang.org/protobuf/types/known/durationpb"
)

// ---- fakes ----------------------------------------------------------------

type fakeProvider struct {
	protocol Protocol

	mu            sync.Mutex
	completeCalls int
	streamCalls   int
	lastRequest   *CompletionRequest

	completeFn func(ctx context.Context, req *CompletionRequest) (*Completion, error)
	streamFn   func(ctx context.Context, req *CompletionRequest, onDelta func(string) error) (*StreamResult, error)
}

func (p *fakeProvider) Protocol() Protocol { return p.protocol }

func (p *fakeProvider) Complete(ctx context.Context, req *CompletionRequest) (*Completion, error) {
	p.mu.Lock()
	p.completeCalls++
	p.lastRequest = req
	p.mu.Unlock()
	if p.completeFn != nil {
		return p.completeFn(ctx, req)
	}
	return &Completion{Content: "ok", Usage: Usage{InputTokens: 10, OutputTokens: 5}}, nil
}

func (p *fakeProvider) Stream(ctx context.Context, req *CompletionRequest, onDelta func(string) error) (*StreamResult, error) {
	p.mu.Lock()
	p.streamCalls++
	p.lastRequest = req
	p.mu.Unlock()
	if p.streamFn != nil {
		return p.streamFn(ctx, req, onDelta)
	}
	if onDelta != nil {
		if err := onDelta("ok"); err != nil {
			return nil, err
		}
	}
	ttft := int64(50)
	return &StreamResult{Usage: Usage{InputTokens: 10, OutputTokens: 5}, FirstTokenLatencyMs: &ttft}, nil
}

func (p *fakeProvider) counts() (complete, stream int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.completeCalls, p.streamCalls
}

type fakeFactory struct {
	providers map[Protocol]LLMProvider
	mu        sync.Mutex
	calls     []Protocol
}

func (f *fakeFactory) ForProtocol(protocol Protocol) (LLMProvider, error) {
	f.mu.Lock()
	f.calls = append(f.calls, protocol)
	f.mu.Unlock()
	if provider, ok := f.providers[protocol]; ok {
		return provider, nil
	}
	return nil, AdapterNotRegistered(protocol)
}

func (f *fakeFactory) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

// ---- helpers --------------------------------------------------------------

func testLLMConfig() *conf.LLM {
	return &conf.LLM{
		BaseUrl:        "http://upstream.invalid",
		ApiKeyEnv:      "TEST_LLM_KEY",
		PromptsFile:    "../../prompts/templates.json",
		MaxAttempts:    3,
		RetryBaseDelay: durationpb.New(5 * time.Millisecond),
		DefaultTimeout: durationpb.New(30 * time.Second),
		Models: []*conf.LLM_Model{
			{
				Name:                  "deepseek-v4-pro",
				ProviderModel:         "deepseek-v4-pro",
				Protocol:              string(ProtocolOpenAIResponses),
				Rpm:                   60,
				InputPricePerMillion:  1.0,
				OutputPricePerMillion: 4.0,
			},
			{
				Name:                  "deepseek-v4-flash",
				ProviderModel:         "deepseek-flash",
				Protocol:              string(ProtocolAnthropicMessages),
				Rpm:                   60,
				InputPricePerMillion:  0.8,
				OutputPricePerMillion: 3.2,
			},
		},
	}
}

func newTestUsecase(t *testing.T, factory ProviderFactory, configure func(*conf.LLM)) *LLMUsecase {
	t.Helper()
	cfg := testLLMConfig()
	if configure != nil {
		configure(cfg)
	}
	uc, err := NewLLMUsecase(cfg, factory, nil)
	if err != nil {
		t.Fatalf("NewLLMUsecase() error = %v", err)
	}
	return uc
}

func defaultFactory(provider *fakeProvider) *fakeFactory {
	protocol := provider.protocol
	if protocol == "" {
		protocol = ProtocolOpenAIResponses
		provider.protocol = protocol
	}
	return &fakeFactory{providers: map[Protocol]LLMProvider{protocol: provider}}
}

func requireGatewayErrorCode(t *testing.T, err error, reason v1.ErrorReason) *GatewayError {
	t.Helper()
	var gatewayErr *GatewayError
	if !errors.As(err, &gatewayErr) {
		t.Fatalf("error = %v (%T), want *GatewayError", err, err)
	}
	if gatewayErr.Reason != reason {
		t.Fatalf("reason = %s, want %s (message: %s)", gatewayErr.Reason, reason, gatewayErr.Message)
	}
	return gatewayErr
}

func demoRequest() *LLMRequest {
	return &LLMRequest{
		Model:    "deepseek-v4-pro",
		Messages: []PromptMessage{{Role: "user", Content: "返回JSON：名字小明，年龄18"}},
		Timeout:  5 * time.Second,
	}
}

func demoPersonSchema() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"name": map[string]any{"type": "string"},
			"age":  map[string]any{"type": "integer"},
		},
		"required":             []string{"name", "age"},
		"additionalProperties": false,
	}
}

// ---- tests ----------------------------------------------------------------

func TestCompleteSuccessWithPromptCostAndTrace(t *testing.T) {
	provider := &fakeProvider{
		protocol: ProtocolOpenAIResponses,
		completeFn: func(_ context.Context, _ *CompletionRequest) (*Completion, error) {
			return &Completion{
				Content: `{"name":"小明","age":18}`,
				Usage:   Usage{InputTokens: 1000, OutputTokens: 500},
			}, nil
		},
	}
	factory := defaultFactory(provider)
	uc := newTestUsecase(t, factory, nil)

	req := demoRequest()
	req.ResponseSchema = demoPersonSchema()
	req.Prompt = &PromptSelection{
		Name:      "knowledge_decision",
		Version:   "v1",
		Variables: map[string]string{"product_name": "验收系统"},
	}
	resp, err := uc.Complete(context.Background(), req)
	if err != nil {
		t.Fatalf("Complete() error = %v", err)
	}
	if resp.Model != "deepseek-v4-pro" {
		t.Errorf("model = %q", resp.Model)
	}
	if resp.RequestID == "" {
		t.Error("request_id is empty")
	}
	if resp.Attempts != 1 {
		t.Errorf("attempts = %d, want 1", resp.Attempts)
	}
	if resp.Usage != (Usage{InputTokens: 1000, OutputTokens: 500}) {
		t.Errorf("usage = %+v", resp.Usage)
	}
	parsed, ok := resp.Parsed.(map[string]any)
	if !ok {
		t.Fatalf("parsed = %T, want map[string]any", resp.Parsed)
	}
	if parsed["name"] != "小明" || parsed["age"] != float64(18) {
		t.Errorf("parsed = %v", parsed)
	}

	// The prompt template is injected as the first system message and rendered.
	if provider.lastRequest == nil {
		t.Fatal("provider was not called")
	}
	messages := provider.lastRequest.Messages
	if len(messages) != 2 || messages[0].Role != "system" || messages[1].Role != "user" {
		t.Fatalf("messages = %+v", messages)
	}
	if !strings.Contains(messages[0].Content, "验收系统") || strings.Contains(messages[0].Content, "${") {
		t.Errorf("rendered system prompt = %q", messages[0].Content)
	}
	if provider.lastRequest.Timeout != 5*time.Second {
		t.Errorf("timeout = %v, want 5s", provider.lastRequest.Timeout)
	}
	if provider.lastRequest.ResponseSchema == nil {
		t.Error("response schema was not forwarded to the provider")
	}

	traces := uc.ListTraces()
	if len(traces) != 1 {
		t.Fatalf("traces = %d, want 1", len(traces))
	}
	trace := traces[0]
	if trace.Status != TraceStatusSuccess || trace.ErrorCode != "" {
		t.Errorf("status/error = %q/%q", trace.Status, trace.ErrorCode)
	}
	if trace.RequestedModel != "deepseek-v4-pro" || trace.ActualModel != "deepseek-v4-pro" {
		t.Errorf("models = %q/%q", trace.RequestedModel, trace.ActualModel)
	}
	if trace.Protocol != string(ProtocolOpenAIResponses) {
		t.Errorf("protocol = %q", trace.Protocol)
	}
	if trace.PromptName != "knowledge_decision" || trace.PromptVersion != "v1" {
		t.Errorf("prompt = %q:%q", trace.PromptName, trace.PromptVersion)
	}
	if trace.InputTokens != 1000 || trace.OutputTokens != 500 {
		t.Errorf("tokens = %d/%d", trace.InputTokens, trace.OutputTokens)
	}
	// (1000*1.0 + 500*4.0) / 1e6 = 0.003
	if diff := trace.CostUSD - 0.003; diff > 1e-9 || diff < -1e-9 {
		t.Errorf("cost = %v, want 0.003", trace.CostUSD)
	}
	if trace.Attempts != 1 || trace.FirstTokenLatencyMs != nil {
		t.Errorf("attempts/ttft = %d/%v", trace.Attempts, trace.FirstTokenLatencyMs)
	}

	summary := uc.GetMetrics()
	if summary.Totals.Calls != 1 || summary.Totals.Success != 1 {
		t.Errorf("totals = %+v", summary.Totals)
	}
	if _, ok := summary.ByPrompt["knowledge_decision:v1"]; !ok {
		t.Errorf("by_prompt = %v", summary.ByPrompt)
	}
}

func TestCompleteWithoutSchemaLeavesParsedNil(t *testing.T) {
	provider := &fakeProvider{
		completeFn: func(_ context.Context, _ *CompletionRequest) (*Completion, error) {
			return &Completion{Content: "你好", Usage: Usage{InputTokens: 3, OutputTokens: 2}}, nil
		},
	}
	uc := newTestUsecase(t, defaultFactory(provider), nil)
	resp, err := uc.Complete(context.Background(), demoRequest())
	if err != nil {
		t.Fatalf("Complete() error = %v", err)
	}
	if resp.Parsed != nil {
		t.Errorf("parsed = %v, want nil", resp.Parsed)
	}
	if resp.Content != "你好" {
		t.Errorf("content = %q", resp.Content)
	}
}

func TestCompleteStructuredErrors(t *testing.T) {
	t.Run("invalid json", func(t *testing.T) {
		provider := &fakeProvider{
			completeFn: func(_ context.Context, _ *CompletionRequest) (*Completion, error) {
				return &Completion{Content: "这不是 JSON", Usage: Usage{InputTokens: 5, OutputTokens: 2}}, nil
			},
		}
		uc := newTestUsecase(t, defaultFactory(provider), nil)
		req := demoRequest()
		req.ResponseSchema = demoPersonSchema()
		_, err := uc.Complete(context.Background(), req)
		ge := requireGatewayErrorCode(t, err, v1.ErrorReason_INVALID_JSON)
		if ge.HTTPStatus != 502 {
			t.Errorf("status = %d, want 502", ge.HTTPStatus)
		}
		traces := uc.ListTraces()
		if len(traces) != 1 || traces[0].Status != TraceStatusFailed || traces[0].ErrorCode != "invalid_json" || traces[0].Attempts != 1 {
			t.Errorf("traces = %+v", traces)
		}
		// The upstream call succeeded before validation failed, so the failure
		// trace keeps the consumed usage instead of marking it unknown.
		if traces[0].InputTokens != 5 || traces[0].OutputTokens != 2 || !traces[0].UsageKnown {
			t.Errorf("failure trace usage = %+v, want consumed 5/2 known", traces[0])
		}
	})

	t.Run("schema violation", func(t *testing.T) {
		provider := &fakeProvider{
			completeFn: func(_ context.Context, _ *CompletionRequest) (*Completion, error) {
				return &Completion{Content: `{"name":"小明"}`, Usage: Usage{InputTokens: 5, OutputTokens: 2}}, nil
			},
		}
		uc := newTestUsecase(t, defaultFactory(provider), nil)
		req := demoRequest()
		req.ResponseSchema = demoPersonSchema()
		_, err := uc.Complete(context.Background(), req)
		ge := requireGatewayErrorCode(t, err, v1.ErrorReason_SCHEMA_VALIDATION_FAILED)
		if ge.HTTPStatus != 502 {
			t.Errorf("status = %d, want 502", ge.HTTPStatus)
		}
		traces := uc.ListTraces()
		if traces[0].ErrorCode != "schema_validation_failed" {
			t.Errorf("error_code = %q", traces[0].ErrorCode)
		}
		if traces[0].InputTokens != 5 || traces[0].OutputTokens != 2 || !traces[0].UsageKnown || traces[0].Attempts != 1 {
			t.Errorf("failure trace = %+v, want consumed usage and attempts=1", traces[0])
		}
	})

	t.Run("invalid schema fails fast without calling upstream", func(t *testing.T) {
		provider := &fakeProvider{}
		uc := newTestUsecase(t, defaultFactory(provider), nil)
		req := demoRequest()
		req.ResponseSchema = map[string]any{"type": "not-a-json-type"}
		_, err := uc.Complete(context.Background(), req)
		ge := requireGatewayErrorCode(t, err, v1.ErrorReason_INVALID_REQUEST)
		if ge.HTTPStatus != 400 {
			t.Errorf("status = %d, want 400", ge.HTTPStatus)
		}
		if complete, _ := provider.counts(); complete != 0 {
			t.Errorf("provider calls = %d, want 0", complete)
		}
	})
}

func TestCompleteRetryPolicy(t *testing.T) {
	t.Run("retries retryable failures then succeeds", func(t *testing.T) {
		var mu sync.Mutex
		failures := 0
		provider := &fakeProvider{
			completeFn: func(_ context.Context, _ *CompletionRequest) (*Completion, error) {
				mu.Lock()
				defer mu.Unlock()
				if failures < 2 {
					failures++
					return nil, UpstreamTimeout()
				}
				return &Completion{Content: "ok", Usage: Usage{InputTokens: 10, OutputTokens: 4}}, nil
			},
		}
		uc := newTestUsecase(t, defaultFactory(provider), func(cfg *conf.LLM) {
			cfg.RetryBaseDelay = durationpb.New(10 * time.Millisecond)
		})
		started := time.Now()
		resp, err := uc.Complete(context.Background(), demoRequest())
		elapsed := time.Since(started)
		if err != nil {
			t.Fatalf("Complete() error = %v", err)
		}
		if resp.Attempts != 3 {
			t.Errorf("attempts = %d, want 3", resp.Attempts)
		}
		if complete, _ := provider.counts(); complete != 3 {
			t.Errorf("provider calls = %d, want 3", complete)
		}
		// Jitter stays within [cap/2, cap]: attempt 1 cap=10ms -> [5,10]ms,
		// attempt 2 cap=20ms -> [10,20]ms, so the total is at least 15ms.
		if elapsed < 15*time.Millisecond {
			t.Errorf("elapsed = %v, want >= 15ms (bounded exponential backoff)", elapsed)
		}
		traces := uc.ListTraces()
		if len(traces) != 1 || traces[0].Status != TraceStatusSuccess || traces[0].Attempts != 3 {
			t.Errorf("traces = %+v", traces)
		}
	})

	t.Run("does not retry non-retryable errors", func(t *testing.T) {
		provider := &fakeProvider{
			completeFn: func(_ context.Context, _ *CompletionRequest) (*Completion, error) {
				return nil, UpstreamBadRequest(400, "bad")
			},
		}
		uc := newTestUsecase(t, defaultFactory(provider), nil)
		_, err := uc.Complete(context.Background(), demoRequest())
		ge := requireGatewayErrorCode(t, err, v1.ErrorReason_UPSTREAM_BAD_REQUEST)
		if ge.HTTPStatus != 400 {
			t.Errorf("status = %d, want 400", ge.HTTPStatus)
		}
		if complete, _ := provider.counts(); complete != 1 {
			t.Errorf("provider calls = %d, want 1", complete)
		}
		traces := uc.ListTraces()
		if traces[0].Attempts != 1 || traces[0].ErrorCode != "upstream_bad_request" {
			t.Errorf("trace = %+v", traces[0])
		}
	})

	t.Run("stops after max attempts", func(t *testing.T) {
		provider := &fakeProvider{
			completeFn: func(_ context.Context, _ *CompletionRequest) (*Completion, error) {
				return nil, UpstreamServerError("boom")
			},
		}
		uc := newTestUsecase(t, defaultFactory(provider), nil)
		_, err := uc.Complete(context.Background(), demoRequest())
		ge := requireGatewayErrorCode(t, err, v1.ErrorReason_UPSTREAM_SERVER_ERROR)
		if ge.HTTPStatus != 502 || !ge.Retryable {
			t.Errorf("status/retryable = %d/%v", ge.HTTPStatus, ge.Retryable)
		}
		if complete, _ := provider.counts(); complete != 3 {
			t.Errorf("provider calls = %d, want 3", complete)
		}
		traces := uc.ListTraces()
		if traces[0].Attempts != 3 || traces[0].Status != TraceStatusFailed {
			t.Errorf("trace = %+v", traces[0])
		}
		if traces[0].UsageKnown || traces[0].InputTokens != 0 || traces[0].OutputTokens != 0 {
			t.Errorf("failed call must record unknown zero usage: %+v", traces[0])
		}
	})
}

func TestCompleteUnknownModelAndRateLimit(t *testing.T) {
	t.Run("unknown model", func(t *testing.T) {
		provider := &fakeProvider{}
		factory := defaultFactory(provider)
		uc := newTestUsecase(t, factory, nil)
		req := demoRequest()
		req.Model = "gpt-4o"
		_, err := uc.Complete(context.Background(), req)
		ge := requireGatewayErrorCode(t, err, v1.ErrorReason_UNKNOWN_MODEL)
		if ge.HTTPStatus != 400 || ge.Retryable {
			t.Errorf("status/retryable = %d/%v", ge.HTTPStatus, ge.Retryable)
		}
		if factory.callCount() != 0 {
			t.Errorf("factory calls = %d, want 0", factory.callCount())
		}
		traces := uc.ListTraces()
		if len(traces) != 1 || traces[0].ErrorCode != "unknown_model" || traces[0].Attempts != 0 {
			t.Errorf("traces = %+v", traces)
		}
	})

	t.Run("per-model sliding window", func(t *testing.T) {
		pro := &fakeProvider{protocol: ProtocolOpenAIResponses}
		flash := &fakeProvider{protocol: ProtocolAnthropicMessages}
		factory := &fakeFactory{providers: map[Protocol]LLMProvider{
			ProtocolOpenAIResponses:   pro,
			ProtocolAnthropicMessages: flash,
		}}
		uc := newTestUsecase(t, factory, func(cfg *conf.LLM) {
			cfg.Models[0].Rpm = 2
		})
		for i := 0; i < 2; i++ {
			if _, err := uc.Complete(context.Background(), demoRequest()); err != nil {
				t.Fatalf("call %d error = %v", i, err)
			}
		}
		// Third pro call hits the limit; the provider must not be called.
		_, err := uc.Complete(context.Background(), demoRequest())
		ge := requireGatewayErrorCode(t, err, v1.ErrorReason_RATE_LIMITED)
		if ge.HTTPStatus != 429 || ge.RetryAfter < 1 || ge.RetryAfter > 60 {
			t.Errorf("status/retry_after = %d/%d", ge.HTTPStatus, ge.RetryAfter)
		}
		if ge.Retryable {
			t.Error("gateway rate limit must not be retryable")
		}
		if complete, _ := pro.counts(); complete != 2 {
			t.Errorf("pro provider calls = %d, want 2", complete)
		}

		// The other model has an independent window.
		req := demoRequest()
		req.Model = "deepseek-v4-flash"
		if _, err := uc.Complete(context.Background(), req); err != nil {
			t.Fatalf("flash call error = %v", err)
		}
		summary := uc.GetMetrics()
		if summary.ByErrorCode["rate_limited"] != 1 {
			t.Errorf("by_error_code = %v", summary.ByErrorCode)
		}
		rateLimited, ok := summary.ByModel["deepseek-v4-pro"]
		if !ok || rateLimited.Calls != 3 || rateLimited.Failed != 1 || rateLimited.Errors["rate_limited"] != 1 {
			t.Errorf("by_model[pro] = %+v", rateLimited)
		}
		if _, ok := summary.ByModel["deepseek-v4-flash"]; !ok {
			t.Errorf("by_model = %v", summary.ByModel)
		}
	})
}

func TestCompletePromptErrors(t *testing.T) {
	t.Run("unknown template", func(t *testing.T) {
		provider := &fakeProvider{}
		uc := newTestUsecase(t, defaultFactory(provider), nil)
		req := demoRequest()
		req.Prompt = &PromptSelection{Name: "nope", Version: "v1"}
		_, err := uc.Complete(context.Background(), req)
		ge := requireGatewayErrorCode(t, err, v1.ErrorReason_UNKNOWN_PROMPT_TEMPLATE)
		if ge.HTTPStatus != 400 {
			t.Errorf("status = %d, want 400", ge.HTTPStatus)
		}
		if complete, _ := provider.counts(); complete != 0 {
			t.Errorf("provider calls = %d, want 0", complete)
		}
		traces := uc.ListTraces()
		if traces[0].ErrorCode != "unknown_prompt_template" {
			t.Errorf("trace error_code = %q", traces[0].ErrorCode)
		}
	})

	t.Run("missing variable", func(t *testing.T) {
		provider := &fakeProvider{}
		uc := newTestUsecase(t, defaultFactory(provider), nil)
		req := demoRequest()
		req.Prompt = &PromptSelection{
			Name:      "knowledge_decision",
			Version:   "v2",
			Variables: map[string]string{"product_name": "验收系统"}, // audience, tone missing
		}
		_, err := uc.Complete(context.Background(), req)
		ge := requireGatewayErrorCode(t, err, v1.ErrorReason_MISSING_PROMPT_VARIABLE)
		if !strings.Contains(ge.Message, "audience") {
			t.Errorf("message = %q, want it to name the missing variable", ge.Message)
		}
		if complete, _ := provider.counts(); complete != 0 {
			t.Errorf("provider calls = %d, want 0", complete)
		}
	})
}

func TestPromptLibrary(t *testing.T) {
	library, err := LoadPromptLibrary("../../prompts/templates.json")
	if err != nil {
		t.Fatalf("LoadPromptLibrary() error = %v", err)
	}
	all := library.List("", "")
	if len(all) != 3 {
		t.Fatalf("templates = %d, want 3", len(all))
	}
	if all[0].Name != "knowledge_decision" || all[0].Version != "v1" ||
		all[1].Name != "knowledge_decision" || all[1].Version != "v2" ||
		all[2].Name != "support_reply" || all[2].Version != "v1" {
		t.Errorf("order = %+v", all)
	}
	if byName := library.List("knowledge_decision", ""); len(byName) != 2 {
		t.Errorf("filter by name = %d, want 2", len(byName))
	}
	if byVersion := library.List("", "v1"); len(byVersion) != 2 {
		t.Errorf("filter by version = %d, want 2", len(byVersion))
	}
	v2 := all[1]
	variables := v2.Variables()
	want := []string{"product_name", "audience", "tone"}
	if len(variables) != len(want) {
		t.Fatalf("variables = %v, want %v", variables, want)
	}
	for i := range want {
		if variables[i] != want[i] {
			t.Fatalf("variables = %v, want %v", variables, want)
		}
	}

	rendered, err := library.Render(&PromptSelection{
		Name:      "knowledge_decision",
		Version:   "v2",
		Variables: map[string]string{"product_name": "验收系统", "audience": "内部运营", "tone": "简洁"},
	})
	if err != nil {
		t.Fatalf("Render() error = %v", err)
	}
	if rendered.Role != "system" || !strings.Contains(rendered.Content, "面向内部运营") || !strings.Contains(rendered.Content, "语气简洁") {
		t.Errorf("rendered = %+v", rendered)
	}

	t.Run("missing file", func(t *testing.T) {
		_, err := LoadPromptLibrary(filepath.Join(t.TempDir(), "nope.json"))
		requireGatewayErrorCode(t, err, v1.ErrorReason_PROMPT_TEMPLATE_INVALID)
	})

	t.Run("duplicate template", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "templates.json")
		data := `[{"name":"a","version":"v1","system_template":"x"},{"name":"a","version":"v1","system_template":"y"}]`
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := LoadPromptLibrary(path)
		requireGatewayErrorCode(t, err, v1.ErrorReason_PROMPT_TEMPLATE_INVALID)
	})
}

func TestCompleteUsesDefaultTimeout(t *testing.T) {
	provider := &fakeProvider{}
	uc := newTestUsecase(t, defaultFactory(provider), func(cfg *conf.LLM) {
		cfg.DefaultTimeout = durationpb.New(12 * time.Second)
	})
	req := demoRequest()
	req.Timeout = 0
	if _, err := uc.Complete(context.Background(), req); err != nil {
		t.Fatalf("Complete() error = %v", err)
	}
	if provider.lastRequest.Timeout != 12*time.Second {
		t.Errorf("timeout = %v, want 12s", provider.lastRequest.Timeout)
	}
}

func TestStreamSuccess(t *testing.T) {
	ttft := int64(123)
	provider := &fakeProvider{
		streamFn: func(_ context.Context, _ *CompletionRequest, onDelta func(string) error) (*StreamResult, error) {
			if err := onDelta("你好"); err != nil {
				return nil, err
			}
			if err := onDelta("世界"); err != nil {
				return nil, err
			}
			return &StreamResult{Usage: Usage{InputTokens: 10, OutputTokens: 5}, FirstTokenLatencyMs: &ttft}, nil
		},
	}
	uc := newTestUsecase(t, defaultFactory(provider), nil)

	var events []StreamEvent
	err := uc.Stream(context.Background(), demoRequest(), func(event StreamEvent) error {
		events = append(events, event)
		return nil
	})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("events = %+v, want 3", events)
	}
	if events[0].Type != StreamEventDelta || events[0].Delta != "你好" || events[1].Delta != "世界" {
		t.Errorf("delta events = %+v", events[:2])
	}
	done := events[2]
	if done.Type != StreamEventCompleted || done.Model != "deepseek-v4-pro" {
		t.Errorf("completed event = %+v", done)
	}
	if done.Usage != (Usage{InputTokens: 10, OutputTokens: 5}) {
		t.Errorf("usage = %+v", done.Usage)
	}
	if done.FirstTokenLatencyMs == nil || *done.FirstTokenLatencyMs != 123 {
		t.Errorf("ttft = %v, want 123", done.FirstTokenLatencyMs)
	}

	traces := uc.ListTraces()
	if len(traces) != 1 {
		t.Fatalf("traces = %d, want 1", len(traces))
	}
	trace := traces[0]
	if trace.Status != TraceStatusSuccess || trace.Attempts != 1 || trace.Protocol != string(ProtocolOpenAIResponses) {
		t.Errorf("trace = %+v", trace)
	}
	if trace.FirstTokenLatencyMs == nil || *trace.FirstTokenLatencyMs != 123 {
		t.Errorf("trace ttft = %v", trace.FirstTokenLatencyMs)
	}
	if trace.InputTokens != 10 || trace.OutputTokens != 5 {
		t.Errorf("trace tokens = %d/%d", trace.InputTokens, trace.OutputTokens)
	}
}

func TestStreamRetriesBeforeFirstDelta(t *testing.T) {
	var mu sync.Mutex
	attempts := 0
	provider := &fakeProvider{
		streamFn: func(_ context.Context, _ *CompletionRequest, onDelta func(string) error) (*StreamResult, error) {
			mu.Lock()
			attempts++
			current := attempts
			mu.Unlock()
			if current == 1 {
				return nil, UpstreamTimeout()
			}
			if err := onDelta("ok"); err != nil {
				return nil, err
			}
			ttft := int64(80)
			return &StreamResult{Usage: Usage{InputTokens: 4, OutputTokens: 2}, FirstTokenLatencyMs: &ttft}, nil
		},
	}
	uc := newTestUsecase(t, defaultFactory(provider), nil)
	var events []StreamEvent
	err := uc.Stream(context.Background(), demoRequest(), func(event StreamEvent) error {
		events = append(events, event)
		return nil
	})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	if len(events) != 2 || events[0].Delta != "ok" || events[1].Type != StreamEventCompleted {
		t.Fatalf("events = %+v", events)
	}
	if _, streams := provider.counts(); streams != 2 {
		t.Errorf("stream calls = %d, want 2", streams)
	}
	traces := uc.ListTraces()
	if len(traces) != 1 || traces[0].Attempts != 2 || traces[0].Status != TraceStatusSuccess {
		t.Errorf("traces = %+v", traces)
	}
}

func TestStreamDoesNotRetryAfterFirstDelta(t *testing.T) {
	provider := &fakeProvider{
		streamFn: func(_ context.Context, _ *CompletionRequest, onDelta func(string) error) (*StreamResult, error) {
			if err := onDelta("partial"); err != nil {
				return nil, err
			}
			return nil, UpstreamStreamFailed("connection reset")
		},
	}
	uc := newTestUsecase(t, defaultFactory(provider), nil)
	var events []StreamEvent
	err := uc.Stream(context.Background(), demoRequest(), func(event StreamEvent) error {
		events = append(events, event)
		return nil
	})
	// Once text is on the wire the failure is reported in-band, not as an error.
	if err != nil {
		t.Fatalf("Stream() error = %v, want nil", err)
	}
	if len(events) != 2 {
		t.Fatalf("events = %+v, want delta + failed", events)
	}
	failed := events[1]
	if failed.Type != StreamEventFailed || failed.Code != "upstream_stream_failed" || failed.Message == "" {
		t.Errorf("failed event = %+v", failed)
	}
	if _, streams := provider.counts(); streams != 1 {
		t.Errorf("stream calls = %d, want 1 (no retry after delta)", streams)
	}
	traces := uc.ListTraces()
	if len(traces) != 1 || traces[0].Status != TraceStatusFailed || traces[0].ErrorCode != "upstream_stream_failed" || traces[0].Attempts != 1 {
		t.Errorf("traces = %+v", traces)
	}
}

func TestStreamFailureBeforeDeltaReturnsError(t *testing.T) {
	provider := &fakeProvider{
		streamFn: func(_ context.Context, _ *CompletionRequest, _ func(string) error) (*StreamResult, error) {
			return nil, UpstreamBadRequest(400, "bad request")
		},
	}
	uc := newTestUsecase(t, defaultFactory(provider), nil)
	emitted := 0
	err := uc.Stream(context.Background(), demoRequest(), func(StreamEvent) error {
		emitted++
		return nil
	})
	ge := requireGatewayErrorCode(t, err, v1.ErrorReason_UPSTREAM_BAD_REQUEST)
	if ge.HTTPStatus != 400 {
		t.Errorf("status = %d, want 400", ge.HTTPStatus)
	}
	if emitted != 0 {
		t.Errorf("emitted = %d, want 0", emitted)
	}
	traces := uc.ListTraces()
	if len(traces) != 1 || traces[0].Status != TraceStatusFailed || traces[0].ErrorCode != "upstream_bad_request" {
		t.Errorf("traces = %+v", traces)
	}
	if traces[0].UsageKnown {
		t.Errorf("stream failure without usage must record usage_known=false: %+v", traces[0])
	}
}

func TestStreamPreflightErrors(t *testing.T) {
	provider := &fakeProvider{}
	uc := newTestUsecase(t, defaultFactory(provider), nil)

	req := demoRequest()
	req.Model = "missing"
	emitted := 0
	err := uc.Stream(context.Background(), req, func(StreamEvent) error {
		emitted++
		return nil
	})
	requireGatewayErrorCode(t, err, v1.ErrorReason_UNKNOWN_MODEL)
	if emitted != 0 {
		t.Errorf("emitted = %d, want 0", emitted)
	}
	if _, streams := provider.counts(); streams != 0 {
		t.Errorf("stream calls = %d, want 0", streams)
	}
}

func TestStreamStopsWhenEmitFails(t *testing.T) {
	provider := &fakeProvider{
		streamFn: func(_ context.Context, _ *CompletionRequest, onDelta func(string) error) (*StreamResult, error) {
			if err := onDelta("first"); err != nil {
				return nil, err
			}
			return &StreamResult{}, nil
		},
	}
	uc := newTestUsecase(t, defaultFactory(provider), nil)
	boom := errors.New("client disconnected")
	err := uc.Stream(context.Background(), demoRequest(), func(StreamEvent) error {
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("Stream() error = %v, want %v", err, boom)
	}
	traces := uc.ListTraces()
	if len(traces) != 1 || traces[0].Status != TraceStatusFailed {
		t.Errorf("traces = %+v", traces)
	}
}

func TestComputeMetrics(t *testing.T) {
	ttft200 := int64(200)
	ttft100 := int64(100)
	traces := []CallTrace{
		{
			RequestedModel: "deepseek-v4-pro", ActualModel: "deepseek-v4-pro",
			Protocol: "openai_responses", PromptName: "knowledge_decision", PromptVersion: "v1",
			Status: TraceStatusSuccess, InputTokens: 100, OutputTokens: 50,
			CostUSD: 0.0003, LatencyMs: 1000, FirstTokenLatencyMs: &ttft200, Attempts: 1,
		},
		{
			RequestedModel: "deepseek-v4-pro", ActualModel: "deepseek-v4-pro",
			Protocol: "openai_responses", PromptName: "knowledge_decision", PromptVersion: "v1",
			Status: TraceStatusFailed, ErrorCode: "upstream_timeout", LatencyMs: 500, Attempts: 3,
		},
		{
			RequestedModel: "deepseek-v4-flash", ActualModel: "deepseek-v4-flash",
			Protocol: "anthropic_messages",
			Status:   TraceStatusSuccess, InputTokens: 200, OutputTokens: 100,
			CostUSD: 0.0004, LatencyMs: 300, FirstTokenLatencyMs: &ttft100, Attempts: 1,
		},
		{
			RequestedModel: "ghost-model",
			Status:         TraceStatusFailed, ErrorCode: "rate_limited", LatencyMs: 10, Attempts: 0,
		},
	}
	summary := ComputeMetrics(traces)

	totals := summary.Totals
	if totals.Calls != 4 || totals.Success != 2 || totals.Failed != 2 {
		t.Errorf("totals counts = %+v", totals)
	}
	if totals.InputTokens != 300 || totals.OutputTokens != 150 || totals.TotalTokens != 450 {
		t.Errorf("totals tokens = %+v", totals)
	}
	if diff := totals.CostUSD - 0.0007; diff > 1e-9 || diff < -1e-9 {
		t.Errorf("totals cost = %v, want 0.0007", totals.CostUSD)
	}
	if totals.AvgLatencyMs == nil || *totals.AvgLatencyMs != 452.5 {
		t.Errorf("totals avg latency = %v, want 452.5", totals.AvgLatencyMs)
	}
	if totals.AvgFirstTokenLatencyMs == nil || *totals.AvgFirstTokenLatencyMs != 150 {
		t.Errorf("totals avg ttft = %v, want 150", totals.AvgFirstTokenLatencyMs)
	}
	if totals.Errors["upstream_timeout"] != 1 || totals.Errors["rate_limited"] != 1 {
		t.Errorf("totals errors = %v", totals.Errors)
	}

	pro := summary.ByModel["deepseek-v4-pro"]
	if pro.Calls != 2 || pro.Success != 1 || pro.Failed != 1 || pro.TotalTokens != 150 {
		t.Errorf("by_model[pro] = %+v", pro)
	}
	if pro.AvgLatencyMs == nil || *pro.AvgLatencyMs != 750 {
		t.Errorf("pro avg latency = %v, want 750", pro.AvgLatencyMs)
	}
	if pro.AvgFirstTokenLatencyMs == nil || *pro.AvgFirstTokenLatencyMs != 200 {
		t.Errorf("pro avg ttft = %v, want 200", pro.AvgFirstTokenLatencyMs)
	}
	if pro.Errors["upstream_timeout"] != 1 {
		t.Errorf("pro errors = %v", pro.Errors)
	}

	if _, ok := summary.ByModel["ghost-model"]; !ok {
		t.Errorf("requested model fallback missing, by_model = %v", summary.ByModel)
	}
	if _, ok := summary.ByProtocol["unknown"]; !ok {
		t.Errorf("unknown protocol fallback missing, by_protocol = %v", summary.ByProtocol)
	}
	if _, ok := summary.ByProtocol["openai_responses"]; !ok {
		t.Errorf("by_protocol = %v", summary.ByProtocol)
	}
	if _, ok := summary.ByProtocol["anthropic_messages"]; !ok {
		t.Errorf("by_protocol = %v", summary.ByProtocol)
	}
	if _, ok := summary.ByPrompt["knowledge_decision:v1"]; !ok {
		t.Errorf("by_prompt = %v", summary.ByPrompt)
	}
	if _, ok := summary.ByPrompt["none"]; !ok {
		t.Errorf("by_prompt = %v", summary.ByPrompt)
	}
	if summary.ByErrorCode["upstream_timeout"] != 1 || summary.ByErrorCode["rate_limited"] != 1 {
		t.Errorf("by_error_code = %v", summary.ByErrorCode)
	}
}

// ---- review-feedback regression tests -------------------------------------

// TestBackoffDelayWithinExponentialCap verifies the jitter is bounded by the
// exponential cap of the current attempt: delay in [cap/2, cap].
func TestBackoffDelayWithinExponentialCap(t *testing.T) {
	policy := RetryPolicy{MaxAttempts: 3, BaseDelay: 100 * time.Millisecond}
	for attempt := 1; attempt <= 4; attempt++ {
		cap := 100 * time.Millisecond * time.Duration(1<<(attempt-1))
		half := cap / 2
		for i := 0; i < 200; i++ {
			delay := policy.backoffDelay(attempt)
			if delay < half || delay > cap {
				t.Fatalf("attempt %d delay = %v, want within [%v, %v]", attempt, delay, half, cap)
			}
		}
	}

	// Injected jitter hooks let tests pin both ends of the interval.
	low := RetryPolicy{BaseDelay: 80 * time.Millisecond, jitter: func(cap time.Duration) time.Duration { return cap / 2 }}
	high := RetryPolicy{BaseDelay: 80 * time.Millisecond, jitter: func(cap time.Duration) time.Duration { return cap }}
	if got := low.backoffDelay(2); got != 80*time.Millisecond {
		t.Errorf("low jitter delay = %v, want 80ms (cap/2 of 160ms)", got)
	}
	if got := high.backoffDelay(2); got != 160*time.Millisecond {
		t.Errorf("high jitter delay = %v, want 160ms (cap)", got)
	}
}

// TestRetryDoSleepsWithinBounds captures the actual delays through the
// injectable sleep hook.
func TestRetryDoSleepsWithinBounds(t *testing.T) {
	var delays []time.Duration
	policy := RetryPolicy{
		MaxAttempts: 3,
		BaseDelay:   10 * time.Millisecond,
		jitter:      func(cap time.Duration) time.Duration { return cap / 2 },
		sleep: func(_ context.Context, delay time.Duration) error {
			delays = append(delays, delay)
			return nil
		},
	}
	attempts := 0
	_, err := policy.Do(context.Background(), func() error {
		attempts++
		return UpstreamTimeout()
	})
	requireGatewayErrorCode(t, err, v1.ErrorReason_UPSTREAM_TIMEOUT)
	if attempts != 3 {
		t.Errorf("attempts = %d, want 3", attempts)
	}
	if len(delays) != 2 || delays[0] != 5*time.Millisecond || delays[1] != 10*time.Millisecond {
		t.Errorf("delays = %v, want [5ms 10ms]", delays)
	}
}

// TestRateLimitWindowConfigurable verifies llm.rate_window drives the sliding
// window, the Retry-After value, and that a call recovers after the window.
func TestRateLimitWindowConfigurable(t *testing.T) {
	provider := &fakeProvider{protocol: ProtocolOpenAIResponses}
	uc := newTestUsecase(t, defaultFactory(provider), func(cfg *conf.LLM) {
		cfg.RateWindow = durationpb.New(10 * time.Second)
		cfg.Models[0].Rpm = 1
	})
	if uc.limiter.window != 10*time.Second {
		t.Fatalf("limiter window = %v, want 10s", uc.limiter.window)
	}

	now := time.Unix(1000, 0)
	uc.limiter.nowFunc = func() time.Time { return now }

	if _, err := uc.Complete(context.Background(), demoRequest()); err != nil {
		t.Fatalf("first call error = %v", err)
	}
	_, err := uc.Complete(context.Background(), demoRequest())
	ge := requireGatewayErrorCode(t, err, v1.ErrorReason_RATE_LIMITED)
	if ge.RetryAfter != 10 {
		t.Errorf("retry_after = %d, want 10", ge.RetryAfter)
	}

	now = now.Add(4 * time.Second)
	_, err = uc.Complete(context.Background(), demoRequest())
	ge = requireGatewayErrorCode(t, err, v1.ErrorReason_RATE_LIMITED)
	if ge.RetryAfter != 6 {
		t.Errorf("retry_after after 4s = %d, want 6", ge.RetryAfter)
	}

	now = now.Add(6*time.Second + time.Millisecond)
	if _, err := uc.Complete(context.Background(), demoRequest()); err != nil {
		t.Fatalf("call after window expired error = %v", err)
	}
}

func TestRateLimitWindowDefaultFallback(t *testing.T) {
	if got := NewModelRateLimiter(0).window; got != defaultRateLimitWindow {
		t.Errorf("window = %v, want default %v", got, defaultRateLimitWindow)
	}
	if got := NewModelRateLimiter(-time.Second).window; got != defaultRateLimitWindow {
		t.Errorf("window = %v, want default %v", got, defaultRateLimitWindow)
	}
	uc := newTestUsecase(t, defaultFactory(&fakeProvider{}), nil)
	if uc.limiter.window != 60*time.Second {
		t.Errorf("default usecase window = %v, want 60s", uc.limiter.window)
	}
}

// TestUsageDimensionsInTraceAndMetrics covers cached/reasoning/cache_creation
// propagation and usage_known on successful calls.
func TestUsageDimensionsInTraceAndMetrics(t *testing.T) {
	provider := &fakeProvider{
		protocol: ProtocolOpenAIResponses,
		completeFn: func(context.Context, *CompletionRequest) (*Completion, error) {
			return &Completion{
				Content: "ok",
				Usage: Usage{
					InputTokens:         100,
					OutputTokens:        40,
					CachedTokens:        30,
					ReasoningTokens:     12,
					CacheCreationTokens: 7,
				},
			}, nil
		},
	}
	uc := newTestUsecase(t, defaultFactory(provider), nil)
	resp, err := uc.Complete(context.Background(), demoRequest())
	if err != nil {
		t.Fatalf("Complete() error = %v", err)
	}
	if resp.Usage.CachedTokens != 30 || resp.Usage.ReasoningTokens != 12 || resp.Usage.CacheCreationTokens != 7 || !resp.Usage.Known() {
		t.Errorf("usage = %+v", resp.Usage)
	}
	trace := uc.ListTraces()[0]
	if trace.CachedTokens != 30 || trace.ReasoningTokens != 12 || trace.CacheCreationTokens != 7 || !trace.UsageKnown {
		t.Errorf("trace = %+v", trace)
	}
	// Cost still uses input/output only: (100*1.0 + 40*4.0) / 1e6 = 0.00026.
	if diff := trace.CostUSD - 0.00026; diff > 1e-12 || diff < -1e-12 {
		t.Errorf("cost = %v, want 0.00026", trace.CostUSD)
	}
	totals := uc.GetMetrics().Totals
	if totals.CachedTokens != 30 || totals.ReasoningTokens != 12 || totals.CacheCreationTokens != 7 || totals.UnknownUsageCalls != 0 {
		t.Errorf("metrics totals = %+v", totals)
	}
}

func TestUnknownUsageRecordedInTraceAndMetrics(t *testing.T) {
	provider := &fakeProvider{
		protocol: ProtocolOpenAIResponses,
		completeFn: func(context.Context, *CompletionRequest) (*Completion, error) {
			return &Completion{Content: "ok", Usage: UnknownUsage()}, nil
		},
		streamFn: func(_ context.Context, _ *CompletionRequest, onDelta func(string) error) (*StreamResult, error) {
			if err := onDelta("hi"); err != nil {
				return nil, err
			}
			return &StreamResult{Usage: UnknownUsage()}, nil
		},
	}
	uc := newTestUsecase(t, defaultFactory(provider), nil)
	if _, err := uc.Complete(context.Background(), demoRequest()); err != nil {
		t.Fatalf("Complete() error = %v", err)
	}
	var events []StreamEvent
	if err := uc.Stream(context.Background(), demoRequest(), func(event StreamEvent) error {
		events = append(events, event)
		return nil
	}); err != nil {
		t.Fatalf("Stream() error = %v", err)
	}

	completed := events[len(events)-1]
	if completed.Type != StreamEventCompleted || completed.Usage.Known() {
		t.Errorf("completed event = %+v, want unknown usage", completed)
	}
	traces := uc.ListTraces()
	if len(traces) != 2 {
		t.Fatalf("traces = %d, want 2", len(traces))
	}
	for i, trace := range traces {
		if trace.UsageKnown || trace.InputTokens != 0 || trace.OutputTokens != 0 {
			t.Errorf("trace[%d] = %+v, want usage_known=false with zero counters", i, trace)
		}
	}
	summary := uc.GetMetrics()
	if summary.Totals.UnknownUsageCalls != 2 {
		t.Errorf("unknown_usage_calls = %d, want 2", summary.Totals.UnknownUsageCalls)
	}
	if summary.ByModel["deepseek-v4-pro"].UnknownUsageCalls != 2 {
		t.Errorf("by_model unknown_usage_calls = %+v", summary.ByModel["deepseek-v4-pro"])
	}
}

// TestStreamFailureKeepsPartialUsage: a stream that emitted text and then
// failed must keep the usage reported before the failure on the trace.
func TestStreamFailureKeepsPartialUsage(t *testing.T) {
	provider := &fakeProvider{
		streamFn: func(_ context.Context, _ *CompletionRequest, onDelta func(string) error) (*StreamResult, error) {
			if err := onDelta("部分"); err != nil {
				return nil, err
			}
			return &StreamResult{Usage: Usage{InputTokens: 20, CachedTokens: 5}}, UpstreamStreamFailed("中断")
		},
	}
	uc := newTestUsecase(t, defaultFactory(provider), nil)
	var events []StreamEvent
	err := uc.Stream(context.Background(), demoRequest(), func(event StreamEvent) error {
		events = append(events, event)
		return nil
	})
	if err != nil {
		t.Fatalf("Stream() error = %v, want nil (reported in-band)", err)
	}
	if len(events) != 2 || events[1].Type != StreamEventFailed {
		t.Fatalf("events = %+v", events)
	}
	trace := uc.ListTraces()[0]
	if trace.Status != TraceStatusFailed || trace.ErrorCode != "upstream_stream_failed" || trace.Attempts != 1 {
		t.Errorf("trace = %+v", trace)
	}
	if trace.InputTokens != 20 || trace.CachedTokens != 5 || !trace.UsageKnown {
		t.Errorf("trace usage = %+v, want partial 20/5 known", trace)
	}
}

// TestStreamIncompleteBeforeDeltaRetriesAndKeepsUsage: an incomplete stream
// (missing success terminal) is retryable before the first delta and the
// failure trace keeps the usage of the last attempt.
func TestStreamIncompleteBeforeDeltaRetriesAndKeepsUsage(t *testing.T) {
	provider := &fakeProvider{
		streamFn: func(context.Context, *CompletionRequest, func(string) error) (*StreamResult, error) {
			return &StreamResult{Usage: Usage{InputTokens: 7}}, UpstreamStreamIncomplete("提前结束")
		},
	}
	uc := newTestUsecase(t, defaultFactory(provider), nil)
	emitted := 0
	err := uc.Stream(context.Background(), demoRequest(), func(StreamEvent) error {
		emitted++
		return nil
	})
	ge := requireGatewayErrorCode(t, err, v1.ErrorReason_UPSTREAM_STREAM_INCOMPLETE)
	if ge.HTTPStatus != 502 || !ge.Retryable {
		t.Errorf("status/retryable = %d/%v", ge.HTTPStatus, ge.Retryable)
	}
	if emitted != 0 {
		t.Errorf("emitted = %d, want 0", emitted)
	}
	if _, streams := provider.counts(); streams != 3 {
		t.Errorf("stream calls = %d, want 3", streams)
	}
	trace := uc.ListTraces()[0]
	if trace.ErrorCode != "upstream_stream_incomplete" || trace.Attempts != 3 || trace.InputTokens != 7 || !trace.UsageKnown {
		t.Errorf("trace = %+v, want attempts=3 and partial 7 tokens known", trace)
	}
}

func TestStreamSchemaPreflightRejectsBeforeProvider(t *testing.T) {
	provider := &fakeProvider{}
	uc := newTestUsecase(t, defaultFactory(provider), nil)
	req := demoRequest()
	req.ResponseSchema = demoPersonSchema()
	emitted := 0
	err := uc.Stream(context.Background(), req, func(StreamEvent) error {
		emitted++
		return nil
	})
	ge := requireGatewayErrorCode(t, err, v1.ErrorReason_UNSUPPORTED_COMBINATION)
	if ge.HTTPStatus != 400 {
		t.Errorf("status = %d, want 400", ge.HTTPStatus)
	}
	if emitted != 0 {
		t.Errorf("emitted = %d, want 0", emitted)
	}
	if _, streams := provider.counts(); streams != 0 {
		t.Errorf("stream calls = %d, want 0", streams)
	}
	trace := uc.ListTraces()[0]
	if trace.ErrorCode != "unsupported_combination" || trace.Attempts != 0 || trace.UsageKnown {
		t.Errorf("trace = %+v", trace)
	}
}
