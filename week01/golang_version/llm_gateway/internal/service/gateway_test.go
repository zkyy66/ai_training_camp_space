package service

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	v1 "llm_gateway/api/gateway/v1"
	"llm_gateway/internal/biz"
	"llm_gateway/internal/conf"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
)

type stubProvider struct {
	protocol   biz.Protocol
	fn         func(ctx context.Context, req *biz.CompletionRequest) (*biz.Completion, error)
	streamFn   func(ctx context.Context, req *biz.CompletionRequest, onDelta func(string) error) (*biz.StreamResult, error)
	lastReq    *biz.CompletionRequest
	streamUsed bool
}

func (p *stubProvider) Protocol() biz.Protocol { return p.protocol }

func (p *stubProvider) Complete(ctx context.Context, req *biz.CompletionRequest) (*biz.Completion, error) {
	p.lastReq = req
	if p.fn != nil {
		return p.fn(ctx, req)
	}
	return &biz.Completion{Content: "ok", Usage: biz.Usage{InputTokens: 10, OutputTokens: 5}}, nil
}

func (p *stubProvider) Stream(ctx context.Context, req *biz.CompletionRequest, onDelta func(string) error) (*biz.StreamResult, error) {
	p.streamUsed = true
	if p.streamFn != nil {
		return p.streamFn(ctx, req, onDelta)
	}
	return nil, errors.New("not implemented")
}

type stubFactory struct {
	provider biz.LLMProvider
}

func (f *stubFactory) ForProtocol(protocol biz.Protocol) (biz.LLMProvider, error) {
	if f.provider != nil && f.provider.Protocol() == protocol {
		return f.provider, nil
	}
	return nil, biz.AdapterNotRegistered(protocol)
}

func newTestGateway(t *testing.T, provider biz.LLMProvider) *GatewayService {
	t.Helper()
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
	uc, err := biz.NewLLMUsecase(cfg, &stubFactory{provider: provider}, nil)
	if err != nil {
		t.Fatalf("NewLLMUsecase() error = %v", err)
	}
	return NewGatewayService(uc)
}

func mustStruct(t *testing.T, value map[string]any) *structpb.Struct {
	t.Helper()
	st, err := structpb.NewStruct(value)
	if err != nil {
		t.Fatalf("structpb.NewStruct() error = %v", err)
	}
	return st
}

func validRequest() *v1.LLMRequest {
	return &v1.LLMRequest{
		Model:    "deepseek-v4-pro",
		Messages: []*v1.PromptMessage{{Role: "user", Content: "只说：你好"}},
	}
}

func requireCode(t *testing.T, err error, code string, status int) *biz.GatewayError {
	t.Helper()
	var gatewayErr *biz.GatewayError
	if !errors.As(err, &gatewayErr) {
		t.Fatalf("error = %v (%T), want *biz.GatewayError", err, err)
	}
	if gatewayErr.Code != code || gatewayErr.HTTPStatus != status {
		t.Fatalf("code/status = %s/%d (msg %s), want %s/%d", gatewayErr.Code, gatewayErr.HTTPStatus, gatewayErr.Message, code, status)
	}
	return gatewayErr
}

func TestDecodeLLMRequestValidation(t *testing.T) {
	personSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"name": map[string]any{"type": "string"},
		},
	}

	longContent := strings.Repeat("字", 10001)
	tooManyMessages := make([]*v1.PromptMessage, 101)
	for i := range tooManyMessages {
		tooManyMessages[i] = &v1.PromptMessage{Role: "user", Content: "hi"}
	}

	tests := []struct {
		name       string
		mutate     func(*v1.LLMRequest)
		wantCode   string
		wantStatus int
	}{
		{
			name:       "empty model",
			mutate:     func(r *v1.LLMRequest) { r.Model = "  " },
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
		{
			name:       "model too long",
			mutate:     func(r *v1.LLMRequest) { r.Model = strings.Repeat("m", 101) },
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
		{
			name:       "no messages",
			mutate:     func(r *v1.LLMRequest) { r.Messages = nil },
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
		{
			name:       "too many messages",
			mutate:     func(r *v1.LLMRequest) { r.Messages = tooManyMessages },
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
		{
			name:       "bad role",
			mutate:     func(r *v1.LLMRequest) { r.Messages[0].Role = "tool" },
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
		{
			name:       "empty content",
			mutate:     func(r *v1.LLMRequest) { r.Messages[0].Content = "" },
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
		{
			name:       "content too long",
			mutate:     func(r *v1.LLMRequest) { r.Messages[0].Content = longContent },
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
		{
			name:       "timeout zero",
			mutate:     func(r *v1.LLMRequest) { zero := 0.0; r.TimeoutSeconds = &zero },
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
		{
			name:       "timeout over max",
			mutate:     func(r *v1.LLMRequest) { over := 120.5; r.TimeoutSeconds = &over },
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
		{
			name: "conflicting aliases",
			mutate: func(r *v1.LLMRequest) {
				r.ResponseSchema = mustStruct(t, personSchema)
				r.ResponseFormat = mustStruct(t, map[string]any{"type": "string"})
			},
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
		{
			name:       "prompt name missing",
			mutate:     func(r *v1.LLMRequest) { r.Prompt = &v1.PromptSelection{Name: "", Version: "v1"} },
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
		{
			name:       "prompt version missing",
			mutate:     func(r *v1.LLMRequest) { r.Prompt = &v1.PromptSelection{Name: "knowledge_decision", Version: ""} },
			wantCode:   "invalid_request",
			wantStatus: 400,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := validRequest()
			tt.mutate(req)
			_, err := decodeLLMRequest(req)
			requireCode(t, err, tt.wantCode, tt.wantStatus)
		})
	}
}

func TestDecodeLLMRequestDefaultsAndConversions(t *testing.T) {
	req := validRequest()
	req.Messages = []*v1.PromptMessage{
		{Role: "system", Content: "s"},
		{Role: "user", Content: "u"},
		{Role: "assistant", Content: "a"},
	}
	req.Prompt = &v1.PromptSelection{
		Name:      "knowledge_decision",
		Version:   "v1",
		Variables: map[string]string{"product_name": "验收系统"},
	}
	got, err := decodeLLMRequest(req)
	if err != nil {
		t.Fatalf("decodeLLMRequest() error = %v", err)
	}
	if got.Timeout != 30*time.Second {
		t.Errorf("default timeout = %v, want 30s", got.Timeout)
	}
	if got.Model != "deepseek-v4-pro" || len(got.Messages) != 3 || got.Messages[2].Role != "assistant" {
		t.Errorf("decoded = %+v", got)
	}
	if got.Prompt == nil || got.Prompt.Name != "knowledge_decision" || got.Prompt.Variables["product_name"] != "验收系统" {
		t.Errorf("prompt = %+v", got.Prompt)
	}

	req = validRequest()
	custom := 1.5
	req.TimeoutSeconds = &custom
	got, err = decodeLLMRequest(req)
	if err != nil {
		t.Fatalf("decodeLLMRequest() error = %v", err)
	}
	if got.Timeout != 1500*time.Millisecond {
		t.Errorf("timeout = %v, want 1.5s", got.Timeout)
	}
}

func TestResponseFormatAlias(t *testing.T) {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"name": map[string]any{"type": "string"},
		},
		"required": []any{"name"},
	}

	t.Run("wrapper is unwrapped to the inner schema", func(t *testing.T) {
		req := validRequest()
		req.ResponseFormat = mustStruct(t, map[string]any{
			"type": "json_schema",
			"json_schema": map[string]any{
				"name":   "person",
				"strict": true,
				"schema": schema,
			},
		})
		got, err := decodeLLMRequest(req)
		if err != nil {
			t.Fatalf("decodeLLMRequest() error = %v", err)
		}
		if !reflect.DeepEqual(got.ResponseSchema, schema) {
			// structpb round-trips numbers as float64, and the map above has no numbers.
			t.Errorf("schema = %#v, want %#v", got.ResponseSchema, schema)
		}
	})

	t.Run("plain schema is accepted as-is", func(t *testing.T) {
		req := validRequest()
		req.ResponseFormat = mustStruct(t, schema)
		got, err := decodeLLMRequest(req)
		if err != nil {
			t.Fatalf("decodeLLMRequest() error = %v", err)
		}
		if !reflect.DeepEqual(got.ResponseSchema, schema) {
			t.Errorf("schema = %#v, want %#v", got.ResponseSchema, schema)
		}
	})

	t.Run("response_schema and response_format may agree", func(t *testing.T) {
		req := validRequest()
		req.ResponseSchema = mustStruct(t, schema)
		req.ResponseFormat = mustStruct(t, schema)
		got, err := decodeLLMRequest(req)
		if err != nil {
			t.Fatalf("decodeLLMRequest() error = %v", err)
		}
		if !reflect.DeepEqual(got.ResponseSchema, schema) {
			t.Errorf("schema = %#v, want %#v", got.ResponseSchema, schema)
		}
	})

	t.Run("response_schema and response_format may not disagree", func(t *testing.T) {
		req := validRequest()
		req.ResponseSchema = mustStruct(t, schema)
		req.ResponseFormat = mustStruct(t, map[string]any{"type": "string"})
		_, err := decodeLLMRequest(req)
		requireCode(t, err, "invalid_request", 400)
	})
}

func TestCreateLLMResponseRejectsStreamFlag(t *testing.T) {
	provider := &stubProvider{protocol: biz.ProtocolOpenAIResponses}
	gw := newTestGateway(t, provider)
	req := validRequest()
	req.Stream = true
	_, err := gw.CreateLLMResponse(context.Background(), req)
	requireCode(t, err, "invalid_request", 400)
	if provider.lastReq != nil {
		t.Error("provider must not be called for stream=true on /v1/llm")
	}
}

func TestCreateLLMResponseMapsResponse(t *testing.T) {
	provider := &stubProvider{
		protocol: biz.ProtocolOpenAIResponses,
		fn: func(context.Context, *biz.CompletionRequest) (*biz.Completion, error) {
			return &biz.Completion{
				Content: `{"name":"小明"}`,
				Usage:   biz.Usage{InputTokens: 12, OutputTokens: 6},
			}, nil
		},
	}
	gw := newTestGateway(t, provider)
	req := validRequest()
	req.ResponseFormat = mustStruct(t, map[string]any{
		"type": "json_schema",
		"json_schema": map[string]any{
			"schema": map[string]any{
				"type":       "object",
				"properties": map[string]any{"name": map[string]any{"type": "string"}},
				"required":   []any{"name"},
			},
		},
	})
	resp, err := gw.CreateLLMResponse(context.Background(), req)
	if err != nil {
		t.Fatalf("CreateLLMResponse() error = %v", err)
	}
	if resp.GetRequestId() == "" || resp.GetModel() != "deepseek-v4-pro" || resp.GetContent() != `{"name":"小明"}` {
		t.Errorf("resp = %+v", resp)
	}
	if resp.GetUsage().GetInputTokens() != 12 || resp.GetUsage().GetOutputTokens() != 6 {
		t.Errorf("usage = %+v", resp.GetUsage())
	}
	if resp.GetAttempts() != 1 {
		t.Errorf("attempts = %d, want 1", resp.GetAttempts())
	}
	if resp.GetParsed().GetStructValue() == nil || resp.GetParsed().GetStructValue().GetFields()["name"].GetStringValue() != "小明" {
		t.Errorf("parsed = %v", resp.GetParsed())
	}
	// The provider must receive the unwrapped schema, not the wrapper.
	if provider.lastReq.ResponseSchema == nil || provider.lastReq.ResponseSchema["type"] != "object" {
		t.Errorf("provider schema = %#v", provider.lastReq.ResponseSchema)
	}
}

func TestListPromptsAndTracesAndMetrics(t *testing.T) {
	provider := &stubProvider{protocol: biz.ProtocolOpenAIResponses}
	gw := newTestGateway(t, provider)

	prompts, err := gw.ListPrompts(context.Background(), &v1.ListPromptsRequest{})
	if err != nil {
		t.Fatalf("ListPrompts() error = %v", err)
	}
	if len(prompts.GetPrompts()) != 3 {
		t.Fatalf("prompts = %d, want 3", len(prompts.GetPrompts()))
	}
	first := prompts.GetPrompts()[0]
	if first.GetName() != "knowledge_decision" || first.GetVersion() != "v1" || len(first.GetVariables()) != 1 || first.GetVariables()[0] != "product_name" {
		t.Errorf("first prompt = %+v", first)
	}
	filtered, err := gw.ListPrompts(context.Background(), &v1.ListPromptsRequest{Name: stringPtr("knowledge_decision")})
	if err != nil {
		t.Fatalf("ListPrompts(name) error = %v", err)
	}
	if len(filtered.GetPrompts()) != 2 {
		t.Errorf("filtered prompts = %d, want 2", len(filtered.GetPrompts()))
	}

	if _, err := gw.CreateLLMResponse(context.Background(), validRequest()); err != nil {
		t.Fatalf("CreateLLMResponse() error = %v", err)
	}

	traces, err := gw.ListTraces(context.Background(), &v1.ListTracesRequest{})
	if err != nil {
		t.Fatalf("ListTraces() error = %v", err)
	}
	if len(traces.GetTraces()) != 1 {
		t.Fatalf("traces = %d, want 1", len(traces.GetTraces()))
	}
	trace := traces.GetTraces()[0]
	if trace.GetStatus() != "success" || trace.GetProtocol() != "openai_responses" || trace.GetInputTokens() != 10 || trace.GetAttempts() != 1 || trace.GetTimestamp() == nil {
		t.Errorf("trace = %+v", trace)
	}
	// 0 cost fields must be explicit, not omitted.
	if trace.GetCostUsd() != (10*1.0+5*4.0)/1_000_000 {
		t.Errorf("cost = %v", trace.GetCostUsd())
	}

	metrics, err := gw.GetMetrics(context.Background(), &v1.GetMetricsRequest{})
	if err != nil {
		t.Fatalf("GetMetrics() error = %v", err)
	}
	if metrics.GetTotals().GetCalls() != 1 || metrics.GetTotals().GetTotalTokens() != 15 {
		t.Errorf("totals = %+v", metrics.GetTotals())
	}
	if metrics.GetByModel()["deepseek-v4-pro"].GetCalls() != 1 {
		t.Errorf("by_model = %v", metrics.GetByModel())
	}
	if metrics.GetByProtocol()["openai_responses"].GetCalls() != 1 {
		t.Errorf("by_protocol = %v", metrics.GetByProtocol())
	}
	if metrics.GetByPrompt()["none"].GetCalls() != 1 {
		t.Errorf("by_prompt = %v", metrics.GetByPrompt())
	}
}

func stringPtr(s string) *string { return &s }

// TestStreamEventsRejectsSchemaPreflight: the stream+schema combination is
// rejected in the shared stream preflight (before any frame/provider call), so
// both the unified entry point and the /v1/llm/stream alias hit the same path.
func TestStreamEventsRejectsSchemaPreflight(t *testing.T) {
	provider := &stubProvider{protocol: biz.ProtocolOpenAIResponses}
	gw := newTestGateway(t, provider)

	for _, tc := range []struct {
		name  string
		apply func(*v1.LLMRequest)
	}{
		{
			name: "response_schema",
			apply: func(r *v1.LLMRequest) {
				r.Stream = true
				r.ResponseSchema = mustStruct(t, map[string]any{"type": "object"})
			},
		},
		{
			name: "response_format alias",
			apply: func(r *v1.LLMRequest) {
				r.Stream = true
				r.ResponseFormat = mustStruct(t, map[string]any{"type": "object"})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := validRequest()
			tc.apply(req)
			emitted := 0
			err := gw.StreamEvents(context.Background(), req, func(*v1.LLMEvent) error {
				emitted++
				return nil
			})
			requireCode(t, err, "unsupported_combination", 400)
			if emitted != 0 {
				t.Errorf("emitted = %d, want 0", emitted)
			}
			if provider.streamUsed {
				t.Error("provider.Stream must not be called when preflight rejects the request")
			}
		})
	}
}

func TestStreamEventsMapsUsageDimensions(t *testing.T) {
	ttft := int64(42)
	provider := &stubProvider{
		protocol: biz.ProtocolOpenAIResponses,
		streamFn: func(_ context.Context, _ *biz.CompletionRequest, onDelta func(string) error) (*biz.StreamResult, error) {
			if err := onDelta("hi"); err != nil {
				return nil, err
			}
			return &biz.StreamResult{
				Usage: biz.Usage{
					InputTokens:         12,
					OutputTokens:        6,
					CachedTokens:        3,
					ReasoningTokens:     2,
					CacheCreationTokens: 1,
				},
				FirstTokenLatencyMs: &ttft,
			}, nil
		},
	}
	gw := newTestGateway(t, provider)
	req := validRequest()
	req.Stream = true
	var events []*v1.LLMEvent
	err := gw.StreamEvents(context.Background(), req, func(event *v1.LLMEvent) error {
		events = append(events, event)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamEvents() error = %v", err)
	}
	completed := events[len(events)-1]
	if completed.GetType() != "response.completed" {
		t.Fatalf("completed event = %+v", completed)
	}
	usage := completed.GetUsage()
	if usage.GetInputTokens() != 12 || usage.GetOutputTokens() != 6 ||
		usage.GetCachedTokens() != 3 || usage.GetReasoningTokens() != 2 ||
		usage.GetCacheCreationTokens() != 1 || !usage.GetUsageKnown() {
		t.Errorf("usage = %+v", usage)
	}

	traces, err := gw.ListTraces(context.Background(), &v1.ListTracesRequest{})
	if err != nil {
		t.Fatalf("ListTraces() error = %v", err)
	}
	trace := traces.GetTraces()[0]
	if trace.GetCachedTokens() != 3 || trace.GetReasoningTokens() != 2 ||
		trace.GetCacheCreationTokens() != 1 || !trace.GetUsageKnown() {
		t.Errorf("trace = %+v", trace)
	}

	metrics, err := gw.GetMetrics(context.Background(), &v1.GetMetricsRequest{})
	if err != nil {
		t.Fatalf("GetMetrics() error = %v", err)
	}
	if metrics.GetTotals().GetCachedTokens() != 3 || metrics.GetTotals().GetUnknownUsageCalls() != 0 {
		t.Errorf("metrics totals = %+v", metrics.GetTotals())
	}
}

func TestStreamEventsMapsUnknownUsage(t *testing.T) {
	provider := &stubProvider{
		protocol: biz.ProtocolOpenAIResponses,
		streamFn: func(_ context.Context, _ *biz.CompletionRequest, onDelta func(string) error) (*biz.StreamResult, error) {
			if err := onDelta("hi"); err != nil {
				return nil, err
			}
			return &biz.StreamResult{Usage: biz.UnknownUsage()}, nil
		},
	}
	gw := newTestGateway(t, provider)
	req := validRequest()
	req.Stream = true
	var completed *v1.LLMEvent
	err := gw.StreamEvents(context.Background(), req, func(event *v1.LLMEvent) error {
		if event.GetType() == "response.completed" {
			completed = event
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamEvents() error = %v", err)
	}
	if completed == nil || completed.GetUsage().GetUsageKnown() {
		t.Errorf("completed usage = %+v, want usage_known=false", completed.GetUsage())
	}
	metrics, err := gw.GetMetrics(context.Background(), &v1.GetMetricsRequest{})
	if err != nil {
		t.Fatalf("GetMetrics() error = %v", err)
	}
	if metrics.GetTotals().GetUnknownUsageCalls() != 1 {
		t.Errorf("unknown_usage_calls = %d, want 1", metrics.GetTotals().GetUnknownUsageCalls())
	}
}
