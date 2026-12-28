package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v1 "llm_gateway/api/gateway/v1"
	"llm_gateway/internal/biz"
)

const testKeyEnv = "TEST_LLM_KEY"

func testModel(serverURL string, protocol biz.Protocol) *biz.ModelConfig {
	return &biz.ModelConfig{
		Name:          "test-model",
		ProviderModel: "provider-model",
		Protocol:      protocol,
		BaseURL:       serverURL,
		APIKeyEnv:     testKeyEnv,
	}
}

func requireGatewayError(t *testing.T, err error, reason v1.ErrorReason, status int, retryable bool) *biz.GatewayError {
	t.Helper()
	var gatewayErr *biz.GatewayError
	if !errors.As(err, &gatewayErr) {
		t.Fatalf("error = %v (%T), want *biz.GatewayError", err, err)
	}
	if gatewayErr.Reason != reason {
		t.Errorf("reason = %s, want %s", gatewayErr.Reason, reason)
	}
	if gatewayErr.HTTPStatus != status {
		t.Errorf("HTTP status = %d, want %d", gatewayErr.HTTPStatus, status)
	}
	if gatewayErr.Retryable != retryable {
		t.Errorf("retryable = %v, want %v", gatewayErr.Retryable, retryable)
	}
	return gatewayErr
}

func decodeBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read request body: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("decode request body: %v", err)
	}
	return payload
}

func TestOpenAIResponsesComplete(t *testing.T) {
	t.Setenv(testKeyEnv, "test-key")
	var gotPath, gotAuth string
	var gotPayload map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotPayload = decodeBody(t, r)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{
			"output": [
				{"type": "reasoning", "summary": []},
				{"type": "message", "content": [
					{"type": "reasoning_text", "text": "internal"},
					{"type": "output_text", "text": "你好"},
					{"type": "output_text", "text": "世界"}
				]}
			],
			"usage": {"input_tokens": 12, "output_tokens": 5}
		}`)
	}))
	defer server.Close()

	schema := map[string]any{"type": "object", "properties": map[string]any{"name": map[string]any{"type": "string"}}}
	adapter := NewOpenAIResponsesAdapter(server.Client())
	completion, err := adapter.Complete(context.Background(), &biz.CompletionRequest{
		Config:         testModel(server.URL, biz.ProtocolOpenAIResponses),
		Messages:       []biz.PromptMessage{{Role: "system", Content: "sys"}, {Role: "user", Content: "hi"}},
		ResponseSchema: schema,
		Timeout:        time.Second,
	})
	if err != nil {
		t.Fatalf("Complete() error = %v", err)
	}
	if adapter.Protocol() != biz.ProtocolOpenAIResponses {
		t.Errorf("Protocol() = %s", adapter.Protocol())
	}
	if gotPath != "/responses" {
		t.Errorf("path = %s, want /responses", gotPath)
	}
	if gotAuth != "Bearer test-key" {
		t.Errorf("Authorization = %q", gotAuth)
	}
	if gotPayload["model"] != "provider-model" {
		t.Errorf("model = %v", gotPayload["model"])
	}
	input, _ := gotPayload["input"].([]any)
	if len(input) != 2 {
		t.Fatalf("input length = %d, want 2", len(input))
	}
	first, _ := input[0].(map[string]any)
	if first["role"] != "system" || first["content"] != "sys" {
		t.Errorf("input[0] = %v", first)
	}
	text, _ := gotPayload["text"].(map[string]any)
	format, _ := text["format"].(map[string]any)
	if format["type"] != "json_schema" || format["name"] != "agent_response" || format["strict"] != true {
		t.Errorf("text.format = %v", format)
	}
	if _, ok := format["schema"].(map[string]any); !ok {
		t.Errorf("text.format.schema missing: %v", format["schema"])
	}
	instructions, _ := gotPayload["instructions"].(string)
	if !strings.Contains(instructions, "JSON Schema") {
		t.Errorf("instructions does not contain schema constraint: %q", instructions)
	}
	if completion.Content != "你好世界" {
		t.Errorf("content = %q, want 你好世界", completion.Content)
	}
	if completion.Usage.InputTokens != 12 || completion.Usage.OutputTokens != 5 {
		t.Errorf("usage = %+v", completion.Usage)
	}
}

func TestAnthropicMessagesComplete(t *testing.T) {
	t.Setenv(testKeyEnv, "test-key")
	var gotPath, gotKey, gotVersion string
	var gotPayload map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotKey = r.Header.Get("x-api-key")
		gotVersion = r.Header.Get("anthropic-version")
		gotPayload = decodeBody(t, r)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{
			"content": [
				{"type": "thinking", "thinking": "internal"},
				{"type": "text", "text": "你好"},
				{"type": "text", "text": "世界"}
			],
			"usage": {"input_tokens": 20, "output_tokens": 7}
		}`)
	}))
	defer server.Close()

	schema := map[string]any{"type": "object", "properties": map[string]any{"name": map[string]any{"type": "string"}}}
	adapter := NewAnthropicMessagesAdapter(server.Client())
	completion, err := adapter.Complete(context.Background(), &biz.CompletionRequest{
		Config: testModel(server.URL, biz.ProtocolAnthropicMessages),
		Messages: []biz.PromptMessage{
			{Role: "system", Content: "sys1"},
			{Role: "system", Content: "sys2"},
			{Role: "user", Content: "hi"},
		},
		ResponseSchema: schema,
		Timeout:        time.Second,
	})
	if err != nil {
		t.Fatalf("Complete() error = %v", err)
	}
	if gotPath != "/anthropic/v1/messages" {
		t.Errorf("path = %s", gotPath)
	}
	if gotKey != "test-key" || gotVersion != "2023-06-01" {
		t.Errorf("headers x-api-key=%q anthropic-version=%q", gotKey, gotVersion)
	}
	if gotPayload["model"] != "provider-model" {
		t.Errorf("model = %v", gotPayload["model"])
	}
	if gotPayload["max_tokens"] != float64(4096) {
		t.Errorf("max_tokens = %v, want 4096", gotPayload["max_tokens"])
	}
	system, _ := gotPayload["system"].(string)
	if !strings.HasPrefix(system, "sys1\nsys2\n") || !strings.Contains(system, "JSON Schema") {
		t.Errorf("system = %q", system)
	}
	outputFormat, _ := gotPayload["output_format"].(map[string]any)
	if outputFormat["type"] != "json_schema" {
		t.Errorf("output_format = %v", outputFormat)
	}
	messages, _ := gotPayload["messages"].([]any)
	if len(messages) != 1 {
		t.Fatalf("messages length = %d, want 1 (system moved to top level)", len(messages))
	}
	msg, _ := messages[0].(map[string]any)
	if msg["role"] != "user" || msg["content"] != "hi" {
		t.Errorf("messages[0] = %v", msg)
	}
	if completion.Content != "你好世界" {
		t.Errorf("content = %q", completion.Content)
	}
	if completion.Usage.InputTokens != 20 || completion.Usage.OutputTokens != 7 {
		t.Errorf("usage = %+v", completion.Usage)
	}
}

func TestAdaptersNormalizeHTTPStatusErrors(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		body       string
		wantReason v1.ErrorReason
		wantStatus int
		wantRetry  bool
		wantMsg    string
	}{
		{"429", 429, `{"error":{"message":"slow down"}}`, v1.ErrorReason_UPSTREAM_RATE_LIMITED, 429, true, "slow down"},
		{"500", 500, `{"error":{"message":"boom"}}`, v1.ErrorReason_UPSTREAM_SERVER_ERROR, 502, true, "boom"},
		{"503", 503, `{"message":"overloaded"}`, v1.ErrorReason_UPSTREAM_SERVER_ERROR, 502, true, "overloaded"},
		{"401", 401, `{"error":{"message":"bad key"}}`, v1.ErrorReason_UPSTREAM_BAD_REQUEST, 401, false, "bad key"},
		{"400", 400, `raw text failure`, v1.ErrorReason_UPSTREAM_BAD_REQUEST, 400, false, "raw text failure"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(testKeyEnv, "test-key")
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()

			for _, adapter := range []biz.LLMProvider{
				NewOpenAIResponsesAdapter(server.Client()),
				NewAnthropicMessagesAdapter(server.Client()),
			} {
				_, err := adapter.Complete(context.Background(), &biz.CompletionRequest{
					Config:   testModel(server.URL, adapter.Protocol()),
					Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
					Timeout:  time.Second,
				})
				gatewayErr := requireGatewayError(t, err, tc.wantReason, tc.wantStatus, tc.wantRetry)
				if !strings.Contains(gatewayErr.Message, tc.wantMsg) {
					t.Errorf("%s message = %q, want contains %q", adapter.Protocol(), gatewayErr.Message, tc.wantMsg)
				}
			}
		})
	}
}

func TestOpenAIResponsesStream(t *testing.T) {
	t.Setenv(testKeyEnv, "test-key")
	var gotPayload map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPayload = decodeBody(t, r)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		events := []string{
			`{"type":"response.created"}`,
			`{"type":"response.reasoning_text.delta","delta":"思考"}`,
			`{"type":"response.output_text.delta","delta":"你好"}`,
			`{"type":"response.output_text.delta","delta":"世界"}`,
			`{"type":"response.completed","response":{"usage":{"input_tokens":9,"output_tokens":3,"input_tokens_details":{"cached_tokens":4},"output_tokens_details":{"reasoning_tokens":2}}}}`,
		}
		for _, event := range events {
			fmt.Fprintf(w, "event: message\ndata: %s\n\n", event)
			flusher.Flush()
		}
	}))
	defer server.Close()

	var deltas []string
	adapter := NewOpenAIResponsesAdapter(server.Client())
	result, err := adapter.Stream(context.Background(), &biz.CompletionRequest{
		Config:   testModel(server.URL, biz.ProtocolOpenAIResponses),
		Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
		Timeout:  time.Second,
	}, func(delta string) error {
		deltas = append(deltas, delta)
		return nil
	})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	if gotPayload["stream"] != true {
		t.Errorf("stream = %v, want true", gotPayload["stream"])
	}
	if strings.Join(deltas, "") != "你好世界" {
		t.Errorf("deltas = %v", deltas)
	}
	if result.Usage.InputTokens != 9 || result.Usage.OutputTokens != 3 {
		t.Errorf("usage = %+v", result.Usage)
	}
	if result.Usage.CachedTokens != 4 || result.Usage.ReasoningTokens != 2 || !result.Usage.Known() {
		t.Errorf("usage details = %+v, want cached=4 reasoning=2 known", result.Usage)
	}
	if result.FirstTokenLatencyMs == nil || *result.FirstTokenLatencyMs < 0 {
		t.Errorf("first token latency = %v", result.FirstTokenLatencyMs)
	}
}

func TestAnthropicMessagesStream(t *testing.T) {
	t.Setenv(testKeyEnv, "test-key")
	var gotPayload map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPayload = decodeBody(t, r)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		events := []string{
			`{"type":"message_start","message":{"usage":{"input_tokens":11,"cache_read_input_tokens":3,"cache_creation_input_tokens":2}}}`,
			`{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"想"}}`,
			`{"type":"content_block_delta","delta":{"type":"text_delta","text":"你好"}}`,
			`{"type":"content_block_delta","delta":{"type":"text_delta","text":"世界"}}`,
			`{"type":"message_delta","usage":{"output_tokens":4}}`,
			`{"type":"message_stop"}`,
		}
		for _, event := range events {
			fmt.Fprintf(w, "data: %s\n\n", event)
			flusher.Flush()
		}
	}))
	defer server.Close()

	var deltas []string
	adapter := NewAnthropicMessagesAdapter(server.Client())
	result, err := adapter.Stream(context.Background(), &biz.CompletionRequest{
		Config:   testModel(server.URL, biz.ProtocolAnthropicMessages),
		Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
		Timeout:  time.Second,
	}, func(delta string) error {
		deltas = append(deltas, delta)
		return nil
	})
	if err != nil {
		t.Fatalf("Stream() error = %v", err)
	}
	if gotPayload["stream"] != true {
		t.Errorf("stream = %v, want true", gotPayload["stream"])
	}
	if strings.Join(deltas, "") != "你好世界" {
		t.Errorf("deltas = %v", deltas)
	}
	if result.Usage.InputTokens != 11 || result.Usage.OutputTokens != 4 {
		t.Errorf("usage = %+v", result.Usage)
	}
	if result.Usage.CachedTokens != 3 || result.Usage.CacheCreationTokens != 2 || !result.Usage.Known() {
		t.Errorf("usage details = %+v, want cached=3 cache_creation=2 known", result.Usage)
	}
	if result.FirstTokenLatencyMs == nil || *result.FirstTokenLatencyMs < 0 {
		t.Errorf("first token latency = %v", result.FirstTokenLatencyMs)
	}
}

func TestAdaptersStreamFailedEvents(t *testing.T) {
	cases := []struct {
		name     string
		protocol biz.Protocol
		path     string
		events   string
		adapter  func(*http.Client) biz.LLMProvider
	}{
		{
			name:     "openai response.failed",
			protocol: biz.ProtocolOpenAIResponses,
			path:     "/responses",
			events:   `{"type":"response.output_text.delta","delta":"partial"}` + "\n\n" + `{"type":"response.failed","response":{"error":{"message":"overloaded"}}}`,
			adapter:  NewOpenAIResponsesAdapter,
		},
		{
			name:     "anthropic error event",
			protocol: biz.ProtocolAnthropicMessages,
			path:     "/anthropic/v1/messages",
			events:   `{"type":"content_block_delta","delta":{"type":"text_delta","text":"partial"}}` + "\n\n" + `{"type":"error","error":{"message":"overloaded"}}`,
			adapter:  NewAnthropicMessagesAdapter,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(testKeyEnv, "test-key")
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != tc.path {
					t.Errorf("path = %s, want %s", r.URL.Path, tc.path)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				for _, event := range strings.Split(tc.events, "\n\n") {
					fmt.Fprintf(w, "data: %s\n\n", event)
				}
			}))
			defer server.Close()

			adapter := tc.adapter(server.Client())
			_, err := adapter.Stream(context.Background(), &biz.CompletionRequest{
				Config:   testModel(server.URL, tc.protocol),
				Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
				Timeout:  time.Second,
			}, func(string) error { return nil })
			gatewayErr := requireGatewayError(t, err, v1.ErrorReason_UPSTREAM_STREAM_FAILED, 502, true)
			if !strings.Contains(gatewayErr.Message, "overloaded") {
				t.Errorf("message = %q, want contains overloaded", gatewayErr.Message)
			}
		})
	}
}

func TestAdaptersStreamOnDeltaErrorStopsStream(t *testing.T) {
	t.Setenv(testKeyEnv, "test-key")
	stopErr := errors.New("client gone")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		fmt.Fprint(w, `data: {"type":"response.output_text.delta","delta":"first"}`+"\n\n")
		flusher.Flush()
		fmt.Fprint(w, `data: {"type":"response.output_text.delta","delta":"second"}`+"\n\n")
		flusher.Flush()
	}))
	defer server.Close()

	calls := 0
	adapter := NewOpenAIResponsesAdapter(server.Client())
	_, err := adapter.Stream(context.Background(), &biz.CompletionRequest{
		Config:   testModel(server.URL, biz.ProtocolOpenAIResponses),
		Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
		Timeout:  time.Second,
	}, func(string) error {
		calls++
		return stopErr
	})
	if !errors.Is(err, stopErr) {
		t.Fatalf("error = %v, want %v", err, stopErr)
	}
	if calls != 1 {
		t.Errorf("onDelta calls = %d, want 1", calls)
	}
}

func TestAdaptersTimeout(t *testing.T) {
	t.Setenv(testKeyEnv, "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		fmt.Fprint(w, `{}`)
	}))
	defer server.Close()

	for _, adapter := range []biz.LLMProvider{
		NewOpenAIResponsesAdapter(server.Client()),
		NewAnthropicMessagesAdapter(server.Client()),
	} {
		_, err := adapter.Complete(context.Background(), &biz.CompletionRequest{
			Config:   testModel(server.URL, adapter.Protocol()),
			Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
			Timeout:  20 * time.Millisecond,
		})
		requireGatewayError(t, err, v1.ErrorReason_UPSTREAM_TIMEOUT, 504, true)
	}
}

func TestAdaptersMissingAPIKey(t *testing.T) {
	t.Setenv(testKeyEnv, "")
	for _, adapter := range []biz.LLMProvider{
		NewOpenAIResponsesAdapter(http.DefaultClient),
		NewAnthropicMessagesAdapter(http.DefaultClient),
	} {
		_, err := adapter.Complete(context.Background(), &biz.CompletionRequest{
			Config:   testModel("http://127.0.0.1:1", adapter.Protocol()),
			Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
			Timeout:  time.Second,
		})
		requireGatewayError(t, err, v1.ErrorReason_GATEWAY_MISCONFIGURED, 503, false)
	}
}

func TestAdaptersMalformedSuccessBody(t *testing.T) {
	t.Setenv(testKeyEnv, "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `<html>not json</html>`)
	}))
	defer server.Close()

	for _, adapter := range []biz.LLMProvider{
		NewOpenAIResponsesAdapter(server.Client()),
		NewAnthropicMessagesAdapter(server.Client()),
	} {
		_, err := adapter.Complete(context.Background(), &biz.CompletionRequest{
			Config:   testModel(server.URL, adapter.Protocol()),
			Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
			Timeout:  time.Second,
		})
		requireGatewayError(t, err, v1.ErrorReason_UPSTREAM_SERVER_ERROR, 502, true)
	}
}

func TestProviderFactoryRoutesByProtocol(t *testing.T) {
	factory := NewProviderFactory(&Data{httpClient: http.DefaultClient})

	openai, err := factory.ForProtocol(biz.ProtocolOpenAIResponses)
	if err != nil {
		t.Fatalf("ForProtocol(openai_responses) error = %v", err)
	}
	if openai.Protocol() != biz.ProtocolOpenAIResponses {
		t.Errorf("protocol = %s", openai.Protocol())
	}
	anthropic, err := factory.ForProtocol(biz.ProtocolAnthropicMessages)
	if err != nil {
		t.Fatalf("ForProtocol(anthropic_messages) error = %v", err)
	}
	if anthropic.Protocol() != biz.ProtocolAnthropicMessages {
		t.Errorf("protocol = %s", anthropic.Protocol())
	}
	// Underscore in a protocol string would be rejected by the map lookup, but
	// the type is only a string, so an unknown value must fail cleanly.
	_, err = factory.ForProtocol("grpc_unknown")
	requireGatewayError(t, err, v1.ErrorReason_ADAPTER_NOT_REGISTERED, 503, false)
}

// streamWithEvents serves the given SSE payloads from a fake upstream and runs
// adapter.Stream against it, returning the collected deltas and result.
func streamWithEvents(
	t *testing.T,
	adapter biz.LLMProvider,
	baseURL string,
	events []string,
) ([]string, *biz.StreamResult, error) {
	t.Helper()
	var deltas []string
	result, err := adapter.Stream(context.Background(), &biz.CompletionRequest{
		Config:   testModel(baseURL, adapter.Protocol()),
		Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
		Timeout:  time.Second,
	}, func(delta string) error {
		deltas = append(deltas, delta)
		return nil
	})
	return deltas, result, err
}

// TestAdaptersStreamRequireSuccessTerminal covers the review requirement that
// EOF without the protocol's success terminal, or an explicit incomplete event,
// is an upstream_stream_incomplete failure rather than a silent success, while
// keeping any usage observed before the failure.
func TestAdaptersStreamRequireSuccessTerminal(t *testing.T) {
	t.Setenv(testKeyEnv, "test-key")

	t.Run("openai EOF without response.completed", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, `data: {"type":"response.output_text.delta","delta":"partial"}`+"\n\n")
		}))
		defer server.Close()

		deltas, result, err := streamWithEvents(t, NewOpenAIResponsesAdapter(server.Client()), server.URL, nil)
		requireGatewayError(t, err, v1.ErrorReason_UPSTREAM_STREAM_INCOMPLETE, 502, true)
		if strings.Join(deltas, "") != "partial" {
			t.Errorf("deltas = %v", deltas)
		}
		if result == nil {
			t.Fatal("result = nil, want non-nil with observed usage")
		}
		if result.Usage.Known() || result.FirstTokenLatencyMs == nil {
			t.Errorf("result = %+v, want unknown usage and recorded ttft", result)
		}
	})

	t.Run("openai response.incomplete", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, `data: {"type":"response.output_text.delta","delta":"cut"}`+"\n\n")
			fmt.Fprint(w, `data: {"type":"response.incomplete","response":{"incomplete_details":{"reason":"max_output_tokens"}}}`+"\n\n")
		}))
		defer server.Close()

		_, result, err := streamWithEvents(t, NewOpenAIResponsesAdapter(server.Client()), server.URL, nil)
		gatewayErr := requireGatewayError(t, err, v1.ErrorReason_UPSTREAM_STREAM_INCOMPLETE, 502, true)
		if !strings.Contains(gatewayErr.Message, "max_output_tokens") {
			t.Errorf("message = %q, want incomplete reason", gatewayErr.Message)
		}
		if result == nil || result.Usage.Known() {
			t.Errorf("result = %+v, want unknown usage", result)
		}
	})

	t.Run("anthropic EOF without message_stop keeps partial usage", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, `data: {"type":"message_start","message":{"usage":{"input_tokens":11,"cache_read_input_tokens":3}}}`+"\n\n")
			fmt.Fprint(w, `data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"partial"}}`+"\n\n")
		}))
		defer server.Close()

		_, result, err := streamWithEvents(t, NewAnthropicMessagesAdapter(server.Client()), server.URL, nil)
		requireGatewayError(t, err, v1.ErrorReason_UPSTREAM_STREAM_INCOMPLETE, 502, true)
		if result == nil {
			t.Fatal("result = nil, want non-nil with observed usage")
		}
		if result.Usage.InputTokens != 11 || result.Usage.CachedTokens != 3 || !result.Usage.Known() {
			t.Errorf("result usage = %+v, want partial 11 input / 3 cached known", result.Usage)
		}
	})

	t.Run("anthropic error event keeps partial usage", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, `data: {"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n")
			fmt.Fprint(w, `data: {"type":"error","error":{"message":"overloaded"}}`+"\n\n")
		}))
		defer server.Close()

		_, result, err := streamWithEvents(t, NewAnthropicMessagesAdapter(server.Client()), server.URL, nil)
		requireGatewayError(t, err, v1.ErrorReason_UPSTREAM_STREAM_FAILED, 502, true)
		if result == nil || result.Usage.InputTokens != 5 || result.Usage.OutputTokens != 1 || !result.Usage.Known() {
			t.Errorf("result = %+v, want partial 5/1 usage known", result)
		}
	})
}

// TestAdaptersCompleteUsageDetails covers cached/reasoning/cache_creation on
// non-streaming completions and the usage_known=false marker when the upstream
// omits usage entirely.
func TestAdaptersCompleteUsageDetails(t *testing.T) {
	t.Setenv(testKeyEnv, "test-key")

	t.Run("openai detailed usage", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{
				"output": [{"type": "message", "content": [{"type": "output_text", "text": "ok"}]}],
				"usage": {"input_tokens": 12, "output_tokens": 5, "input_tokens_details": {"cached_tokens": 4}, "output_tokens_details": {"reasoning_tokens": 2}}
			}`)
		}))
		defer server.Close()
		completion, err := NewOpenAIResponsesAdapter(server.Client()).Complete(context.Background(), &biz.CompletionRequest{
			Config:   testModel(server.URL, biz.ProtocolOpenAIResponses),
			Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
			Timeout:  time.Second,
		})
		if err != nil {
			t.Fatalf("Complete() error = %v", err)
		}
		if completion.Usage.CachedTokens != 4 || completion.Usage.ReasoningTokens != 2 || !completion.Usage.Known() {
			t.Errorf("usage = %+v", completion.Usage)
		}
	})

	t.Run("anthropic detailed usage", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{
				"content": [{"type": "text", "text": "ok"}],
				"usage": {"input_tokens": 20, "output_tokens": 7, "cache_read_input_tokens": 6, "cache_creation_input_tokens": 2}
			}`)
		}))
		defer server.Close()
		completion, err := NewAnthropicMessagesAdapter(server.Client()).Complete(context.Background(), &biz.CompletionRequest{
			Config:   testModel(server.URL, biz.ProtocolAnthropicMessages),
			Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
			Timeout:  time.Second,
		})
		if err != nil {
			t.Fatalf("Complete() error = %v", err)
		}
		if completion.Usage.InputTokens != 20 || completion.Usage.OutputTokens != 7 ||
			completion.Usage.CachedTokens != 6 || completion.Usage.CacheCreationTokens != 2 || !completion.Usage.Known() {
			t.Errorf("usage = %+v", completion.Usage)
		}
	})

	t.Run("missing usage marks usage_known false", func(t *testing.T) {
		cases := []struct {
			body    string
			adapter func(*http.Client) biz.LLMProvider
		}{
			{
				body:    `{"output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}]}`,
				adapter: NewOpenAIResponsesAdapter,
			},
			{
				body:    `{"content":[{"type":"text","text":"ok"}]}`,
				adapter: NewAnthropicMessagesAdapter,
			},
		}
		for _, tc := range cases {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, tc.body)
			}))
			adapter := tc.adapter(server.Client())
			completion, err := adapter.Complete(context.Background(), &biz.CompletionRequest{
				Config:   testModel(server.URL, adapter.Protocol()),
				Messages: []biz.PromptMessage{{Role: "user", Content: "hi"}},
				Timeout:  time.Second,
			})
			server.Close()
			if err != nil {
				t.Fatalf("%s Complete() error = %v", adapter.Protocol(), err)
			}
			if completion.Usage.Known() || completion.Usage.InputTokens != 0 || completion.Usage.OutputTokens != 0 {
				t.Errorf("%s usage = %+v, want usage_known=false", adapter.Protocol(), completion.Usage)
			}
		}
	})
}
