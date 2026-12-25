package data

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"llm_gateway/internal/biz"

	"github.com/joho/godotenv"
)

// TestLiveProviders calls the real DeepSeek endpoints through both protocol
// adapters. It is opt-in because it spends tokens and needs network access:
//
//	LLM_LIVE_TEST=1 go test ./internal/data -run TestLiveProviders -v
func TestLiveProviders(t *testing.T) {
	if os.Getenv("LLM_LIVE_TEST") != "1" {
		t.Skip("set LLM_LIVE_TEST=1 to run against the real DeepSeek API")
	}
	// Local runs rely on .env; real environment variables win.
	_ = godotenv.Load("../../.env")

	baseURL := os.Getenv("LLM_BASE_URL")
	if baseURL == "" {
		baseURL = "https://api.deepseek.com"
	}
	d, cleanup, err := NewData(nil)
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	defer cleanup()
	factory := NewProviderFactory(d)

	models := []*biz.ModelConfig{
		{
			Name:          "deepseek-v4-pro",
			ProviderModel: "deepseek-v4-pro",
			Protocol:      biz.ProtocolOpenAIResponses,
			BaseURL:       baseURL,
			APIKeyEnv:     "DEEPSEEK_API_KEY",
		},
		{
			Name:          "deepseek-v4-flash",
			ProviderModel: "deepseek-flash",
			Protocol:      biz.ProtocolAnthropicMessages,
			BaseURL:       baseURL,
			APIKeyEnv:     "DEEPSEEK_API_KEY",
		},
	}
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"name": map[string]any{"type": "string"},
			"age":  map[string]any{"type": "integer"},
		},
		"required":             []string{"name", "age"},
		"additionalProperties": false,
	}

	for _, cfg := range models {
		provider, err := factory.ForProtocol(cfg.Protocol)
		if err != nil {
			t.Fatalf("ForProtocol(%s) error = %v", cfg.Protocol, err)
		}

		t.Run(cfg.Name+"/complete", func(t *testing.T) {
			completion, err := provider.Complete(context.Background(), &biz.CompletionRequest{
				Config:   cfg,
				Messages: []biz.PromptMessage{{Role: "user", Content: "只说：你好"}},
				Timeout:  60 * time.Second,
			})
			if err != nil {
				t.Fatalf("Complete() error = %v", err)
			}
			if strings.TrimSpace(completion.Content) == "" {
				t.Error("Complete() returned empty content")
			}
			if completion.Usage.InputTokens <= 0 || completion.Usage.OutputTokens <= 0 {
				t.Errorf("usage = %+v, want positive token counts", completion.Usage)
			}
			t.Logf("content=%q usage=%+v", completion.Content, completion.Usage)
		})

		t.Run(cfg.Name+"/structured", func(t *testing.T) {
			completion, err := provider.Complete(context.Background(), &biz.CompletionRequest{
				Config:         cfg,
				Messages:       []biz.PromptMessage{{Role: "user", Content: "返回JSON：名字小明，年龄18"}},
				ResponseSchema: schema,
				Timeout:        60 * time.Second,
			})
			if err != nil {
				t.Fatalf("Complete(structured) error = %v", err)
			}
			var parsed map[string]any
			if err := json.Unmarshal([]byte(completion.Content), &parsed); err != nil {
				t.Fatalf("structured content is not valid JSON: %q (%v)", completion.Content, err)
			}
			if parsed["name"] != "小明" || parsed["age"] != float64(18) {
				t.Fatalf("parsed = %v, want name=小明 age=18 (raw=%q)", parsed, completion.Content)
			}
			t.Logf("parsed=%v usage=%+v", parsed, completion.Usage)
		})

		t.Run(cfg.Name+"/stream", func(t *testing.T) {
			var deltas []string
			result, err := provider.Stream(context.Background(), &biz.CompletionRequest{
				Config:   cfg,
				Messages: []biz.PromptMessage{{Role: "user", Content: "只说：你好世界"}},
				Timeout:  60 * time.Second,
			}, func(delta string) error {
				deltas = append(deltas, delta)
				return nil
			})
			if err != nil {
				t.Fatalf("Stream() error = %v", err)
			}
			if len(deltas) == 0 || strings.Join(deltas, "") == "" {
				t.Error("Stream() returned no deltas")
			}
			if result.Usage.InputTokens <= 0 || result.Usage.OutputTokens <= 0 {
				t.Errorf("usage = %+v, want positive token counts", result.Usage)
			}
			if result.FirstTokenLatencyMs == nil || *result.FirstTokenLatencyMs < 0 {
				t.Errorf("first token latency = %v", result.FirstTokenLatencyMs)
			}
			t.Logf("deltas=%d content=%q usage=%+v ttft=%dms", len(deltas), strings.Join(deltas, ""), result.Usage, *result.FirstTokenLatencyMs)
		})
	}
}
