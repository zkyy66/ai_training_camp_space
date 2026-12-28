package data

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"llm_gateway/internal/biz"
)

// anthropicDefaultMaxTokens is the required max_tokens value. The Messages API
// rejects requests without it; the gateway has no per-request override yet.
const anthropicDefaultMaxTokens = 4096

// AnthropicMessagesAdapter adapts the Anthropic Messages API:
//   - auth: x-api-key + anthropic-version: 2023-06-01
//   - input: `messages` with `system` as a top-level string, `max_tokens`
//     required
//   - structured output: `output_format = {"type":"json_schema","schema":...}`
//     plus a system-level schema constraint
//   - stream: `message_start` / `content_block_delta` (text_delta) /
//     `message_delta` / `message_stop` / `error`; `message_stop` is the only
//     success terminal
//   - usage: input_tokens and cache_* from message_start, output_tokens from
//     message_delta
//
// Both DeepSeek models emit thinking blocks by default, so only content blocks
// of type "text" are extracted.
type AnthropicMessagesAdapter struct {
	client *http.Client
}

// NewAnthropicMessagesAdapter builds the Anthropic Messages adapter on a shared
// HTTP client.
func NewAnthropicMessagesAdapter(client *http.Client) biz.LLMProvider {
	if client == nil {
		client = http.DefaultClient
	}
	return &AnthropicMessagesAdapter{client: client}
}

// Protocol implements biz.LLMProvider.
func (a *AnthropicMessagesAdapter) Protocol() biz.Protocol {
	return biz.ProtocolAnthropicMessages
}

func (a *AnthropicMessagesAdapter) endpoint(cfg *biz.ModelConfig) string {
	return endpointURL(cfg.BaseURL, "/anthropic/v1/messages")
}

func (a *AnthropicMessagesAdapter) headers(cfg *biz.ModelConfig) (map[string]string, error) {
	key, err := apiKey(cfg)
	if err != nil {
		return nil, err
	}
	return map[string]string{
		"x-api-key":         key,
		"anthropic-version": "2023-06-01",
		"Content-Type":      "application/json",
	}, nil
}

type anthropicMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type anthropicOutputFormat struct {
	Type   string         `json:"type"`
	Schema map[string]any `json:"schema"`
}

type anthropicPayload struct {
	Model        string                 `json:"model"`
	MaxTokens    int                    `json:"max_tokens"`
	System       string                 `json:"system,omitempty"`
	Messages     []anthropicMessage     `json:"messages"`
	OutputFormat *anthropicOutputFormat `json:"output_format,omitempty"`
	Stream       bool                   `json:"stream,omitempty"`
}

type anthropicUsage struct {
	InputTokens              *int64 `json:"input_tokens"`
	OutputTokens             *int64 `json:"output_tokens"`
	CacheReadInputTokens     *int64 `json:"cache_read_input_tokens"`
	CacheCreationInputTokens *int64 `json:"cache_creation_input_tokens"`
}

type anthropicContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type anthropicResponse struct {
	Content []anthropicContent `json:"content"`
	Usage   *anthropicUsage    `json:"usage"`
}

type anthropicStreamEvent struct {
	Type    string `json:"type"`
	Message struct {
		Usage *anthropicUsage `json:"usage"`
	} `json:"message"`
	Delta struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"delta"`
	Usage *anthropicUsage `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// splitSystem moves system messages to the top-level system string, which is
// where the Messages API expects them.
func splitSystem(messages []biz.PromptMessage) (string, []anthropicMessage) {
	var systemParts []string
	chat := make([]anthropicMessage, 0, len(messages))
	for _, message := range messages {
		if message.Role == "system" {
			systemParts = append(systemParts, message.Content)
			continue
		}
		chat = append(chat, anthropicMessage{Role: message.Role, Content: message.Content})
	}
	return strings.Join(systemParts, "\n"), chat
}

func (a *AnthropicMessagesAdapter) payload(
	cfg *biz.ModelConfig,
	messages []biz.PromptMessage,
	schema map[string]any,
	stream bool,
) anthropicPayload {
	systemText, chat := splitSystem(messages)
	payload := anthropicPayload{
		Model:     cfg.ProviderModel,
		MaxTokens: anthropicDefaultMaxTokens,
		System:    systemText,
		Messages:  chat,
		Stream:    stream,
	}
	if schema != nil {
		payload.OutputFormat = &anthropicOutputFormat{Type: "json_schema", Schema: schema}
		constraint := schemaConstraint(schema)
		if systemText != "" {
			payload.System = systemText + "\n" + constraint
		} else {
			payload.System = constraint
		}
	}
	return payload
}

func usageFromAnthropic(raw *anthropicUsage) biz.Usage {
	if raw == nil || raw.InputTokens == nil || raw.OutputTokens == nil {
		return biz.UnknownUsage()
	}
	usage := biz.Usage{InputTokens: *raw.InputTokens, OutputTokens: *raw.OutputTokens}
	if raw.CacheReadInputTokens != nil {
		usage.CachedTokens = *raw.CacheReadInputTokens
	}
	if raw.CacheCreationInputTokens != nil {
		usage.CacheCreationTokens = *raw.CacheCreationInputTokens
	}
	return usage
}

// Complete implements biz.LLMProvider.
func (a *AnthropicMessagesAdapter) Complete(ctx context.Context, req *biz.CompletionRequest) (*biz.Completion, error) {
	if req == nil || req.Config == nil {
		return nil, biz.GatewayMisconfigured("模型配置为空")
	}
	headers, err := a.headers(req.Config)
	if err != nil {
		return nil, err
	}
	raw, err := doJSON(
		ctx,
		a.client,
		a.endpoint(req.Config),
		headers,
		a.payload(req.Config, req.Messages, req.ResponseSchema, false),
		req.Timeout,
	)
	if err != nil {
		return nil, err
	}
	var response anthropicResponse
	if err := json.Unmarshal(raw, &response); err != nil {
		return nil, biz.UpstreamServerError("上游响应不是合法 JSON")
	}
	content := ""
	for _, block := range response.Content {
		if block.Type == "text" {
			content += block.Text
		}
	}
	return &biz.Completion{Content: content, Usage: usageFromAnthropic(response.Usage)}, nil
}

// Stream implements biz.LLMProvider.
func (a *AnthropicMessagesAdapter) Stream(
	ctx context.Context,
	req *biz.CompletionRequest,
	onDelta func(delta string) error,
) (*biz.StreamResult, error) {
	if req == nil || req.Config == nil {
		return nil, biz.GatewayMisconfigured("模型配置为空")
	}
	headers, err := a.headers(req.Config)
	if err != nil {
		return nil, err
	}
	timer := newFirstTokenTimer()
	sawUsage := false
	sawTerminal := false
	var inputTokens, outputTokens, cachedTokens, cacheCreationTokens int64
	applyUsage := func(raw *anthropicUsage) {
		if raw == nil {
			return
		}
		reported := false
		if raw.InputTokens != nil {
			inputTokens = *raw.InputTokens
			reported = true
		}
		if raw.OutputTokens != nil {
			outputTokens = *raw.OutputTokens
			reported = true
		}
		if raw.CacheReadInputTokens != nil {
			cachedTokens = *raw.CacheReadInputTokens
			reported = true
		}
		if raw.CacheCreationInputTokens != nil {
			cacheCreationTokens = *raw.CacheCreationInputTokens
			reported = true
		}
		if reported {
			sawUsage = true
		}
	}
	currentUsage := func() biz.Usage {
		if !sawUsage {
			return biz.UnknownUsage()
		}
		return biz.Usage{
			InputTokens:         inputTokens,
			OutputTokens:        outputTokens,
			CachedTokens:        cachedTokens,
			CacheCreationTokens: cacheCreationTokens,
		}
	}
	err = streamSSE(
		ctx,
		a.client,
		a.endpoint(req.Config),
		headers,
		a.payload(req.Config, req.Messages, nil, true),
		req.Timeout,
		func(data []byte) error {
			var event anthropicStreamEvent
			if err := json.Unmarshal(data, &event); err != nil {
				return nil
			}
			switch event.Type {
			case "message_start":
				applyUsage(event.Message.Usage)
			case "content_block_delta":
				if event.Delta.Type != "text_delta" || event.Delta.Text == "" {
					return nil
				}
				timer.mark()
				if onDelta != nil {
					return onDelta(event.Delta.Text)
				}
			case "message_delta":
				applyUsage(event.Usage)
			case "message_stop":
				sawTerminal = true
			case "error":
				message := "上游流式响应失败"
				if event.Error != nil && event.Error.Message != "" {
					message = event.Error.Message
				}
				return biz.UpstreamStreamFailed(message)
			}
			return nil
		},
	)
	if err != nil {
		return &biz.StreamResult{Usage: currentUsage(), FirstTokenLatencyMs: timer.firstMs}, err
	}
	if !sawTerminal {
		// EOF without message_stop (disconnect / truncated stream).
		return &biz.StreamResult{Usage: currentUsage(), FirstTokenLatencyMs: timer.firstMs},
			biz.UpstreamStreamIncomplete("上游流在成功终态 message_stop 之前结束")
	}
	return &biz.StreamResult{Usage: currentUsage(), FirstTokenLatencyMs: timer.firstMs}, nil
}
