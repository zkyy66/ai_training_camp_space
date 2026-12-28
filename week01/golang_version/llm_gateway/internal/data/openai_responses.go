package data

import (
	"context"
	"encoding/json"
	"net/http"

	"llm_gateway/internal/biz"
)

// OpenAIResponsesAdapter adapts the OpenAI Responses API:
//   - auth: Authorization: Bearer
//   - input: `input` message array (system messages are allowed in the array)
//   - structured output: `text.format = {"type":"json_schema",...}`
//   - stream: `response.output_text.delta` / `response.completed` /
//     `response.failed` / `response.incomplete`; `response.completed` is the
//     only success terminal
//   - usage: `input_tokens` / `output_tokens` plus
//     `input_tokens_details.cached_tokens` / `output_tokens_details.reasoning_tokens`
//
// Both DeepSeek models emit reasoning blocks by default, so only output items
// of type "message" with content of type "output_text" are extracted.
type OpenAIResponsesAdapter struct {
	client *http.Client
}

// NewOpenAIResponsesAdapter builds the OpenAI Responses adapter on a shared
// HTTP client.
func NewOpenAIResponsesAdapter(client *http.Client) biz.LLMProvider {
	if client == nil {
		client = http.DefaultClient
	}
	return &OpenAIResponsesAdapter{client: client}
}

// Protocol implements biz.LLMProvider.
func (a *OpenAIResponsesAdapter) Protocol() biz.Protocol {
	return biz.ProtocolOpenAIResponses
}

func (a *OpenAIResponsesAdapter) endpoint(cfg *biz.ModelConfig) string {
	return endpointURL(cfg.BaseURL, "/responses")
}

func (a *OpenAIResponsesAdapter) headers(cfg *biz.ModelConfig) (map[string]string, error) {
	key, err := apiKey(cfg)
	if err != nil {
		return nil, err
	}
	return map[string]string{
		"Authorization": "Bearer " + key,
		"Content-Type":  "application/json",
	}, nil
}

type responsesInputMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type responsesTextFormat struct {
	Format responsesFormat `json:"format"`
}

type responsesFormat struct {
	Type   string         `json:"type"`
	Name   string         `json:"name"`
	Strict bool           `json:"strict"`
	Schema map[string]any `json:"schema"`
}

type responsesPayload struct {
	Model        string                  `json:"model"`
	Input        []responsesInputMessage `json:"input"`
	Stream       bool                    `json:"stream,omitempty"`
	Text         *responsesTextFormat    `json:"text,omitempty"`
	Instructions string                  `json:"instructions,omitempty"`
}

type responsesInputTokensDetails struct {
	CachedTokens int64 `json:"cached_tokens"`
}

type responsesOutputTokensDetails struct {
	ReasoningTokens int64 `json:"reasoning_tokens"`
}

type responsesUsage struct {
	InputTokens         *int64                        `json:"input_tokens"`
	OutputTokens        *int64                        `json:"output_tokens"`
	InputTokensDetails  *responsesInputTokensDetails  `json:"input_tokens_details"`
	OutputTokensDetails *responsesOutputTokensDetails `json:"output_tokens_details"`
}

type responsesContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type responsesOutputItem struct {
	Type    string             `json:"type"`
	Content []responsesContent `json:"content"`
}

type responsesResponse struct {
	Output []responsesOutputItem `json:"output"`
	Usage  *responsesUsage       `json:"usage"`
}

type responsesStreamEvent struct {
	Type     string `json:"type"`
	Delta    string `json:"delta"`
	Response struct {
		Usage *responsesUsage `json:"usage"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
		IncompleteDetails *struct {
			Reason string `json:"reason"`
		} `json:"incomplete_details"`
	} `json:"response"`
}

func (a *OpenAIResponsesAdapter) payload(
	cfg *biz.ModelConfig,
	messages []biz.PromptMessage,
	schema map[string]any,
	stream bool,
) responsesPayload {
	input := make([]responsesInputMessage, 0, len(messages))
	for _, message := range messages {
		input = append(input, responsesInputMessage{Role: message.Role, Content: message.Content})
	}
	payload := responsesPayload{
		Model:  cfg.ProviderModel,
		Input:  input,
		Stream: stream,
	}
	if schema != nil {
		payload.Text = &responsesTextFormat{
			Format: responsesFormat{
				Type:   "json_schema",
				Name:   "agent_response",
				Strict: true,
				Schema: schema,
			},
		}
		payload.Instructions = schemaConstraint(schema)
	}
	return payload
}

func usageFromResponses(raw *responsesUsage) biz.Usage {
	if raw == nil || raw.InputTokens == nil || raw.OutputTokens == nil {
		return biz.UnknownUsage()
	}
	usage := biz.Usage{InputTokens: *raw.InputTokens, OutputTokens: *raw.OutputTokens}
	if raw.InputTokensDetails != nil {
		usage.CachedTokens = raw.InputTokensDetails.CachedTokens
	}
	if raw.OutputTokensDetails != nil {
		usage.ReasoningTokens = raw.OutputTokensDetails.ReasoningTokens
	}
	return usage
}

// Complete implements biz.LLMProvider.
func (a *OpenAIResponsesAdapter) Complete(ctx context.Context, req *biz.CompletionRequest) (*biz.Completion, error) {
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
	var response responsesResponse
	if err := json.Unmarshal(raw, &response); err != nil {
		return nil, biz.UpstreamServerError("上游响应不是合法 JSON")
	}
	content := ""
	for _, item := range response.Output {
		if item.Type != "message" {
			continue
		}
		for _, block := range item.Content {
			if block.Type == "output_text" {
				content += block.Text
			}
		}
	}
	return &biz.Completion{Content: content, Usage: usageFromResponses(response.Usage)}, nil
}

// Stream implements biz.LLMProvider.
func (a *OpenAIResponsesAdapter) Stream(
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
	usage := biz.UnknownUsage()
	sawTerminal := false
	err = streamSSE(
		ctx,
		a.client,
		a.endpoint(req.Config),
		headers,
		a.payload(req.Config, req.Messages, nil, true),
		req.Timeout,
		func(data []byte) error {
			var event responsesStreamEvent
			if err := json.Unmarshal(data, &event); err != nil {
				return nil
			}
			switch event.Type {
			case "response.output_text.delta":
				if event.Delta == "" {
					return nil
				}
				timer.mark()
				if onDelta != nil {
					return onDelta(event.Delta)
				}
			case "response.completed":
				usage = usageFromResponses(event.Response.Usage)
				sawTerminal = true
			case "response.incomplete":
				// The upstream explicitly reported an incomplete response
				// (for example max_output_tokens); it is not a success.
				message := "上游响应不完整"
				if event.Response.IncompleteDetails != nil && event.Response.IncompleteDetails.Reason != "" {
					message += ": " + event.Response.IncompleteDetails.Reason
				}
				return biz.UpstreamStreamIncomplete(message)
			case "response.failed":
				if event.Response.Usage != nil {
					usage = usageFromResponses(event.Response.Usage)
				}
				message := "上游流式响应失败"
				if event.Response.Error != nil && event.Response.Error.Message != "" {
					message = event.Response.Error.Message
				}
				return biz.UpstreamStreamFailed(message)
			}
			return nil
		},
	)
	if err != nil {
		return &biz.StreamResult{Usage: usage, FirstTokenLatencyMs: timer.firstMs}, err
	}
	if !sawTerminal {
		// EOF without response.completed (disconnect / truncated stream).
		return &biz.StreamResult{Usage: usage, FirstTokenLatencyMs: timer.firstMs},
			biz.UpstreamStreamIncomplete("上游流在成功终态 response.completed 之前结束")
	}
	return &biz.StreamResult{Usage: usage, FirstTokenLatencyMs: timer.firstMs}, nil
}
