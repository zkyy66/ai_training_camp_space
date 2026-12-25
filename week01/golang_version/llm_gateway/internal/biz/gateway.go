package biz

import (
	"context"
	"time"
)

// Protocol identifies the upstream API protocol an adapter speaks. Values match
// the protocol strings in configs/config.yaml.
type Protocol string

const (
	// ProtocolOpenAIResponses is the OpenAI Responses API (/responses).
	ProtocolOpenAIResponses Protocol = "openai_responses"
	// ProtocolAnthropicMessages is the Anthropic Messages API
	// (/anthropic/v1/messages).
	ProtocolAnthropicMessages Protocol = "anthropic_messages"
)

// PromptMessage is one conversation message sent to an upstream model.
type PromptMessage struct {
	Role    string
	Content string
}

// Usage is the token consumption reported by an upstream model.
type Usage struct {
	InputTokens  int64
	OutputTokens int64
}

// Total returns the input plus output token count.
func (u Usage) Total() int64 {
	return u.InputTokens + u.OutputTokens
}

// ModelConfig is the gateway-side configuration of one request model name.
type ModelConfig struct {
	Name                  string
	ProviderModel         string
	Protocol              Protocol
	BaseURL               string
	APIKeyEnv             string
	RPM                   int
	InputPricePerMillion  float64
	OutputPricePerMillion float64
}

// CompletionRequest is the protocol-agnostic input of one upstream call.
type CompletionRequest struct {
	Config         *ModelConfig
	Messages       []PromptMessage
	ResponseSchema map[string]any
	// Timeout bounds the whole upstream call, including reading a stream. Zero
	// means the caller's context deadline is used as-is.
	Timeout time.Duration
}

// Completion is the result of a non-streaming upstream call.
type Completion struct {
	Content string
	Usage   Usage
}

// StreamResult is the summary delivered once an upstream stream ends.
type StreamResult struct {
	Usage Usage
	// FirstTokenLatencyMs is the time from the call starting to the first text
	// delta, in milliseconds. Nil when the upstream produced no text.
	FirstTokenLatencyMs *int64
}

// LLMProvider is the unified interface every protocol adapter implements.
//
// Implementations translate protocol differences (auth, payload shape, event
// names, usage fields) and return normalized *GatewayError values. Callers in
// biz never need to know which upstream protocol is in use.
type LLMProvider interface {
	Protocol() Protocol

	// Complete performs one non-streaming call.
	Complete(ctx context.Context, req *CompletionRequest) (*Completion, error)

	// Stream performs one streaming call, invoking onDelta for every text
	// delta. A nil onDelta discards deltas. If onDelta returns an error the
	// stream stops and that error is returned. The returned StreamResult is
	// only valid when the error is nil.
	Stream(ctx context.Context, req *CompletionRequest, onDelta func(delta string) error) (*StreamResult, error)
}

// ProviderFactory resolves the adapter registered for a protocol.
type ProviderFactory interface {
	ForProtocol(protocol Protocol) (LLMProvider, error)
}
