package biz

import (
	"sync"
	"time"
)

const (
	// TraceStatusSuccess and TraceStatusFailed are the two trace states.
	TraceStatusSuccess = "success"
	TraceStatusFailed  = "failed"
)

// CallTrace is the audit record of one gateway call. It carries everything
// needed for cost attribution (tokens, model, price), latency governance
// (total and first-token latency), protocol / prompt-version rollout tracking
// and failure analysis (attempts, error code).
type CallTrace struct {
	RequestID           string    `json:"request_id"`
	Timestamp           time.Time `json:"timestamp"`
	RequestedModel      string    `json:"requested_model"`
	ActualModel         string    `json:"actual_model"`
	PromptName          string    `json:"prompt_name"`
	PromptVersion       string    `json:"prompt_version"`
	InputTokens         int64     `json:"input_tokens"`
	OutputTokens        int64     `json:"output_tokens"`
	CachedTokens        int64     `json:"cached_tokens"`
	ReasoningTokens     int64     `json:"reasoning_tokens"`
	CacheCreationTokens int64     `json:"cache_creation_tokens"`
	UsageKnown          bool      `json:"usage_known"`
	CostUSD             float64   `json:"cost_usd"`
	LatencyMs           int64     `json:"latency_ms"`
	FirstTokenLatencyMs *int64    `json:"first_token_latency_ms"`
	Protocol            string    `json:"protocol"`
	Attempts            int       `json:"attempts"`
	Status              string    `json:"status"`
	ErrorCode           string    `json:"error_code"`
}

// TraceStore keeps call traces in memory for /v1/traces and metrics
// aggregation. Traces survive for the lifetime of the process.
type TraceStore struct {
	mu     sync.RWMutex
	traces []CallTrace
}

// NewTraceStore builds an empty store.
func NewTraceStore() *TraceStore {
	return &TraceStore{}
}

// Add appends one trace.
func (s *TraceStore) Add(trace CallTrace) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.traces = append(s.traces, trace)
}

// List returns a snapshot copy of all traces in call order.
func (s *TraceStore) List() []CallTrace {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]CallTrace, len(s.traces))
	copy(out, s.traces)
	return out
}
