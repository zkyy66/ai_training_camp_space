package biz

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"llm_gateway/internal/conf"

	"github.com/google/uuid"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	defaultLLMTimeout  = 30 * time.Second
	defaultPromptsFile = "prompts/templates.json"
)

// LLMRequest is the gateway-side input of one completion. The service layer
// validates the wire DTO and maps it onto this type before reaching the usecase.
type LLMRequest struct {
	Model          string
	Messages       []PromptMessage
	Stream         bool
	ResponseSchema map[string]any
	// Timeout bounds the whole upstream call. Non-positive values fall back to
	// the configured default.
	Timeout time.Duration
	Prompt  *PromptSelection
}

// LLMResponse is the result of a non-streaming call.
type LLMResponse struct {
	RequestID string
	// Model is the gateway model name that served the request.
	Model string
	// Content is the raw text returned by the upstream model.
	Content string
	// Parsed is the JSON value of Content when a response schema was requested
	// and validated; nil otherwise.
	Parsed    any
	Usage     Usage
	LatencyMs int64
	Attempts  int
}

// Stream event types shared by the gRPC transport and the SSE handler.
const (
	StreamEventDelta     = "content.delta"
	StreamEventCompleted = "response.completed"
	StreamEventFailed    = "response.failed"
)

// StreamEvent is one event emitted while streaming.
type StreamEvent struct {
	Type                string
	Delta               string
	Model               string
	Usage               Usage
	FirstTokenLatencyMs *int64
	Code                string
	Message             string
}

// LLMUsecase orchestrates one LLM call end to end: model lookup, optional
// prompt rendering, per-model rate limiting, retrying the selected protocol
// adapter, structured output validation, and trace/metrics recording.
type LLMUsecase struct {
	models         map[string]*ModelConfig
	factory        ProviderFactory
	prompts        *PromptLibrary
	limiter        *ModelRateLimiter
	traces         *TraceStore
	retry          RetryPolicy
	defaultTimeout time.Duration
	logger         *slog.Logger
	newRequestID   func() string
	now            func() time.Time
}

// NewLLMUsecase builds the usecase from the LLM config block. Model names must
// be unique; the prompt template file is loaded once and must be valid.
func NewLLMUsecase(cfg *conf.LLM, factory ProviderFactory, logger *slog.Logger) (*LLMUsecase, error) {
	if cfg == nil {
		return nil, fmt.Errorf("biz: llm config is required")
	}
	if factory == nil {
		return nil, fmt.Errorf("biz: provider factory is required")
	}
	models := make(map[string]*ModelConfig, len(cfg.GetModels()))
	for _, m := range cfg.GetModels() {
		name := strings.TrimSpace(m.GetName())
		if name == "" {
			return nil, fmt.Errorf("biz: llm model name is required")
		}
		if _, duplicate := models[name]; duplicate {
			return nil, fmt.Errorf("biz: duplicate llm model %q", name)
		}
		models[name] = &ModelConfig{
			Name:                  name,
			ProviderModel:         m.GetProviderModel(),
			Protocol:              Protocol(strings.TrimSpace(m.GetProtocol())),
			BaseURL:               cfg.GetBaseUrl(),
			APIKeyEnv:             cfg.GetApiKeyEnv(),
			RPM:                   int(m.GetRpm()),
			InputPricePerMillion:  m.GetInputPricePerMillion(),
			OutputPricePerMillion: m.GetOutputPricePerMillion(),
		}
	}

	promptsFile := cfg.GetPromptsFile()
	if promptsFile == "" {
		promptsFile = defaultPromptsFile
	}
	prompts, err := LoadPromptLibrary(promptsFile)
	if err != nil {
		return nil, err
	}

	return &LLMUsecase{
		models:  models,
		factory: factory,
		prompts: prompts,
		limiter: NewModelRateLimiter(durationOr(cfg.GetRateWindow(), defaultRateLimitWindow)),
		traces:  NewTraceStore(),
		retry: RetryPolicy{
			MaxAttempts: int(cfg.GetMaxAttempts()),
			BaseDelay:   durationOr(cfg.GetRetryBaseDelay(), defaultRetryBaseDelay),
		},
		defaultTimeout: durationOr(cfg.GetDefaultTimeout(), defaultLLMTimeout),
		logger:         logger,
		newRequestID:   func() string { return uuid.NewString() },
		now:            time.Now,
	}, nil
}

func durationOr(d *durationpb.Duration, fallback time.Duration) time.Duration {
	if d == nil {
		return fallback
	}
	if v := d.AsDuration(); v > 0 {
		return v
	}
	return fallback
}

func (uc *LLMUsecase) requestTimeout(req *LLMRequest) time.Duration {
	if req.Timeout > 0 {
		return req.Timeout
	}
	return uc.defaultTimeout
}

// buildMessages prepends the rendered prompt template (when selected) as a
// system message, keeping prompt governance out of individual callers.
func (uc *LLMUsecase) buildMessages(req *LLMRequest) ([]PromptMessage, error) {
	if req.Prompt == nil {
		return req.Messages, nil
	}
	system, err := uc.prompts.Render(req.Prompt)
	if err != nil {
		return nil, err
	}
	messages := make([]PromptMessage, 0, len(req.Messages)+1)
	messages = append(messages, system)
	messages = append(messages, req.Messages...)
	return messages, nil
}

// Complete performs one non-streaming call.
func (uc *LLMUsecase) Complete(ctx context.Context, req *LLMRequest) (*LLMResponse, error) {
	started := uc.now()
	requestID := uc.newRequestID()

	modelCfg, ok := uc.models[req.Model]
	if !ok {
		return nil, uc.failTrace(requestID, req, "", "", started, 0, UnknownUsage(), UnknownModel(req.Model))
	}
	protocol := string(modelCfg.Protocol)

	// Compile the caller's schema before consuming quota or calling upstream:
	// a broken schema is a caller error, not a model failure.
	var validator *jsonschema.Schema
	if req.ResponseSchema != nil {
		compiled, err := compileResponseSchema(req.ResponseSchema)
		if err != nil {
			return nil, uc.failTrace(requestID, req, modelCfg.Name, protocol, started, 0,
				UnknownUsage(), InvalidRequest("response_schema 不合法: "+err.Error()))
		}
		validator = compiled
	}

	if err := uc.limiter.Acquire(req.Model, modelCfg.RPM); err != nil {
		return nil, uc.failTrace(requestID, req, modelCfg.Name, protocol, started, 0, UnknownUsage(), err)
	}
	messages, err := uc.buildMessages(req)
	if err != nil {
		return nil, uc.failTrace(requestID, req, modelCfg.Name, protocol, started, 0, UnknownUsage(), asGatewayError(err))
	}
	provider, err := uc.factory.ForProtocol(modelCfg.Protocol)
	if err != nil {
		return nil, uc.failTrace(requestID, req, modelCfg.Name, protocol, started, 0, UnknownUsage(), asGatewayError(err))
	}

	timeout := uc.requestTimeout(req)
	var completion *Completion
	attempts, err := uc.retry.Do(ctx, func() error {
		result, callErr := provider.Complete(ctx, &CompletionRequest{
			Config:         modelCfg,
			Messages:       messages,
			ResponseSchema: req.ResponseSchema,
			Timeout:        timeout,
		})
		if callErr != nil {
			return callErr
		}
		completion = result
		return nil
	})
	if err != nil {
		return nil, uc.failTrace(requestID, req, modelCfg.Name, protocol, started, attempts, UnknownUsage(), asGatewayError(err))
	}
	if completion == nil {
		completion = &Completion{}
	}

	var parsed any
	if validator != nil {
		parsed, err = parseAndValidateStructured(completion.Content, validator)
		if err != nil {
			// The upstream call succeeded, so the failure trace keeps the usage
			// actually consumed and the real attempt count.
			return nil, uc.failTrace(requestID, req, modelCfg.Name, protocol, started, attempts, completion.Usage, asGatewayError(err))
		}
	}

	latency := uc.now().Sub(started)
	uc.recordTrace(requestID, req, modelCfg.Name, protocol, completion.Usage, latency, attempts, TraceStatusSuccess, "", nil)
	return &LLMResponse{
		RequestID: requestID,
		Model:     req.Model,
		Content:   completion.Content,
		Parsed:    parsed,
		Usage:     completion.Usage,
		LatencyMs: latency.Milliseconds(),
		Attempts:  attempts,
	}, nil
}

// Stream performs one streaming call, invoking emit for every event.
//
// Retry contract: retryable failures are retried with backoff as long as no
// text delta has been emitted yet. Once a delta has been sent, retrying would
// duplicate output, so the failure is reported as a terminal response.failed
// event and Stream returns nil. Failures before the first delta are returned to
// the caller, which can still render them as a regular (non-200) response.
func (uc *LLMUsecase) Stream(ctx context.Context, req *LLMRequest, emit func(StreamEvent) error) error {
	started := uc.now()
	requestID := uc.newRequestID()

	// Stream preflight: everything that can fail before downstream is committed
	// (schema combination, model lookup, rate limit, prompt rendering, adapter
	// lookup) returns a *GatewayError so the transport can still answer with a
	// regular HTTP error instead of a 200 SSE stream.
	if req.ResponseSchema != nil {
		return uc.failTrace(requestID, req, "", "", started, 0, UnknownUsage(),
			UnsupportedCombination("流式输出不支持 response_schema"))
	}

	modelCfg, ok := uc.models[req.Model]
	if !ok {
		return uc.failTrace(requestID, req, "", "", started, 0, UnknownUsage(), UnknownModel(req.Model))
	}
	protocol := string(modelCfg.Protocol)

	if err := uc.limiter.Acquire(req.Model, modelCfg.RPM); err != nil {
		return uc.failTrace(requestID, req, modelCfg.Name, protocol, started, 0, UnknownUsage(), err)
	}
	messages, err := uc.buildMessages(req)
	if err != nil {
		return uc.failTrace(requestID, req, modelCfg.Name, protocol, started, 0, UnknownUsage(), asGatewayError(err))
	}
	provider, err := uc.factory.ForProtocol(modelCfg.Protocol)
	if err != nil {
		return uc.failTrace(requestID, req, modelCfg.Name, protocol, started, 0, UnknownUsage(), asGatewayError(err))
	}

	policy := uc.retry.normalized()
	timeout := uc.requestTimeout(req)
	attempts := 0
	emitted := false
	lastUsage := UnknownUsage()
	var (
		lastErr error
		emitErr error
	)
	for attempts < policy.MaxAttempts {
		attempts++
		result, streamErr := provider.Stream(ctx, &CompletionRequest{
			Config:   modelCfg,
			Messages: messages,
			Timeout:  timeout,
		}, func(delta string) error {
			emitted = true
			if err := emit(StreamEvent{Type: StreamEventDelta, Model: req.Model, Delta: delta}); err != nil {
				emitErr = err
				return err
			}
			return nil
		})
		if emitErr != nil {
			// The consumer went away; there is nobody left to report to.
			usage := lastUsage
			if result != nil {
				usage = result.Usage
			}
			uc.recordTrace(requestID, req, modelCfg.Name, protocol, usage, uc.now().Sub(started), attempts, TraceStatusFailed, "", nil)
			return emitErr
		}
		if streamErr == nil {
			usage := UnknownUsage()
			var ttft *int64
			if result != nil {
				usage = result.Usage
				ttft = result.FirstTokenLatencyMs
			}
			uc.recordTrace(requestID, req, modelCfg.Name, protocol, usage, uc.now().Sub(started), attempts, TraceStatusSuccess, "", ttft)
			return emit(StreamEvent{
				Type:                StreamEventCompleted,
				Model:               req.Model,
				Usage:               usage,
				FirstTokenLatencyMs: ttft,
			})
		}
		// Adapters may report the usage observed before the failure (for
		// example Anthropic message_start input tokens); keep the latest.
		if result != nil {
			lastUsage = result.Usage
		}
		lastErr = streamErr
		if emitted || !IsRetryable(streamErr) || attempts >= policy.MaxAttempts {
			break
		}
		if backoffErr := policy.backoff(ctx, attempts); backoffErr != nil {
			break
		}
	}

	gatewayErr := asGatewayError(lastErr)
	uc.recordTrace(requestID, req, modelCfg.Name, protocol, lastUsage, uc.now().Sub(started), attempts, TraceStatusFailed, gatewayErr.Code, nil)
	if emitted {
		// Headers and text are already on the wire: surface the failure in-band.
		return emit(StreamEvent{
			Type:    StreamEventFailed,
			Model:   req.Model,
			Code:    gatewayErr.Code,
			Message: gatewayErr.Message,
		})
	}
	return gatewayErr
}

// ListTraces returns a snapshot of all recorded traces.
func (uc *LLMUsecase) ListTraces() []CallTrace {
	return uc.traces.List()
}

// GetMetrics aggregates the recorded traces.
func (uc *LLMUsecase) GetMetrics() MetricsSummary {
	return ComputeMetrics(uc.traces.List())
}

// ListPrompts lists stored prompt templates, optionally filtered.
func (uc *LLMUsecase) ListPrompts(name, version string) []PromptTemplate {
	return uc.prompts.List(name, version)
}

// calculateCost prices a call at the configured model rate (USD per million
// tokens).
func (uc *LLMUsecase) calculateCost(model string, usage Usage) float64 {
	cfg, ok := uc.models[model]
	if !ok {
		return 0
	}
	return (float64(usage.InputTokens)*cfg.InputPricePerMillion +
		float64(usage.OutputTokens)*cfg.OutputPricePerMillion) / 1_000_000
}

// failTrace records a failed call and returns the error for chaining.
func (uc *LLMUsecase) failTrace(
	requestID string,
	req *LLMRequest,
	actualModel, protocol string,
	started time.Time,
	attempts int,
	usage Usage,
	err *GatewayError,
) *GatewayError {
	uc.recordTrace(requestID, req, actualModel, protocol, usage, uc.now().Sub(started), attempts, TraceStatusFailed, err.Code, nil)
	return err
}

func (uc *LLMUsecase) recordTrace(
	requestID string,
	req *LLMRequest,
	actualModel, protocol string,
	usage Usage,
	latency time.Duration,
	attempts int,
	status, errorCode string,
	ttft *int64,
) {
	trace := CallTrace{
		RequestID:           requestID,
		Timestamp:           uc.now().UTC(),
		RequestedModel:      req.Model,
		ActualModel:         actualModel,
		InputTokens:         usage.InputTokens,
		OutputTokens:        usage.OutputTokens,
		CachedTokens:        usage.CachedTokens,
		ReasoningTokens:     usage.ReasoningTokens,
		CacheCreationTokens: usage.CacheCreationTokens,
		UsageKnown:          usage.Known(),
		CostUSD:             uc.calculateCost(actualModel, usage),
		LatencyMs:           latency.Milliseconds(),
		FirstTokenLatencyMs: ttft,
		Protocol:            protocol,
		Attempts:            attempts,
		Status:              status,
		ErrorCode:           errorCode,
	}
	if req.Prompt != nil {
		trace.PromptName = req.Prompt.Name
		trace.PromptVersion = req.Prompt.Version
	}
	uc.traces.Add(trace)
	if uc.logger != nil {
		raw, marshalErr := json.Marshal(trace)
		if marshalErr != nil {
			raw = []byte("{}")
		}
		uc.logger.Info("llm_call_trace=" + string(raw))
	}
}

// compileResponseSchema compiles a caller supplied JSON Schema. Schemas are
// compiled per request, which keeps the hot path free of cache invalidation
// concerns at the cost of one cheap compile.
func compileResponseSchema(schema map[string]any) (*jsonschema.Schema, error) {
	raw, err := json.Marshal(schema)
	if err != nil {
		return nil, err
	}
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	const resource = "inline://response_schema.json"
	if err := compiler.AddResource(resource, document); err != nil {
		return nil, err
	}
	return compiler.Compile(resource)
}

// parseAndValidateStructured decodes the model output as JSON and validates it
// against the compiled schema. It returns the decoded value for LLMResponse.
func parseAndValidateStructured(content string, validator *jsonschema.Schema) (any, error) {
	var parsed any
	if err := json.Unmarshal([]byte(content), &parsed); err != nil {
		return nil, InvalidJSON()
	}
	// jsonschema v6 expects instances decoded with json.Number precision, so
	// the validation copy is parsed separately from the response value.
	instance, err := jsonschema.UnmarshalJSON(strings.NewReader(content))
	if err != nil {
		return nil, InvalidJSON()
	}
	if err := validator.Validate(instance); err != nil {
		var validationErr *jsonschema.ValidationError
		if errors.As(err, &validationErr) {
			return nil, SchemaValidationFailed(validationErr.Error())
		}
		return nil, SchemaValidationFailed(err.Error())
	}
	return parsed, nil
}
