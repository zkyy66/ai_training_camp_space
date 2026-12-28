package service

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	v1 "llm_gateway/api/gateway/v1"
	"llm_gateway/internal/biz"

	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Request validation bounds, mirrored from the Python version's Pydantic model.
const (
	maxModelLength        = 100
	minMessages           = 1
	maxMessages           = 100
	maxContentLength      = 10000
	maxPromptNameLength   = 100
	maxPromptVersionLen   = 50
	maxTimeoutSeconds     = 120.0
	defaultTimeoutSeconds = 30.0
)

// GatewayService implements the gateway.v1 contract. It only does wire-level
// work: DTO <-> DO conversion, request validation, response_format alias
// unwrapping and proto type mapping. All orchestration lives in biz.LLMUsecase.
type GatewayService struct {
	v1.UnimplementedGatewayServiceServer

	uc *biz.LLMUsecase
}

// NewGatewayService builds the gateway service.
func NewGatewayService(uc *biz.LLMUsecase) *GatewayService {
	return &GatewayService{uc: uc}
}

// CreateLLMResponse handles POST /v1/llm.
func (s *GatewayService) CreateLLMResponse(ctx context.Context, req *v1.LLMRequest) (*v1.LLMResponse, error) {
	llmReq, err := decodeLLMRequest(req)
	if err != nil {
		return nil, err
	}
	if llmReq.Stream {
		return nil, biz.InvalidRequest("流式请求请使用 /v1/llm/stream")
	}
	resp, err := s.uc.Complete(ctx, llmReq)
	if err != nil {
		return nil, err
	}
	return encodeLLMResponse(resp), nil
}

// StreamEvents validates the wire DTO and forwards each stream event as an
// LLMEvent. Both transports use it: gRPC StreamLLM sends the events as a
// server stream, while the HTTP SSE handler in internal/server renders them as
// `data: {...}` frames. Validation and preflight failures (unknown model,
// unsupported combination, prompt errors, rate limiting, an upstream failure
// before the first delta) are returned as *biz.GatewayError before any event
// is emitted. Once a delta has been emitted, upstream failures arrive in-band
// as a response.failed event instead and the returned error is nil.
func (s *GatewayService) StreamEvents(ctx context.Context, req *v1.LLMRequest, emit func(*v1.LLMEvent) error) error {
	llmReq, err := decodeLLMRequest(req)
	if err != nil {
		return err
	}
	return s.uc.Stream(ctx, llmReq, func(event biz.StreamEvent) error {
		out := &v1.LLMEvent{
			Type:         event.Type,
			Delta:        event.Delta,
			Model:        event.Model,
			Code:         event.Code,
			ErrorMessage: event.Message,
		}
		switch event.Type {
		case biz.StreamEventCompleted:
			out.Usage = encodeUsage(event.Usage)
			if event.FirstTokenLatencyMs != nil {
				ttft := *event.FirstTokenLatencyMs
				out.FirstTokenLatencyMs = &ttft
			}
		}
		return emit(out)
	})
}

// StreamLLM streams a completion over gRPC. HTTP callers use
// POST /v1/llm/stream instead; the native SSE handler is registered in
// internal/server.
func (s *GatewayService) StreamLLM(req *v1.LLMRequest, stream v1.GatewayService_StreamLLMServer) error {
	return s.StreamEvents(stream.Context(), req, stream.Send)
}

// ListPrompts handles GET /v1/prompts.
func (s *GatewayService) ListPrompts(_ context.Context, req *v1.ListPromptsRequest) (*v1.PromptTemplateViewSet, error) {
	templates := s.uc.ListPrompts(req.GetName(), req.GetVersion())
	views := make([]*v1.PromptTemplateView, 0, len(templates))
	for _, template := range templates {
		views = append(views, &v1.PromptTemplateView{
			Name:           template.Name,
			Version:        template.Version,
			SystemTemplate: template.SystemTemplate,
			Variables:      template.Variables(),
		})
	}
	return &v1.PromptTemplateViewSet{Prompts: views}, nil
}

// ListTraces handles GET /v1/traces.
func (s *GatewayService) ListTraces(_ context.Context, _ *v1.ListTracesRequest) (*v1.CallTraceSet, error) {
	traces := s.uc.ListTraces()
	items := make([]*v1.CallTrace, 0, len(traces))
	for _, trace := range traces {
		item := &v1.CallTrace{
			RequestId:           trace.RequestID,
			Timestamp:           timestamppb.New(trace.Timestamp),
			RequestedModel:      trace.RequestedModel,
			ActualModel:         trace.ActualModel,
			PromptName:          trace.PromptName,
			PromptVersion:       trace.PromptVersion,
			InputTokens:         trace.InputTokens,
			OutputTokens:        trace.OutputTokens,
			CachedTokens:        trace.CachedTokens,
			ReasoningTokens:     trace.ReasoningTokens,
			CacheCreationTokens: trace.CacheCreationTokens,
			UsageKnown:          trace.UsageKnown,
			CostUsd:             trace.CostUSD,
			LatencyMs:           trace.LatencyMs,
			Protocol:            trace.Protocol,
			Attempts:            int32(trace.Attempts),
			Status:              trace.Status,
			ErrorCode:           trace.ErrorCode,
		}
		if trace.FirstTokenLatencyMs != nil {
			ttft := *trace.FirstTokenLatencyMs
			item.FirstTokenLatencyMs = &ttft
		}
		items = append(items, item)
	}
	return &v1.CallTraceSet{Traces: items}, nil
}

// GetMetrics handles GET /v1/metrics.
func (s *GatewayService) GetMetrics(_ context.Context, _ *v1.GetMetricsRequest) (*v1.MetricsSummary, error) {
	summary := s.uc.GetMetrics()
	return &v1.MetricsSummary{
		Totals:      encodeMetricsBucket(summary.Totals),
		ByModel:     encodeMetricsBuckets(summary.ByModel),
		ByProtocol:  encodeMetricsBuckets(summary.ByProtocol),
		ByPrompt:    encodeMetricsBuckets(summary.ByPrompt),
		ByErrorCode: summary.ByErrorCode,
	}, nil
}

// decodeLLMRequest validates the wire DTO and converts it to the biz DO.
// Validation order mirrors the Python Pydantic model: structure and ranges
// first, then the cross-field rules (alias conflict). The stream + schema
// combination is a stream preflight check in biz.LLMUsecase.Stream so that all
// streaming entry points (POST /v1/llm with stream=true and the
// /v1/llm/stream alias) share one preflight path before any frame is written.
func decodeLLMRequest(req *v1.LLMRequest) (*biz.LLMRequest, error) {
	if req == nil {
		return nil, biz.InvalidRequest("请求不能为空")
	}

	model := strings.TrimSpace(req.GetModel())
	if n := utf8.RuneCountInString(model); n < 1 || n > maxModelLength {
		return nil, biz.InvalidRequest("model 必填且长度不超过 100 个字符")
	}

	rawMessages := req.GetMessages()
	if len(rawMessages) < minMessages || len(rawMessages) > maxMessages {
		return nil, biz.InvalidRequest("messages 数量必须在 1..100 之间")
	}
	messages := make([]biz.PromptMessage, 0, len(rawMessages))
	for i, message := range rawMessages {
		role := message.GetRole()
		switch role {
		case "system", "user", "assistant":
		default:
			return nil, biz.InvalidRequest(fmt.Sprintf("messages[%d].role 必须是 system/user/assistant", i))
		}
		content := message.GetContent()
		if n := utf8.RuneCountInString(content); n < 1 || n > maxContentLength {
			return nil, biz.InvalidRequest(fmt.Sprintf("messages[%d].content 长度必须在 1..10000 之间", i))
		}
		messages = append(messages, biz.PromptMessage{Role: role, Content: content})
	}

	timeout := time.Duration(defaultTimeoutSeconds * float64(time.Second))
	if req.TimeoutSeconds != nil {
		seconds := req.GetTimeoutSeconds()
		if seconds <= 0 || seconds > maxTimeoutSeconds {
			return nil, biz.InvalidRequest("timeout_seconds 必须在 (0, 120] 之间")
		}
		timeout = time.Duration(seconds * float64(time.Second))
	}

	schema, err := unwrapResponseSchema(req)
	if err != nil {
		return nil, err
	}

	var prompt *biz.PromptSelection
	if selection := req.GetPrompt(); selection != nil {
		name := selection.GetName()
		if n := utf8.RuneCountInString(name); n < 1 || n > maxPromptNameLength {
			return nil, biz.InvalidRequest("prompt.name 必填且长度不超过 100 个字符")
		}
		version := selection.GetVersion()
		if n := utf8.RuneCountInString(version); n < 1 || n > maxPromptVersionLen {
			return nil, biz.InvalidRequest("prompt.version 必填且长度不超过 50 个字符")
		}
		variables := make(map[string]string, len(selection.GetVariables()))
		for key, value := range selection.GetVariables() {
			variables[key] = value
		}
		prompt = &biz.PromptSelection{Name: name, Version: version, Variables: variables}
	}

	return &biz.LLMRequest{
		Model:          model,
		Messages:       messages,
		Stream:         req.GetStream(),
		ResponseSchema: schema,
		Timeout:        timeout,
		Prompt:         prompt,
	}, nil
}

// unwrapResponseSchema resolves the response_schema / response_format alias.
// response_format accepts the OpenAI-style wrapper
// {"type":"json_schema","json_schema":{"schema":{...}}}; the inner schema is
// used. Specifying both with different content is a caller error.
func unwrapResponseSchema(req *v1.LLMRequest) (map[string]any, error) {
	schema := protoStructToMap(req.GetResponseSchema())
	format := protoStructToMap(req.GetResponseFormat())
	if format == nil {
		return schema, nil
	}
	if formatType, _ := format["type"].(string); formatType == "json_schema" {
		if inner, ok := format["json_schema"].(map[string]any); ok {
			if innerSchema, ok := inner["schema"].(map[string]any); ok {
				format = innerSchema
			}
		}
	}
	if schema != nil && !reflect.DeepEqual(schema, format) {
		return nil, biz.InvalidRequest("response_schema 与 response_format 不能同时指定不同内容")
	}
	return format, nil
}

func protoStructToMap(value *structpb.Struct) map[string]any {
	if value == nil {
		return nil
	}
	return value.AsMap()
}

// encodeUsage maps the biz usage onto the wire DTO, including the split token
// dimensions and usage_known (false when the upstream reported no usage).
func encodeUsage(usage biz.Usage) *v1.Usage {
	return &v1.Usage{
		InputTokens:         usage.InputTokens,
		OutputTokens:        usage.OutputTokens,
		CachedTokens:        usage.CachedTokens,
		ReasoningTokens:     usage.ReasoningTokens,
		CacheCreationTokens: usage.CacheCreationTokens,
		UsageKnown:          usage.Known(),
	}
}

func encodeLLMResponse(resp *biz.LLMResponse) *v1.LLMResponse {
	out := &v1.LLMResponse{
		RequestId: resp.RequestID,
		Model:     resp.Model,
		Content:   resp.Content,
		Usage:     encodeUsage(resp.Usage),
		LatencyMs: resp.LatencyMs,
		Attempts:  int32(resp.Attempts),
	}
	if resp.Parsed != nil {
		if value, err := structpb.NewValue(resp.Parsed); err == nil {
			out.Parsed = value
		}
	}
	return out
}

func encodeMetricsBuckets(buckets map[string]biz.MetricsBucket) map[string]*v1.MetricsBucket {
	out := make(map[string]*v1.MetricsBucket, len(buckets))
	for key, bucket := range buckets {
		out[key] = encodeMetricsBucket(bucket)
	}
	return out
}

func encodeMetricsBucket(bucket biz.MetricsBucket) *v1.MetricsBucket {
	out := &v1.MetricsBucket{
		Calls:               bucket.Calls,
		Success:             bucket.Success,
		Failed:              bucket.Failed,
		InputTokens:         bucket.InputTokens,
		OutputTokens:        bucket.OutputTokens,
		TotalTokens:         bucket.TotalTokens,
		CostUsd:             bucket.CostUSD,
		Errors:              bucket.Errors,
		CachedTokens:        bucket.CachedTokens,
		ReasoningTokens:     bucket.ReasoningTokens,
		CacheCreationTokens: bucket.CacheCreationTokens,
		UnknownUsageCalls:   bucket.UnknownUsageCalls,
	}
	if bucket.AvgLatencyMs != nil {
		avg := *bucket.AvgLatencyMs
		out.AvgLatencyMs = &avg
	}
	if bucket.AvgFirstTokenLatencyMs != nil {
		avg := *bucket.AvgFirstTokenLatencyMs
		out.AvgFirstTokenLatencyMs = &avg
	}
	if out.Errors == nil {
		out.Errors = map[string]int64{}
	}
	return out
}
