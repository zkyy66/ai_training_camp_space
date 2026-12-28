package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"

	gatewayv1 "llm_gateway/api/gateway/v1"
	"llm_gateway/internal/biz"
	"llm_gateway/internal/service"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
)

// operationGatewayServiceCreateLLMResponse is the operation name used for the
// non-streaming branch of POST /v1/llm. The proto no longer binds that path
// through google.api.http (it is served by the native handler below so that
// stream=true can switch to SSE on the same route), so the constant lives here.
const operationGatewayServiceCreateLLMResponse = "/gateway.v1.GatewayService/CreateLLMResponse"

// registerGatewaySSE wires the LLM HTTP entry points onto the Kratos router as
// native handlers:
//
//	POST /v1/llm/stream  always SSE (compatibility alias)
//	POST /v1/llm         SSE when stream=true, JSON unary response otherwise
//
// The streaming frames are hand-written `data: {...}\n\n` payloads (the same
// shape as the Python version), so the routes are not generated from proto:
// Kratos' generated HTTP binding for a server-streaming RPC does not emit that
// framing. The other gateway routes (GET /v1/prompts, /v1/traces, /v1/metrics)
// keep their generated bindings.
func registerGatewaySSE(srv *khttp.Server, gateway *service.GatewayService) {
	r := srv.Route("/")
	r.POST("/v1/llm/stream", newLLMHTTPHandler(gateway, true))
	r.POST("/v1/llm", newLLMHTTPHandler(gateway, false))
}

// SSE frame bodies. The field sets are intentionally minimal and match the
// Python version's contract:
//
//	content.delta       {"type":"content.delta","delta":"..."}
//	response.completed  {"type":"response.completed","model":"...","usage":{...},"first_token_latency_ms":N}
//	response.failed     {"type":"response.failed","code":"...","error":"..."}
//
// The failed message is carried in "error" over HTTP (the gRPC LLMEvent field
// is error_message). Go's encoder keeps non-ASCII text and <, >, & unescaped.
type sseDeltaFrame struct {
	Type  string `json:"type"`
	Delta string `json:"delta"`
}

type sseUsage struct {
	InputTokens         int64 `json:"input_tokens"`
	OutputTokens        int64 `json:"output_tokens"`
	CachedTokens        int64 `json:"cached_tokens"`
	ReasoningTokens     int64 `json:"reasoning_tokens"`
	CacheCreationTokens int64 `json:"cache_creation_tokens"`
	UsageKnown          bool  `json:"usage_known"`
}

type sseCompletedFrame struct {
	Type                string   `json:"type"`
	Model               string   `json:"model"`
	Usage               sseUsage `json:"usage"`
	FirstTokenLatencyMs *int64   `json:"first_token_latency_ms"`
}

type sseFailedFrame struct {
	Type  string `json:"type"`
	Code  string `json:"code"`
	Error string `json:"error"`
}

type sseUnknownFrame struct {
	Type string `json:"type"`
}

// newLLMHTTPHandler builds the POST handler for /v1/llm and /v1/llm/stream.
// forceStream is true for the dedicated alias; the unified entry point decides
// by the request's stream field. Both run the same biz preflight before any
// response is committed, so validation/rate-limit/template errors still map to
// their catalog HTTP status with a JSON error body (429 keeps Retry-After).
func newLLMHTTPHandler(gateway *service.GatewayService, forceStream bool) khttp.HandlerFunc {
	return func(ctx khttp.Context) error {
		in := new(gatewayv1.LLMRequest)
		if err := ctx.Bind(in); err != nil {
			return err
		}
		if forceStream || in.GetStream() {
			return serveLLMStream(ctx, gateway, in)
		}
		khttp.SetOperation(ctx, operationGatewayServiceCreateLLMResponse)
		h := ctx.Middleware(func(inner context.Context, req any) (any, error) {
			return gateway.CreateLLMResponse(inner, req.(*gatewayv1.LLMRequest))
		})
		out, err := h(ctx, in)
		if err != nil {
			return err
		}
		return ctx.Result(http.StatusOK, out)
	}
}

// serveLLMStream runs the SSE branch. Streaming only writes headers on the
// first frame, so preflight failures (validation, unknown model, unsupported
// combination, unknown prompt, rate limit, upstream failure before the first
// delta) can still be returned as regular HTTP errors.
func serveLLMStream(ctx khttp.Context, gateway *service.GatewayService, in *gatewayv1.LLMRequest) error {
	writer := ctx.Response()
	flusher, ok := writer.(http.Flusher)
	if !ok {
		return errors.New("sse: response writer does not support flushing")
	}
	stream := &sseWriter{w: writer, flusher: flusher}
	reqCtx := ctx.Request().Context()

	err := gateway.StreamEvents(reqCtx, in, func(event *gatewayv1.LLMEvent) error {
		return stream.send(sseFrame(event))
	})
	if err == nil {
		return nil
	}
	if stream.committed {
		// The 200 header and at least one frame are already on the wire.
		// Returning the error to Kratos would append a JSON error body to
		// the event stream and corrupt it; the failure has already been
		// reported in-band (response.failed) or the client went away.
		return nil
	}
	if reqCtx.Err() != nil {
		// Client disconnected before the first frame: nothing to write.
		return nil
	}
	// Preflight failure: no frame has been sent, so the shared error encoder can
	// still render a regular HTTP error with the catalog status code.
	return err
}

func sseFrame(event *gatewayv1.LLMEvent) any {
	switch event.GetType() {
	case biz.StreamEventDelta:
		return sseDeltaFrame{Type: event.GetType(), Delta: event.GetDelta()}
	case biz.StreamEventCompleted:
		usage := event.GetUsage()
		var firstToken *int64
		if event.FirstTokenLatencyMs != nil {
			ttft := event.GetFirstTokenLatencyMs()
			firstToken = &ttft
		}
		return sseCompletedFrame{
			Type:  event.GetType(),
			Model: event.GetModel(),
			Usage: sseUsage{
				InputTokens:         usage.GetInputTokens(),
				OutputTokens:        usage.GetOutputTokens(),
				CachedTokens:        usage.GetCachedTokens(),
				ReasoningTokens:     usage.GetReasoningTokens(),
				CacheCreationTokens: usage.GetCacheCreationTokens(),
				UsageKnown:          usage.GetUsageKnown(),
			},
			FirstTokenLatencyMs: firstToken,
		}
	case biz.StreamEventFailed:
		return sseFailedFrame{
			Type:  event.GetType(),
			Code:  event.GetCode(),
			Error: event.GetErrorMessage(),
		}
	default:
		return sseUnknownFrame{Type: event.GetType()}
	}
}

// sseWriter lazily commits the response on the first frame so that preflight
// errors can still be answered with a normal HTTP status and JSON body.
type sseWriter struct {
	w         http.ResponseWriter
	flusher   http.Flusher
	committed bool
}

func (s *sseWriter) send(frame any) error {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(frame); err != nil {
		return err
	}
	payload := bytes.TrimSuffix(buffer.Bytes(), []byte("\n"))

	if !s.committed {
		header := s.w.Header()
		header.Set("Content-Type", "text/event-stream; charset=utf-8")
		header.Set("Cache-Control", "no-cache")
		header.Set("Connection", "keep-alive")
		// Disable proxy buffering (nginx and friends) so deltas arrive promptly.
		header.Set("X-Accel-Buffering", "no")
		s.w.WriteHeader(http.StatusOK)
		s.committed = true
	}
	if _, err := s.w.Write([]byte("data: ")); err != nil {
		return err
	}
	if _, err := s.w.Write(payload); err != nil {
		return err
	}
	if _, err := s.w.Write([]byte("\n\n")); err != nil {
		return err
	}
	s.flusher.Flush()
	return nil
}
