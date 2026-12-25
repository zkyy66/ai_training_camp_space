package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"

	gatewayv1 "llm_gateway/api/gateway/v1"
	"llm_gateway/internal/biz"
	"llm_gateway/internal/service"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
)

// registerGatewaySSE wires POST /v1/llm/stream onto the Kratos router as a
// native handler. The SSE frames are hand-written `data: {...}\n\n` payloads
// (the same shape as the Python version), so the route is not generated from
// proto: Kratos' generated HTTP binding for a server-streaming RPC does not
// emit that framing.
func registerGatewaySSE(srv *khttp.Server, gateway *service.GatewayService) {
	srv.Route("/").POST("/v1/llm/stream", newLLMStreamHandler(gateway))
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
	InputTokens  int64 `json:"input_tokens"`
	OutputTokens int64 `json:"output_tokens"`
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

func newLLMStreamHandler(gateway *service.GatewayService) khttp.HandlerFunc {
	return func(ctx khttp.Context) error {
		in := new(gatewayv1.LLMRequest)
		if err := ctx.Bind(in); err != nil {
			return err
		}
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
		// Preflight failure (validation, unknown model, unsupported
		// combination, unknown prompt, rate limit, upstream failure before the
		// first delta): no frame has been sent, so the shared error encoder can
		// still render a regular HTTP error with the catalog status code.
		return err
	}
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
				InputTokens:  usage.GetInputTokens(),
				OutputTokens: usage.GetOutputTokens(),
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
