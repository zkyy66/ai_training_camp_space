package server

import (
	"context"
	"testing"
	"time"

	gatewayv1 "llm_gateway/api/gateway/v1"
	"llm_gateway/internal/biz"
	"llm_gateway/internal/conf"
	"llm_gateway/internal/service"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestGRPCGatewayErrorMapping(t *testing.T) {
	provider := &httpTestProvider{
		completeFn: func(context.Context, *biz.CompletionRequest) (*biz.Completion, error) {
			return nil, biz.UpstreamServerError("upstream boom")
		},
	}
	svc := newTestGatewayService(t, provider, nil)
	srv := NewGRPCServer(&conf.Server{Grpc: &conf.Server_GRPC{Network: "tcp", Addr: "127.0.0.1:0"}}, &service.TodoService{}, svc)

	endpoint, err := srv.Endpoint()
	if err != nil {
		t.Fatalf("grpc endpoint: %v", err)
	}
	go func() { _ = srv.Start(context.Background()) }()
	defer func() { _ = srv.Stop(context.Background()) }()

	conn, err := grpc.NewClient(endpoint.Host, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial grpc: %v", err)
	}
	defer conn.Close()
	client := gatewayv1.NewGatewayServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Validation error from decodeLLMRequest (before any upstream call).
	_, err = client.CreateLLMResponse(ctx, &gatewayv1.LLMRequest{
		Model:    "gpt-4o",
		Messages: []*gatewayv1.PromptMessage{{Role: "user", Content: "hi"}},
	})
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("unexpected error type: %v", err)
	}
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("code = %v, want InvalidArgument (err=%v)", st.Code(), err)
	}
	info := errorInfoFromStatus(t, st)
	if info.Reason != "UNKNOWN_MODEL" || info.Metadata["code"] != "unknown_model" {
		t.Errorf("error info = %v", info)
	}

	// Upstream 502 must surface as Unavailable (not Unknown) with reason.
	_, err = client.CreateLLMResponse(ctx, &gatewayv1.LLMRequest{
		Model:    "deepseek-v4-pro",
		Messages: []*gatewayv1.PromptMessage{{Role: "user", Content: "hi"}},
	})
	st, ok = status.FromError(err)
	if !ok {
		t.Fatalf("unexpected error type: %v", err)
	}
	if st.Code() != codes.Unavailable {
		t.Fatalf("code = %v, want Unavailable (err=%v)", st.Code(), err)
	}
	info = errorInfoFromStatus(t, st)
	if info.Reason != "UPSTREAM_SERVER_ERROR" || info.Metadata["code"] != "upstream_server_error" {
		t.Errorf("error info = %v", info)
	}

	// StreamLLM stream interceptor does the same translation.
	stream, err := client.StreamLLM(ctx, &gatewayv1.LLMRequest{
		Model:    "gpt-4o",
		Messages: []*gatewayv1.PromptMessage{{Role: "user", Content: "hi"}},
	})
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if _, err := stream.Recv(); err != nil {
		st, ok = status.FromError(err)
		if !ok || st.Code() != codes.InvalidArgument {
			t.Fatalf("stream error = %v, want InvalidArgument", err)
		}
		info = errorInfoFromStatus(t, st)
		if info.Reason != "UNKNOWN_MODEL" {
			t.Errorf("stream error info = %v", info)
		}
	} else {
		t.Fatal("stream unexpectedly returned a message")
	}

	// Unary success path is unaffected: ListTraces returns through the same chain.
	if _, err := client.ListTraces(ctx, &gatewayv1.ListTracesRequest{}); err != nil {
		t.Errorf("ListTraces over gRPC: %v", err)
	}
}

func errorInfoFromStatus(t *testing.T, st *status.Status) *errdetails.ErrorInfo {
	t.Helper()
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info
		}
	}
	t.Fatalf("status %v carries no ErrorInfo detail", st)
	return nil
}
