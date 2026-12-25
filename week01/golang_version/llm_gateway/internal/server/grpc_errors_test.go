package server

import (
	"errors"
	"testing"

	"llm_gateway/internal/biz"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestToGRPCError(t *testing.T) {
	t.Run("nil stays nil", func(t *testing.T) {
		if err := toGRPCError(nil); err != nil {
			t.Errorf("toGRPCError(nil) = %v", err)
		}
	})

	t.Run("non gateway error passes through", func(t *testing.T) {
		original := errors.New("boom")
		if got := toGRPCError(original); got != original {
			t.Errorf("toGRPCError = %v, want original error", got)
		}
	})

	cases := []struct {
		name      string
		err       *biz.GatewayError
		wantCode  codes.Code
		wantMeta  map[string]string
		wantFirst string
	}{
		{
			name:      "unknown model maps 400 to InvalidArgument",
			err:       biz.UnknownModel("gpt-4o"),
			wantCode:  codes.InvalidArgument,
			wantMeta:  map[string]string{"code": "unknown_model"},
			wantFirst: "UNKNOWN_MODEL",
		},
		{
			name:      "rate limited maps 429 to ResourceExhausted with retry_after",
			err:       biz.RateLimited("deepseek-v4-pro", 60, 42),
			wantCode:  codes.ResourceExhausted,
			wantMeta:  map[string]string{"code": "rate_limited", "retry_after": "42"},
			wantFirst: "RATE_LIMITED",
		},
		{
			name:      "upstream 502 maps to Unavailable, not Unknown",
			err:       biz.UpstreamServerError("boom"),
			wantCode:  codes.Unavailable,
			wantMeta:  map[string]string{"code": "upstream_server_error"},
			wantFirst: "UPSTREAM_SERVER_ERROR",
		},
		{
			name:      "upstream timeout maps 504 to DeadlineExceeded",
			err:       biz.UpstreamTimeout(),
			wantCode:  codes.DeadlineExceeded,
			wantMeta:  map[string]string{"code": "upstream_timeout"},
			wantFirst: "UPSTREAM_TIMEOUT",
		},
		{
			name:      "adapter not registered maps 503 to Unavailable",
			err:       biz.AdapterNotRegistered(biz.Protocol("custom")),
			wantCode:  codes.Unavailable,
			wantMeta:  map[string]string{"code": "adapter_not_registered"},
			wantFirst: "ADAPTER_NOT_REGISTERED",
		},
		{
			name:      "schema validation failure maps 502 to Unavailable",
			err:       biz.SchemaValidationFailed("missing name"),
			wantCode:  codes.Unavailable,
			wantMeta:  map[string]string{"code": "schema_validation_failed"},
			wantFirst: "SCHEMA_VALIDATION_FAILED",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := toGRPCError(tc.err)
			st, ok := status.FromError(err)
			if !ok {
				t.Fatalf("error is not a gRPC status: %v", err)
			}
			if st.Code() != tc.wantCode {
				t.Errorf("code = %v, want %v", st.Code(), tc.wantCode)
			}
			if st.Message() != tc.err.Message {
				t.Errorf("message = %q, want %q", st.Message(), tc.err.Message)
			}
			details := st.Details()
			if len(details) != 1 {
				t.Fatalf("details = %v, want one ErrorInfo", details)
			}
			info, ok := details[0].(*errdetails.ErrorInfo)
			if !ok {
				t.Fatalf("detail type = %T, want *errdetails.ErrorInfo", details[0])
			}
			if info.Reason != tc.wantFirst {
				t.Errorf("reason = %q, want %q", info.Reason, tc.wantFirst)
			}
			if info.Domain != "gateway.v1" {
				t.Errorf("domain = %q", info.Domain)
			}
			if len(info.Metadata) != len(tc.wantMeta) {
				t.Errorf("metadata = %v, want %v", info.Metadata, tc.wantMeta)
			}
			for key, want := range tc.wantMeta {
				if info.Metadata[key] != want {
					t.Errorf("metadata[%q] = %q, want %q", key, info.Metadata[key], want)
				}
			}
		})
	}
}
