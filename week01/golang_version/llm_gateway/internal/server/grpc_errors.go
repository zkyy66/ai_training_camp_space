package server

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"llm_gateway/internal/biz"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Kratos v3's gRPC server has no error-encoder option, so gateway errors are
// translated by interceptors chained after Kratos' own interceptors (they sit
// closest to the handlers and therefore see the raw service error first).
func gatewayUnaryError(
	ctx context.Context,
	req any,
	_ *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	reply, err := handler(ctx, req)
	return reply, toGRPCError(err)
}

func gatewayStreamError(
	srv any,
	ss grpc.ServerStream,
	_ *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	return toGRPCError(handler(srv, ss))
}

// toGRPCError maps *biz.GatewayError onto a gRPC status. The status message is
// the gateway message, and ErrorInfo carries the ErrorReason enum plus metadata
// {"code","retry_after"}, which is the same shape Kratos' own GRPCStatus()
// produces, so gRPC clients decode it the same way as the HTTP error envelope.
// Any other error is returned unchanged.
//
// The HTTP-status mapping is explicit instead of delegating to Kratos'
// ToGRPCCode because that converter sends 502 (BadGateway) to codes.Unknown;
// upstream failures should reach gRPC clients as Unavailable so they know the
// dependency, not the request, is at fault.
func toGRPCError(err error) error {
	if err == nil {
		return nil
	}
	var gatewayErr *biz.GatewayError
	if !errors.As(err, &gatewayErr) {
		return err
	}
	metadata := map[string]string{"code": gatewayErr.Code}
	if gatewayErr.RetryAfter > 0 {
		metadata["retry_after"] = strconv.Itoa(gatewayErr.RetryAfter)
	}
	statusProto, withDetailsErr := status.New(grpcCodeForHTTP(gatewayErr.HTTPStatus), gatewayErr.Message).
		WithDetails(&errdetails.ErrorInfo{
			Reason:   gatewayErr.Reason.String(),
			Domain:   "gateway.v1",
			Metadata: metadata,
		})
	if withDetailsErr != nil {
		return status.Error(grpcCodeForHTTP(gatewayErr.HTTPStatus), gatewayErr.Message)
	}
	return statusProto.Err()
}

// grpcCodeForHTTP maps the gateway's catalog HTTP statuses to gRPC codes.
func grpcCodeForHTTP(httpStatus int) codes.Code {
	switch httpStatus {
	case http.StatusBadRequest:
		return codes.InvalidArgument
	case http.StatusUnauthorized:
		return codes.Unauthenticated
	case http.StatusForbidden:
		return codes.PermissionDenied
	case http.StatusNotFound:
		return codes.NotFound
	case http.StatusConflict:
		return codes.Aborted
	case http.StatusTooManyRequests:
		return codes.ResourceExhausted
	case http.StatusNotImplemented:
		return codes.Unimplemented
	case http.StatusBadGateway, http.StatusServiceUnavailable:
		return codes.Unavailable
	case http.StatusGatewayTimeout:
		return codes.DeadlineExceeded
	case http.StatusInternalServerError:
		return codes.Internal
	default:
		return codes.Unknown
	}
}
