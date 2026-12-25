package server

import (
	gatewayv1 "llm_gateway/api/gateway/v1"
	todov1 "llm_gateway/api/todo/v1"
	"llm_gateway/internal/conf"
	"llm_gateway/internal/service"

	"github.com/go-kratos/kratos/v3/middleware/recovery"
	"github.com/go-kratos/kratos/v3/transport/grpc"
)

// NewGRPCServer new a gRPC server.
func NewGRPCServer(c *conf.Server, todo *service.TodoService, gateway *service.GatewayService) *grpc.Server {
	var opts = []grpc.ServerOption{
		grpc.Middleware(
			recovery.Recovery(),
		),
		// Translate *biz.GatewayError into gRPC statuses with reason metadata
		// (Kratos v3 has no gRPC error encoder option).
		grpc.UnaryInterceptor(gatewayUnaryError),
		grpc.StreamInterceptor(gatewayStreamError),
	}
	if c.Grpc.Network != "" {
		opts = append(opts, grpc.Network(c.Grpc.Network))
	}
	if c.Grpc.Addr != "" {
		opts = append(opts, grpc.Address(c.Grpc.Addr))
	}
	if c.Grpc.Timeout != nil {
		opts = append(opts, grpc.Timeout(c.Grpc.Timeout.AsDuration()))
	}
	srv := grpc.NewServer(opts...)
	todov1.RegisterTodoServiceServer(srv, todo)
	gatewayv1.RegisterGatewayServiceServer(srv, gateway)
	return srv
}
