package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	gatewayv1 "llm_gateway/api/gateway/v1"
	todov1 "llm_gateway/api/todo/v1"
	"llm_gateway/internal/biz"
	"llm_gateway/internal/conf"
	"llm_gateway/internal/service"

	"github.com/go-kratos/kratos/v3/middleware/recovery"
	"github.com/go-kratos/kratos/v3/middleware/validate"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"go.einride.tech/aip/fieldbehavior"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// NewHTTPServer new an HTTP server.
func NewHTTPServer(c *conf.Server, todo *service.TodoService, gateway *service.GatewayService) *khttp.Server {
	var opts = []khttp.ServerOption{
		khttp.Middleware(
			recovery.Recovery(),
			validate.Validator(func(req any) error {
				if msg, ok := req.(proto.Message); ok {
					if err := fieldbehavior.ValidateRequiredFields(msg); err != nil {
						return err
					}
				}
				return nil
			}),
		),
		// Kratos' default JSON codec is encoding/json, which cannot decode
		// google.protobuf.Struct (response_schema) or render google.protobuf.Value
		// (parsed) and ignores json_name. Gateway DTOs are proto messages with
		// snake_case json_name, so the HTTP transport uses protojson on both
		// directions and renders biz.GatewayError in the shared error envelope.
		khttp.RequestDecoder(protoJSONRequestDecoder),
		khttp.ResponseEncoder(protoJSONResponseEncoder),
		khttp.ErrorEncoder(gatewayErrorEncoder),
	}
	if c.Http.Network != "" {
		opts = append(opts, khttp.Network(c.Http.Network))
	}
	if c.Http.Addr != "" {
		opts = append(opts, khttp.Address(c.Http.Addr))
	}
	if c.Http.Timeout != nil {
		opts = append(opts, khttp.Timeout(c.Http.Timeout.AsDuration()))
	} else {
		// Kratos defaults to a 1s server-level timeout, which is far too short
		// for LLM calls and SSE. Omitting the config must disable it, not fall
		// back to the default: per-request deadlines come from
		// LLMRequest.timeout_seconds, passed down to the adapters explicitly.
		opts = append(opts, khttp.Timeout(0))
	}
	srv := khttp.NewServer(opts...)
	todov1.RegisterTodoServiceHTTPServer(srv, todo)
	gatewayv1.RegisterGatewayServiceHTTPServer(srv, gateway)
	// POST /v1/llm/stream needs hand-written `data: {...}` SSE framing, which
	// the generated HTTP bindings do not produce; it is registered directly on
	// the Kratos router and shares the gateway service with gRPC.
	registerGatewaySSE(srv, gateway)
	return srv
}

// protoJSONRequestDecoder decodes request bodies with protojson. Unknown fields
// are rejected (DiscardUnknown=false), mirroring Pydantic's extra="forbid", and
// surface as invalid_request. Non-proto payloads keep the Kratos default path.
func protoJSONRequestDecoder(r *http.Request, v any) error {
	msg, ok := v.(proto.Message)
	if !ok {
		return khttp.DefaultRequestDecoder(r, v)
	}
	data, err := io.ReadAll(r.Body)
	if err != nil {
		return biz.InvalidRequest("读取请求体失败: " + err.Error())
	}
	// Keep the body readable for downstream handlers and middleware.
	r.Body = io.NopCloser(bytes.NewReader(data))
	if len(bytes.TrimSpace(data)) == 0 {
		return nil
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(data, msg); err != nil {
		return biz.InvalidRequest("请求参数不合法: " + err.Error())
	}
	return nil
}

// protoJSONResponseEncoder renders proto responses with protojson. Unpopulated
// fields are emitted so clients see stable keys (for example usage counters at
// zero and parsed: null), matching the Python version's response shape.
//
// Two proto3 JSON quirks are corrected afterwards: 64-bit integers are encoded
// as strings (Python returns numbers), and unset proto3 optional fields are
// omitted (Python returns null). Both fixes are descriptor driven.
func protoJSONResponseEncoder(w http.ResponseWriter, r *http.Request, v any) error {
	msg, ok := v.(proto.Message)
	if !ok {
		return khttp.DefaultResponseEncoder(w, r, v)
	}
	raw, err := (protojson.MarshalOptions{EmitUnpopulated: true}).Marshal(msg)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var doc any
	if err := decoder.Decode(&doc); err != nil {
		return err
	}
	if object, ok := doc.(map[string]any); ok {
		doc = normalizeProtoJSON(msg.ProtoReflect().Descriptor(), object)
	}
	data, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, err = w.Write(data)
	return err
}

// normalizeProtoJSON walks a protojson document alongside its message
// descriptor: 64-bit integer fields become JSON numbers and unset proto3
// optional fields become explicit nulls.
func normalizeProtoJSON(desc protoreflect.MessageDescriptor, doc map[string]any) map[string]any {
	fields := desc.Fields()
	for i := 0; i < fields.Len(); i++ {
		field := fields.Get(i)
		key := field.JSONName()
		raw, present := doc[key]
		if !present {
			if field.HasOptionalKeyword() {
				doc[key] = nil
			}
			continue
		}
		if raw == nil {
			continue
		}
		doc[key] = normalizeFieldValue(field, raw)
	}
	return doc
}

func normalizeFieldValue(field protoreflect.FieldDescriptor, raw any) any {
	switch {
	case field.IsMap():
		object, ok := raw.(map[string]any)
		if !ok {
			return raw
		}
		for key, item := range object {
			object[key] = normalizeSingularValue(field.MapValue(), item)
		}
		return object
	case field.IsList():
		list, ok := raw.([]any)
		if !ok {
			return raw
		}
		for i, item := range list {
			list[i] = normalizeSingularValue(field, item)
		}
		return list
	default:
		return normalizeSingularValue(field, raw)
	}
}

func normalizeSingularValue(field protoreflect.FieldDescriptor, raw any) any {
	if raw == nil {
		return nil
	}
	if is64BitIntKind(field.Kind()) {
		// protojson encodes 64-bit integers as JSON strings.
		if text, ok := raw.(string); ok {
			return json.Number(text)
		}
		return raw
	}
	if field.Kind() == protoreflect.MessageKind || field.Kind() == protoreflect.GroupKind {
		desc := field.Message()
		// Well-known types (Struct, Value, Timestamp, ...) already carry their
		// canonical JSON representation; only gateway messages need fixing.
		if strings.HasPrefix(string(desc.FullName()), "google.protobuf.") {
			return raw
		}
		if object, ok := raw.(map[string]any); ok {
			return normalizeProtoJSON(desc, object)
		}
	}
	return raw
}

func is64BitIntKind(kind protoreflect.Kind) bool {
	switch kind {
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind,
		protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return true
	default:
		return false
	}
}

// gatewayErrorEncoder renders *biz.GatewayError as
// {"detail":{"code":...,"message":...}} with the catalog HTTP status and an
// optional Retry-After header. Any other error keeps Kratos' default encoding
// (used by the Todo sample).
func gatewayErrorEncoder(w http.ResponseWriter, r *http.Request, err error) {
	var gatewayErr *biz.GatewayError
	if !errors.As(err, &gatewayErr) {
		khttp.DefaultErrorEncoder(w, r, err)
		return
	}
	if gatewayErr.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(gatewayErr.RetryAfter))
	}
	body, marshalErr := json.Marshal(map[string]any{
		"detail": map[string]string{
			"code":    gatewayErr.Code,
			"message": gatewayErr.Message,
		},
	})
	if marshalErr != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(gatewayErr.HTTPStatus)
	_, _ = w.Write(body)
}
