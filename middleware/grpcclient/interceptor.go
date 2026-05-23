package grpcclient

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	cerrors "github.com/hushine-tech/golang-lib/pkg/errors"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type grpcExtLogger interface {
	GRPCExt(ctx context.Context, entry elog.GRPCExtLogEntry)
}

func UnaryClientInterceptor(logger grpcExtLogger) grpc.UnaryClientInterceptor {
	tracer := otel.Tracer("middleware/grpcclient")
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx = propagateSessionID(ctx)

		// Create a client span and inject trace context into outgoing metadata.
		ctx, span := tracer.Start(ctx, method)
		defer span.End()
		ctx = injectTraceToMetadata(ctx)

		start := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)

		if logger != nil {
			logCall(logger, ctx, method, cc.Target(), start, req, reply, err)
		}

		return convertGRPCError(err)
	}
}

func StreamClientInterceptor(logger grpcExtLogger) grpc.StreamClientInterceptor {
	tracer := otel.Tracer("middleware/grpcclient")
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		ctx = propagateSessionID(ctx)
		ctx, span := tracer.Start(ctx, method)
		defer span.End()
		ctx = injectTraceToMetadata(ctx)

		start := time.Now()
		stream, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil {
			if logger != nil {
				logCall(logger, ctx, method, cc.Target(), start, nil, nil, err)
			}
			return stream, convertGRPCError(err)
		}

		return &loggingClientStream{
			ClientStream: stream,
			logger:       logger,
			method:       method,
			target:       cc.Target(),
			start:        start,
		}, nil
	}
}

type loggingClientStream struct {
	grpc.ClientStream
	logger   grpcExtLogger
	method   string
	target   string
	start    time.Time
	logOnce  sync.Once

	mu        sync.Mutex
	firstSend any
	firstRecv any
	hasSend   bool
	hasRecv   bool
}

func (s *loggingClientStream) SendMsg(m any) error {
	s.mu.Lock()
	if !s.hasSend {
		s.firstSend = m
		s.hasSend = true
	}
	s.mu.Unlock()
	return s.ClientStream.SendMsg(m)
}

func (s *loggingClientStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err == nil {
		s.mu.Lock()
		if !s.hasRecv {
			s.firstRecv = m
			s.hasRecv = true
		}
		s.mu.Unlock()
	}
	if err != nil {
		var callErr error
		if err != io.EOF {
			callErr = err
		}
		s.writeLog(callErr)
		// Convert non-EOF gRPC errors to CommonError, consistent with unary
		if err != io.EOF {
			return convertGRPCError(err)
		}
	}
	return err
}

func (s *loggingClientStream) CloseSend() error {
	return s.ClientStream.CloseSend()
}

func (s *loggingClientStream) writeLog(callErr error) {
	if s.logger == nil {
		return
	}
	s.logOnce.Do(func() {
		s.mu.Lock()
		send, recv := s.firstSend, s.firstRecv
		s.mu.Unlock()
		logCall(s.logger, s.ClientStream.Context(), s.method, s.target, s.start, send, recv, callErr)
	})
}

func logCall(logger grpcExtLogger, ctx context.Context, method, target string, start time.Time, req, reply any, err error) {
	defer func() { recover() }()

	st := status.Convert(err)
	entry := elog.GRPCExtLogEntry{
		Method:        method,
		TargetService: target,
		LatencyMs:     time.Since(start).Milliseconds(),
		StatusCode:    int(st.Code()),
		Error:         errorText(err),
		RequestParams: toMap(req),
		Response:      toMap(reply),
	}
	logger.GRPCExt(ctx, entry)
}

func toMap(v any) map[string]any {
	if v == nil {
		return map[string]any{}
	}
	data, err := json.Marshal(v)
	if err == nil {
		out := map[string]any{}
		if err := json.Unmarshal(data, &out); err == nil {
			return out
		}
	}
	return map[string]any{"raw": fmt.Sprintf("%+v", v)}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// propagateSessionID appends session_id to outgoing gRPC metadata if present in context.
func propagateSessionID(ctx context.Context) context.Context {
	if elog.HasSessionID(ctx) {
		ctx = metadata.AppendToOutgoingContext(ctx, "x-session-id", elog.GetSessionID(ctx))
	}
	return ctx
}

// outgoingMetadataCarrier is an OTel TextMapCarrier that writes into gRPC outgoing metadata.
type outgoingMetadataCarrier struct {
	md metadata.MD
}

func (c outgoingMetadataCarrier) Get(key string) string {
	vals := c.md.Get(key)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

func (c outgoingMetadataCarrier) Set(key, val string) { c.md.Set(key, val) }

func (c outgoingMetadataCarrier) Keys() []string {
	out := make([]string, 0, len(c.md))
	for k := range c.md {
		out = append(out, k)
	}
	return out
}

// injectTraceToMetadata injects the current span's W3C traceparent into
// outgoing gRPC metadata so downstream services can continue the trace.
func injectTraceToMetadata(ctx context.Context) context.Context {
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		md = metadata.MD{}
	} else {
		md = md.Copy()
	}
	otel.GetTextMapPropagator().Inject(ctx, outgoingMetadataCarrier{md: md})
	return metadata.NewOutgoingContext(ctx, md)
}

// convertGRPCError converts a gRPC status error to a CommonError.
// Returns nil if err is nil, and passes through non-gRPC errors as-is.
func convertGRPCError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() == codes.OK {
		return err
	}
	return cerrors.FromGRPCStatus(st)
}
