package grpc

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"runtime/debug"
	"time"

	cerrors "github.com/hushine-tech/golang-lib/pkg/errors"
	ecodes "github.com/hushine-tech/golang-lib/pkg/errors/codes"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

var sensitiveRequestMethods = map[string]struct{}{
	"/account.v1.AccountService/CreateUser":         {},
	"/account.v1.AccountService/VerifyUserPassword": {},
}

type grpcAccessLogger interface {
	GRPCAccess(ctx context.Context, entry elog.GRPCAccessLogEntry)
	Fatal(ctx context.Context, logType string, msg string)
}

// grpcMetadataCarrier adapts gRPC incoming metadata as an OTel TextMapCarrier
// so that the W3C traceparent propagated by callers can be extracted.
type grpcMetadataCarrier metadata.MD

func (c grpcMetadataCarrier) Get(key string) string {
	vals := metadata.MD(c).Get(key)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

func (c grpcMetadataCarrier) Set(key, val string) { metadata.MD(c).Set(key, val) }

func (c grpcMetadataCarrier) Keys() []string {
	out := make([]string, 0, len(c))
	for k := range c {
		out = append(out, k)
	}
	return out
}

func UnaryServerInterceptor(logger grpcAccessLogger) grpc.UnaryServerInterceptor {
	tracer := otel.Tracer("middleware/grpc")
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, retErr error) {
		start := time.Now()

		// Extract or generate session_id from incoming metadata
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if vals := md.Get("x-session-id"); len(vals) > 0 && vals[0] != "" {
				ctx = elog.WithSessionID(ctx, vals[0])
			} else {
				ctx = elog.WithSessionID(ctx, "")
			}

			// Extract parent trace context carried via W3C traceparent in metadata.
			ctx = otel.GetTextMapPropagator().Extract(ctx, grpcMetadataCarrier(md))
		} else {
			ctx = elog.WithSessionID(ctx, "")
		}

		// Create a server span. If a parent span was extracted above, this span
		// will be a child of it; otherwise it becomes a new root span.
		method := ""
		if info != nil {
			method = info.FullMethod
		}
		ctx, span := tracer.Start(ctx, method)
		defer span.End()

		defer func() {
			if rv := recover(); rv != nil {
				msg := fmt.Sprintf("grpc handler panic: %v\n%s", rv, debug.Stack())
				logPanic(ctx, logger, msg)
				ce := &cerrors.CommonError{
					Code:       ecodes.Internal,
					Message:    fmt.Sprintf("grpc handler panic: %v", rv),
					Source:     "middleware/grpc",
					HTTPStatus: 500,
				}
				resp = nil
				retErr = cerrors.ToGRPCStatus(ce).Err()
			}
		}()

		resp, retErr = handler(ctx, req)

		st := status.Convert(retErr)
		entry := elog.GRPCAccessLogEntry{
			Method:        method,
			ClientIP:      clientIPFromContext(ctx),
			LatencyMs:     time.Since(start).Milliseconds(),
			StatusCode:    int(st.Code()),
			Error:         errorText(retErr),
			RequestParams: requestParamsForLog(method, req),
			Response:      toMap(resp),
		}

		if logger != nil {
			logger.GRPCAccess(ctx, entry)
		}

		return resp, retErr
	}
}

func StreamServerInterceptor(logger grpcAccessLogger) grpc.StreamServerInterceptor {
	tracer := otel.Tracer("middleware/grpc")
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (retErr error) {
		start := time.Now()
		ctx := stream.Context()
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if vals := md.Get("x-session-id"); len(vals) > 0 && vals[0] != "" {
				ctx = elog.WithSessionID(ctx, vals[0])
			} else {
				ctx = elog.WithSessionID(ctx, "")
			}
			ctx = otel.GetTextMapPropagator().Extract(ctx, grpcMetadataCarrier(md))
		} else {
			ctx = elog.WithSessionID(ctx, "")
		}

		method := ""
		if info != nil {
			method = info.FullMethod
		}
		ctx, span := tracer.Start(ctx, method)
		defer span.End()
		wrapped := &contextServerStream{ServerStream: stream, ctx: ctx}

		defer func() {
			if rv := recover(); rv != nil {
				msg := fmt.Sprintf("grpc stream handler panic: %v\n%s", rv, debug.Stack())
				logPanic(ctx, logger, msg)
				ce := &cerrors.CommonError{
					Code:       ecodes.Internal,
					Message:    fmt.Sprintf("grpc stream handler panic: %v", rv),
					Source:     "middleware/grpc",
					HTTPStatus: 500,
				}
				retErr = cerrors.ToGRPCStatus(ce).Err()
			}

			st := status.Convert(retErr)
			entry := elog.GRPCAccessLogEntry{
				Method:        method,
				ClientIP:      clientIPFromContext(ctx),
				LatencyMs:     time.Since(start).Milliseconds(),
				StatusCode:    int(st.Code()),
				Error:         errorText(retErr),
				RequestParams: map[string]any{},
				Response:      map[string]any{},
			}
			if logger != nil {
				logger.GRPCAccess(ctx, entry)
			}
		}()

		return handler(srv, wrapped)
	}
}

type contextServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *contextServerStream) Context() context.Context {
	return s.ctx
}

func requestParamsForLog(method string, req any) map[string]any {
	if _, ok := sensitiveRequestMethods[method]; ok {
		return map[string]any{"redacted": true}
	}
	return toMap(req)
}

func logPanic(ctx context.Context, logger grpcAccessLogger, msg string) {
	if logger != nil {
		func() {
			defer func() {
				if r := recover(); r != nil {
					fmt.Fprintf(os.Stderr, "[middleware] logger panic during panic handling: %v\n", r)
				}
			}()
			logger.Fatal(ctx, "system", msg)
		}()
		return
	}
	fmt.Fprintf(os.Stderr, "[middleware] %s\n", msg)
}

func clientIPFromContext(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.Addr == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(p.Addr.String())
	if err != nil {
		return p.Addr.String()
	}
	return host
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

	return map[string]any{"raw": fmt.Sprintf("%v", v)}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
