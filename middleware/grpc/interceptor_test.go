package grpc

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	cerrors "github.com/hushine-tech/golang-lib/pkg/errors"
	ecodes "github.com/hushine-tech/golang-lib/pkg/errors/codes"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
	basegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type captureGRPCLogger struct {
	entries   []elog.GRPCAccessLogEntry
	fatalMsgs []string
}

func (l *captureGRPCLogger) GRPCAccess(_ context.Context, entry elog.GRPCAccessLogEntry) {
	l.entries = append(l.entries, entry)
}

func (l *captureGRPCLogger) Fatal(_ context.Context, _ string, msg string) {
	l.fatalMsgs = append(l.fatalMsgs, msg)
}

type panicFatalGRPCLogger struct{ captureGRPCLogger }

func (p *panicFatalGRPCLogger) Fatal(_ context.Context, _ string, _ string) {
	panic("logger fatal panic")
}

type testAddr string

func (a testAddr) Network() string { return "tcp" }
func (a testAddr) String() string  { return string(a) }

func TestUnaryServerInterceptorSuccess(t *testing.T) {
	logger := &captureGRPCLogger{}
	interceptor := UnaryServerInterceptor(logger)

	ctx := peer.NewContext(context.Background(), &peer.Peer{Addr: testAddr("127.0.0.1:50051")})
	info := &basegrpc.UnaryServerInfo{FullMethod: "/binance.Trade/PlaceOrder"}
	req := map[string]any{"symbol": "BTCUSDT"}
	handler := func(_ context.Context, _ any) (any, error) {
		return map[string]any{"ok": true}, nil
	}

	resp, err := interceptor(ctx, req, info, handler)
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if resp == nil {
		t.Fatal("expected response")
	}
	if len(logger.entries) != 1 {
		t.Fatalf("expected 1 log entry, got %d", len(logger.entries))
	}

	e := logger.entries[0]
	if e.Method != "/binance.Trade/PlaceOrder" {
		t.Fatalf("unexpected method: %s", e.Method)
	}
	if e.ClientIP != "127.0.0.1" {
		t.Fatalf("unexpected client ip: %s", e.ClientIP)
	}
	if e.StatusCode != int(codes.OK) {
		t.Fatalf("unexpected status code: %d", e.StatusCode)
	}
	if e.Error != "" {
		t.Fatalf("expected empty error, got %s", e.Error)
	}
	if e.RequestParams["symbol"] != "BTCUSDT" {
		t.Fatalf("unexpected request map: %+v", e.RequestParams)
	}
}

func TestUnaryServerInterceptorFailure(t *testing.T) {
	logger := &captureGRPCLogger{}
	interceptor := UnaryServerInterceptor(logger)

	info := &basegrpc.UnaryServerInfo{FullMethod: "/binance.Trade/PlaceOrder"}
	handlerErr := status.Error(codes.DeadlineExceeded, "upstream timeout")

	_, err := interceptor(context.Background(), struct{ A int }{A: 1}, info, func(_ context.Context, _ any) (any, error) {
		return nil, handlerErr
	})
	if !errors.Is(err, handlerErr) {
		t.Fatalf("expected original handler error, got %v", err)
	}
	if len(logger.entries) != 1 {
		t.Fatalf("expected 1 log entry, got %d", len(logger.entries))
	}
	if logger.entries[0].StatusCode != int(codes.DeadlineExceeded) {
		t.Fatalf("unexpected status code: %d", logger.entries[0].StatusCode)
	}
	if logger.entries[0].Error == "" {
		t.Fatal("expected error text")
	}
}

func TestUnaryServerInterceptorRedactsSensitiveRequests(t *testing.T) {
	logger := &captureGRPCLogger{}
	interceptor := UnaryServerInterceptor(logger)

	info := &basegrpc.UnaryServerInfo{FullMethod: "/account.v1.AccountService/CreateUser"}
	req := map[string]any{"username": "alice", "password": "top-secret"}

	_, err := interceptor(context.Background(), req, info, func(_ context.Context, _ any) (any, error) {
		return map[string]any{"ok": true}, nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(logger.entries) != 1 {
		t.Fatalf("expected 1 log entry, got %d", len(logger.entries))
	}
	entry := logger.entries[0]
	if entry.RequestParams["redacted"] != true {
		t.Fatalf("expected redacted request params, got %+v", entry.RequestParams)
	}
	if _, ok := entry.RequestParams["password"]; ok {
		t.Fatalf("password leaked in request params: %+v", entry.RequestParams)
	}
}

// --- Panic recovery tests ---

func TestUnaryServerInterceptor_HandlerPanicReturnsInternal(t *testing.T) {
	logger := &captureGRPCLogger{}
	interceptor := UnaryServerInterceptor(logger)

	info := &basegrpc.UnaryServerInfo{FullMethod: "/pkg.Svc/Crash"}
	_, err := interceptor(context.Background(), nil, info, func(_ context.Context, _ any) (any, error) {
		panic("db nil pointer")
	})

	if err == nil {
		t.Fatal("expected error")
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Internal {
		t.Errorf("expected codes.Internal, got %v", err)
	}
	// Verify embedded CommonError can be extracted
	ce := cerrors.FromGRPCStatus(st)
	if ce == nil {
		t.Fatal("expected CommonError in gRPC status details")
	}
	if ce.Code != ecodes.Internal {
		t.Errorf("CommonError.Code = %d, want %d", ce.Code, ecodes.Internal)
	}
	if ce.Source != "middleware/grpc" {
		t.Errorf("CommonError.Source = %q, want middleware/grpc", ce.Source)
	}
	if len(logger.fatalMsgs) != 1 {
		t.Fatalf("expected 1 Fatal call, got %d", len(logger.fatalMsgs))
	}
	if !strings.Contains(logger.fatalMsgs[0], "db nil pointer") {
		t.Errorf("Fatal msg = %q, should contain panic value", logger.fatalMsgs[0])
	}
}

func TestUnaryServerInterceptor_HandlerPanicLoggerPanic(t *testing.T) {
	logger := &panicFatalGRPCLogger{}
	interceptor := UnaryServerInterceptor(logger)

	info := &basegrpc.UnaryServerInfo{FullMethod: "/pkg.Svc/Crash"}
	_, err := interceptor(context.Background(), nil, info, func(_ context.Context, _ any) (any, error) {
		panic("handler boom")
	})

	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Internal {
		t.Errorf("expected codes.Internal, got %v", st.Code())
	}
}

func TestUnaryServerInterceptor_NilLoggerPanicRecovery(t *testing.T) {
	interceptor := UnaryServerInterceptor(nil)

	info := &basegrpc.UnaryServerInfo{FullMethod: "/pkg.Svc/Crash"}
	_, err := interceptor(context.Background(), nil, info, func(_ context.Context, _ any) (any, error) {
		panic("nil logger panic")
	})

	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Internal {
		t.Errorf("expected codes.Internal, got %v", st.Code())
	}
}

var _ net.Addr = testAddr("")
