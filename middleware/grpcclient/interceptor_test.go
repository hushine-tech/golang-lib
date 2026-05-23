package grpcclient

import (
	"context"
	"io"
	"testing"

	elog "github.com/hushine-tech/golang-lib/pkg/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type mockExtLogger struct {
	entries []elog.GRPCExtLogEntry
}

func (m *mockExtLogger) GRPCExt(_ context.Context, entry elog.GRPCExtLogEntry) {
	m.entries = append(m.entries, entry)
}

type panicLogger struct{}

func (p *panicLogger) GRPCExt(_ context.Context, _ elog.GRPCExtLogEntry) {
	panic("logger panic")
}

// --- Unary tests ---

func TestUnaryInterceptor_Success(t *testing.T) {
	logger := &mockExtLogger{}
	interceptor := UnaryClientInterceptor(logger)

	invoker := func(_ context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		return nil
	}

	err := interceptor(context.Background(), "/pkg.Svc/Method", &testReq{Name: "world"}, &testReply{}, &grpc.ClientConn{}, invoker)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(logger.entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(logger.entries))
	}
	e := logger.entries[0]
	if e.Method != "/pkg.Svc/Method" {
		t.Errorf("Method = %q", e.Method)
	}
	if e.StatusCode != 0 {
		t.Errorf("StatusCode = %d, want 0 (OK)", e.StatusCode)
	}
	if e.Error != "" {
		t.Errorf("Error = %q, want empty", e.Error)
	}
	if e.LatencyMs < 0 {
		t.Errorf("LatencyMs = %d, want >= 0", e.LatencyMs)
	}
}

func TestUnaryInterceptor_Error(t *testing.T) {
	logger := &mockExtLogger{}
	interceptor := UnaryClientInterceptor(logger)

	invoker := func(_ context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		return status.Error(codes.NotFound, "not found")
	}

	err := interceptor(context.Background(), "/pkg.Svc/Get", nil, nil, &grpc.ClientConn{}, invoker)
	if err == nil {
		t.Fatal("expected error")
	}

	e := logger.entries[0]
	if e.StatusCode != int(codes.NotFound) {
		t.Errorf("StatusCode = %d, want %d", e.StatusCode, codes.NotFound)
	}
	if e.Error == "" {
		t.Error("Error should not be empty")
	}
}

func TestUnaryInterceptor_ResultUnmodified(t *testing.T) {
	logger := &mockExtLogger{}
	interceptor := UnaryClientInterceptor(logger)

	reply := &testReply{}
	invoker := func(_ context.Context, _ string, _, replyPtr any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		r := replyPtr.(*testReply)
		r.Msg = "hello"
		return nil
	}

	err := interceptor(context.Background(), "/pkg.Svc/Call", nil, reply, &grpc.ClientConn{}, invoker)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if reply.Msg != "hello" {
		t.Errorf("reply.Msg = %q, want hello", reply.Msg)
	}
}

func TestUnaryInterceptor_LoggerPanic(t *testing.T) {
	interceptor := UnaryClientInterceptor(&panicLogger{})

	invoker := func(_ context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		return nil
	}

	err := interceptor(context.Background(), "/pkg.Svc/Call", nil, nil, &grpc.ClientConn{}, invoker)
	if err != nil {
		t.Fatalf("logger panic should not propagate, got: %v", err)
	}
}

// --- Stream tests ---

func TestStreamInterceptor_NormalClose(t *testing.T) {
	logger := &mockExtLogger{}
	interceptor := StreamClientInterceptor(logger)

	ms := &mockClientStream{ctx: context.Background()}
	streamer := func(_ context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		return ms, nil
	}

	stream, err := interceptor(context.Background(), &grpc.StreamDesc{}, &grpc.ClientConn{}, "/pkg.Svc/Stream", streamer)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	stream.SendMsg(&testReq{Name: "first"})
	stream.RecvMsg(&testReply{})
	// EOF triggers log
	ms.recvErr = io.EOF
	stream.RecvMsg(&testReply{})

	if len(logger.entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(logger.entries))
	}
	e := logger.entries[0]
	if e.Method != "/pkg.Svc/Stream" {
		t.Errorf("Method = %q", e.Method)
	}
	if e.StatusCode != 0 {
		t.Errorf("StatusCode = %d, want 0 (OK)", e.StatusCode)
	}
}

func TestStreamInterceptor_Error(t *testing.T) {
	logger := &mockExtLogger{}
	interceptor := StreamClientInterceptor(logger)

	ms := &mockClientStream{
		ctx:     context.Background(),
		recvErr: status.Error(codes.Internal, "stream error"),
	}
	streamer := func(_ context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		return ms, nil
	}

	stream, _ := interceptor(context.Background(), &grpc.StreamDesc{}, &grpc.ClientConn{}, "/pkg.Svc/Stream", streamer)
	stream.RecvMsg(&testReply{})

	if len(logger.entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(logger.entries))
	}
	e := logger.entries[0]
	if e.StatusCode != int(codes.Internal) {
		t.Errorf("StatusCode = %d, want %d", e.StatusCode, codes.Internal)
	}
	if e.Error == "" {
		t.Error("Error should not be empty")
	}
}

func TestStreamInterceptor_CreationError(t *testing.T) {
	logger := &mockExtLogger{}
	interceptor := StreamClientInterceptor(logger)

	streamer := func(_ context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		return nil, status.Error(codes.Unavailable, "connection refused")
	}

	_, err := interceptor(context.Background(), &grpc.StreamDesc{}, &grpc.ClientConn{}, "/pkg.Svc/Stream", streamer)
	if err == nil {
		t.Fatal("expected error")
	}
	if len(logger.entries) != 1 {
		t.Fatalf("expected 1 entry on creation failure, got %d", len(logger.entries))
	}
	if logger.entries[0].StatusCode != int(codes.Unavailable) {
		t.Errorf("StatusCode = %d, want %d", logger.entries[0].StatusCode, codes.Unavailable)
	}
}

// --- helpers ---

type testReq struct {
	Name string `json:"name"`
}

type testReply struct {
	Msg string `json:"msg"`
}

type mockClientStream struct {
	grpc.ClientStream
	ctx     context.Context
	recvErr error
	sendErr error
}

func (m *mockClientStream) Context() context.Context      { return m.ctx }
func (m *mockClientStream) SendMsg(_ any) error            { return m.sendErr }
func (m *mockClientStream) RecvMsg(_ any) error            { return m.recvErr }
func (m *mockClientStream) CloseSend() error               { return nil }
func (m *mockClientStream) Header() (metadata.MD, error)   { return nil, nil }
func (m *mockClientStream) Trailer() metadata.MD           { return nil }

var _ error = (*status.Status)(nil).Err()
