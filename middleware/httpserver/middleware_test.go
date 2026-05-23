package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	cerrors "github.com/hushine-tech/golang-lib/pkg/errors"
	"github.com/hushine-tech/golang-lib/pkg/errors/codes"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type mockLogger struct {
	entries   []elog.AccessLogEntry
	ctx       context.Context
	fatalMsgs []string
}

func (m *mockLogger) Access(ctx context.Context, entry elog.AccessLogEntry) {
	m.ctx = ctx
	m.entries = append(m.entries, entry)
}

func (m *mockLogger) Fatal(_ context.Context, _ string, msg string) {
	m.fatalMsgs = append(m.fatalMsgs, msg)
}

type panicFatalLogger struct{ mockLogger }

func (p *panicFatalLogger) Fatal(_ context.Context, _ string, _ string) {
	panic("logger fatal panic")
}

func TestMiddleware_BasicGET(t *testing.T) {
	logger := &mockLogger{}
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"ok":true}`))
	}))

	req := httptest.NewRequest(http.MethodGet, "/api/users?page=1", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if len(logger.entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(logger.entries))
	}
	e := logger.entries[0]
	if e.Method != "GET" {
		t.Errorf("Method = %q, want GET", e.Method)
	}
	if e.Path != "/api/users" {
		t.Errorf("Path = %q, want /api/users", e.Path)
	}
	if e.HTTPStatus != 200 {
		t.Errorf("HTTPStatus = %d, want 200", e.HTTPStatus)
	}
	if e.ResponseBody != `{"ok":true}` {
		t.Errorf("ResponseBody = %q", e.ResponseBody)
	}
	if e.LatencyMs < 0 {
		t.Errorf("LatencyMs = %d, want >= 0", e.LatencyMs)
	}
	if e.RequestParams["page"] != "1" {
		t.Errorf("RequestParams[page] = %v, want 1", e.RequestParams["page"])
	}
}

func TestMiddleware_Non2xxStatus(t *testing.T) {
	logger := &mockLogger{}
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
	}))

	req := httptest.NewRequest(http.MethodPost, "/api/orders", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if logger.entries[0].HTTPStatus != 422 {
		t.Errorf("HTTPStatus = %d, want 422", logger.entries[0].HTTPStatus)
	}
}

func TestMiddleware_DefaultStatus200(t *testing.T) {
	logger := &mockLogger{}
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("hello"))
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if logger.entries[0].HTTPStatus != 200 {
		t.Errorf("HTTPStatus = %d, want 200", logger.entries[0].HTTPStatus)
	}
}

func TestMiddleware_NoWriteHeaderNoWrite(t *testing.T) {
	logger := &mockLogger{}
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// handler does nothing
	}))

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if logger.entries[0].HTTPStatus != 200 {
		t.Errorf("HTTPStatus = %d, want 200", logger.entries[0].HTTPStatus)
	}
}

func TestMiddleware_RequestBodyReadableByHandler(t *testing.T) {
	logger := &mockLogger{}
	var handlerBody string
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("handler failed to read body: %v", err)
		}
		handlerBody = string(data)
		w.WriteHeader(http.StatusOK)
	}))

	body := `{"name":"test"}`
	req := httptest.NewRequest(http.MethodPost, "/api/items", strings.NewReader(body))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if handlerBody != body {
		t.Errorf("handler body = %q, want %q", handlerBody, body)
	}
	if logger.entries[0].RequestBody != body {
		t.Errorf("RequestBody = %q, want %q", logger.entries[0].RequestBody, body)
	}
}

func TestMiddleware_LargeBodyTruncated(t *testing.T) {
	logger := &mockLogger{}
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		w.Write(bytes.Repeat([]byte("B"), maxBodyBytes+1000))
	}))

	body := bytes.Repeat([]byte("A"), maxBodyBytes+500)
	req := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	e := logger.entries[0]
	if len(e.RequestBody) != maxBodyBytes {
		t.Errorf("RequestBody len = %d, want %d", len(e.RequestBody), maxBodyBytes)
	}
	if len(e.ResponseBody) != maxBodyBytes {
		t.Errorf("ResponseBody len = %d, want %d", len(e.ResponseBody), maxBodyBytes)
	}
}

func TestMiddleware_SessionIDFromHeader(t *testing.T) {
	logger := &mockLogger{}
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sid := elog.GetSessionID(r.Context())
		if sid != "abc-123" {
			t.Errorf("session ID in handler context = %q, want abc-123", sid)
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Session-ID", "abc-123")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	sid := elog.GetSessionID(logger.ctx)
	if sid != "abc-123" {
		t.Errorf("session ID in logged context = %q, want abc-123", sid)
	}
}

func TestMiddleware_SessionIDGeneratedWhenAbsent(t *testing.T) {
	logger := &mockLogger{}
	var handlerSID string
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerSID = elog.GetSessionID(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/no-session", nil)
	// No X-Session-ID header
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if handlerSID == "" {
		t.Error("handler should have a generated session_id")
	}
	if !elog.HasSessionID(logger.ctx) {
		t.Error("logged context should have session_id")
	}
}

func TestMiddleware_ResponseSentToClient(t *testing.T) {
	logger := &mockLogger{}
	respBody := `{"items":[1,2,3]}`
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(respBody))
	}))

	req := httptest.NewRequest(http.MethodGet, "/api/items", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Body.String() != respBody {
		t.Errorf("client received %q, want %q", rec.Body.String(), respBody)
	}
	if logger.entries[0].ResponseBody != respBody {
		t.Errorf("logged ResponseBody = %q, want %q", logger.entries[0].ResponseBody, respBody)
	}
}

func TestMiddleware_NilLogger(t *testing.T) {
	handler := Middleware(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req) // should not panic
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
}

// --- Panic recovery tests ---

func TestMiddleware_HandlerPanicReturns500(t *testing.T) {
	logger := &mockLogger{}
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("something went wrong")
	}))

	req := httptest.NewRequest(http.MethodGet, "/crash", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var ce cerrors.CommonError
	if err := json.NewDecoder(rec.Body).Decode(&ce); err != nil {
		t.Fatalf("failed to decode JSON body: %v", err)
	}
	if ce.Code != codes.Internal {
		t.Errorf("CommonError.Code = %d, want %d", ce.Code, codes.Internal)
	}
	if ce.HTTPStatus != 500 {
		t.Errorf("CommonError.HTTPStatus = %d, want 500", ce.HTTPStatus)
	}
	if ce.Source != "middleware/httpserver" {
		t.Errorf("CommonError.Source = %q, want middleware/httpserver", ce.Source)
	}
	if len(logger.fatalMsgs) != 1 {
		t.Fatalf("expected 1 Fatal call, got %d", len(logger.fatalMsgs))
	}
	if !strings.Contains(logger.fatalMsgs[0], "something went wrong") {
		t.Errorf("Fatal msg = %q, should contain panic value", logger.fatalMsgs[0])
	}
}

func TestMiddleware_HandlerPanicAfterHeaderWritten(t *testing.T) {
	logger := &mockLogger{}
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("partial"))
		panic("late panic")
	}))

	req := httptest.NewRequest(http.MethodGet, "/partial", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	// Status already written as 200, should NOT be overwritten to 500
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200 (already written)", rec.Code)
	}
	if len(logger.fatalMsgs) != 1 {
		t.Fatalf("expected 1 Fatal call, got %d", len(logger.fatalMsgs))
	}
}

func TestMiddleware_HandlerPanicLoggerPanic(t *testing.T) {
	logger := &panicFatalLogger{}
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("handler boom")
	}))

	req := httptest.NewRequest(http.MethodGet, "/double-panic", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req) // should not crash

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", rec.Code)
	}
}

func TestMiddleware_NilLoggerPanicRecovery(t *testing.T) {
	handler := Middleware(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("nil logger panic")
	}))

	req := httptest.NewRequest(http.MethodGet, "/nil-panic", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req) // should not crash

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", rec.Code)
	}
}

func TestMiddleware_SubsequentRequestAfterPanic(t *testing.T) {
	logger := &mockLogger{}
	callCount := 0
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if callCount == 1 {
			panic("first request panic")
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	}))

	// First request panics
	req1 := httptest.NewRequest(http.MethodGet, "/", nil)
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, req1)

	// Second request should work normally
	req2 := httptest.NewRequest(http.MethodGet, "/", nil)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusOK {
		t.Errorf("second request status = %d, want 200", rec2.Code)
	}
	if rec2.Body.String() != "ok" {
		t.Errorf("second request body = %q, want ok", rec2.Body.String())
	}
}

// TestMiddleware_SpanCreated verifies that an OTel server span is created for
// each incoming HTTP request and that the span name matches the method+path.
func TestMiddleware_SpanCreated(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	otel.SetTracerProvider(tp)
	defer tp.Shutdown(context.Background())

	logger := &mockLogger{}
	handler := Middleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	spans := exp.GetSpans()
	if len(spans) == 0 {
		t.Fatal("expected at least one span, got none")
	}

	found := false
	for _, s := range spans {
		if s.Name == "GET /api/health" {
			found = true
			if !s.SpanContext.IsValid() {
				t.Error("span context is not valid")
			}
		}
	}
	if !found {
		t.Errorf("no span named 'GET /api/health' found; spans: %v", spans)
	}
}
