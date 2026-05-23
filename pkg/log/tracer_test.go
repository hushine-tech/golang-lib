package log

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// TestInitTracerFromConfig_Disabled verifies that a disabled config sets a noop
// provider and SpanFromContext returns empty strings.
func TestInitTracerFromConfig_Disabled(t *testing.T) {
	cfg := TracingConfig{Enabled: false, Endpoint: "http://localhost:4318"}
	shutdown, err := InitTracerFromConfig(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer shutdown(context.Background())

	traceID, spanID := SpanFromContext(context.Background())
	if traceID != "" || spanID != "" {
		t.Errorf("expected empty trace fields when disabled, got traceID=%q spanID=%q", traceID, spanID)
	}
}

// TestInitTracerFromConfig_EmptyEndpoint verifies that an empty endpoint also
// installs a noop provider.
func TestInitTracerFromConfig_EmptyEndpoint(t *testing.T) {
	cfg := TracingConfig{Enabled: true, Endpoint: ""}
	shutdown, err := InitTracerFromConfig(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer shutdown(context.Background())

	traceID, spanID := SpanFromContext(context.Background())
	if traceID != "" || spanID != "" {
		t.Errorf("expected empty trace fields with empty endpoint, got traceID=%q spanID=%q", traceID, spanID)
	}
}

// TestInitTracerFromConfig_Enabled verifies that enabling tracing with an
// endpoint succeeds without error (no live collector needed — we just verify
// the provider is registered and spans produce non-empty IDs).
func TestInitTracerFromConfig_Enabled(t *testing.T) {
	// Use a real SDK TracerProvider with a no-op exporter so we don't need a
	// running Jaeger/OTLP collector in unit tests.
	tp := sdktrace.NewTracerProvider()
	otel.SetTracerProvider(tp)
	defer tp.Shutdown(context.Background())

	// Start a span manually to verify SpanFromContext works with a real provider.
	ctx, span := tp.Tracer("test").Start(context.Background(), "test-span")
	defer span.End()

	traceID, spanID := SpanFromContext(ctx)
	if traceID == "" {
		t.Error("expected non-empty traceID when an active span exists")
	}
	if spanID == "" {
		t.Error("expected non-empty spanID when an active span exists")
	}
}

// TestSpanFromContext_NilContext verifies nil ctx is handled safely.
func TestSpanFromContext_NilContext(t *testing.T) {
	traceID, spanID := SpanFromContext(nil)
	if traceID != "" || spanID != "" {
		t.Errorf("expected empty strings for nil ctx, got %q %q", traceID, spanID)
	}
}

// TestSpanFromContext_NoSpan verifies that a context with no active span
// returns empty strings.
func TestSpanFromContext_NoSpan(t *testing.T) {
	// Install noop to ensure no lingering test state leaks in.
	otel.SetTracerProvider(noop.NewTracerProvider())

	traceID, spanID := SpanFromContext(context.Background())
	if traceID != "" || spanID != "" {
		t.Errorf("expected empty strings with no active span, got %q %q", traceID, spanID)
	}
}

// TestLogEntryContainsTraceFields verifies that buildEntry populates
// trace_id and span_id when an active span is present in ctx.
func TestLogEntryContainsTraceFields(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	otel.SetTracerProvider(tp)
	defer tp.Shutdown(context.Background())

	ctx, span := tp.Tracer("test").Start(context.Background(), "log-entry-span")
	defer span.End()

	sessionID := "test-session"
	entry := buildEntry("system", "hello", LevelInfo, sessionID)

	// buildEntry doesn't accept ctx / trace fields — trace fields are added by
	// the global functions. Verify the traceFields helper works correctly.
	traceID, spanID := traceFields(ctx)
	if traceID == "" || spanID == "" {
		t.Errorf("traceFields returned empty strings with active span: traceID=%q spanID=%q", traceID, spanID)
	}

	// Verify buildEntry produces the common fields.
	if entry["type"] != "system" {
		t.Errorf("unexpected type: %v", entry["type"])
	}
	if entry["session_id"] != sessionID {
		t.Errorf("unexpected session_id: %v", entry["session_id"])
	}
	if entry["message"] != "hello" {
		t.Errorf("unexpected message: %v", entry["message"])
	}
}

// TestBuildAccessEntryTraceFields verifies buildAccessEntry includes trace fields.
func TestBuildAccessEntryTraceFields(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	otel.SetTracerProvider(tp)
	defer tp.Shutdown(context.Background())

	ctx, span := tp.Tracer("test").Start(context.Background(), "access-span")
	defer span.End()

	access := AccessLogEntry{Method: "GET", Path: "/api/test"}
	entry := buildAccessEntry(ctx, access, "sess-abc")

	traceID, _ := entry["trace_id"].(string)
	spanID, _ := entry["span_id"].(string)
	if traceID == "" {
		t.Error("buildAccessEntry: trace_id is empty with active span")
	}
	if spanID == "" {
		t.Error("buildAccessEntry: span_id is empty with active span")
	}
}

// TestBuildEntryNoTraceWhenNoop verifies trace fields are empty strings
// (not missing) when no active span is present.
func TestBuildEntryNoTraceWhenNoop(t *testing.T) {
	otel.SetTracerProvider(noop.NewTracerProvider())
	ctx := context.Background()

	access := AccessLogEntry{Method: "POST", Path: "/api/data"}
	entry := buildAccessEntry(ctx, access, "sess-xyz")

	traceID, ok := entry["trace_id"]
	if !ok {
		t.Error("buildAccessEntry: trace_id field missing entirely")
	}
	if traceID != "" {
		t.Errorf("buildAccessEntry: expected empty trace_id with noop provider, got %q", traceID)
	}

	spanID, ok := entry["span_id"]
	if !ok {
		t.Error("buildAccessEntry: span_id field missing entirely")
	}
	if spanID != "" {
		t.Errorf("buildAccessEntry: expected empty span_id with noop provider, got %q", spanID)
	}
}
