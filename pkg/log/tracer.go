package log

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// InitTracer initialises OpenTelemetry tracing from a log config file.
// It reads cfg.Tracing and sets up a global TracerProvider.
// Returns a shutdown function that must be called on service exit.
// When tracing is disabled or endpoint is empty, a noop provider is used.
func InitTracer(configPath string) (shutdown func(context.Context) error, err error) {
	cfg, err := LoadConfig(configPath)
	if err != nil {
		return noopShutdown, fmt.Errorf("InitTracer: load config: %w", err)
	}
	return initTracerFromConfig(cfg.Tracing)
}

// InitTracerFromConfig initialises tracing directly from a TracingConfig.
func InitTracerFromConfig(cfg TracingConfig) (shutdown func(context.Context) error, err error) {
	return initTracerFromConfig(cfg)
}

func initTracerFromConfig(cfg TracingConfig) (func(context.Context) error, error) {
	// Always register the W3C TraceContext propagator so that traceparent headers
	// are injected / extracted regardless of whether tracing is fully enabled.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	if !cfg.Enabled || cfg.Endpoint == "" {
		otel.SetTracerProvider(noop.NewTracerProvider())
		return noopShutdown, nil
	}

	serviceName := cfg.ServiceName
	if serviceName == "" {
		serviceName = "unknown-service"
	}

	exp, err := otlptracehttp.New(
		context.Background(),
		otlptracehttp.WithEndpointURL(cfg.Endpoint),
		otlptracehttp.WithInsecure(),
	)
	if err != nil {
		return noopShutdown, fmt.Errorf("InitTracer: create OTLP exporter: %w", err)
	}

	// Build a schemaless resource so it can coexist with `resource.Default()`
	// whose SchemaURL comes from whichever `semconv` version the OTel SDK
	// ships with (varies by version). Merging pinned `semconv.SchemaURL` with
	// the default's newer SchemaURL fails with a "conflicting Schema URL"
	// error that silently disables tracing for the whole process. We only
	// need ServiceName on the resource; no schema needed.
	res, err := resource.Merge(
		resource.Default(),
		resource.NewSchemaless(
			semconv.ServiceName(serviceName),
		),
	)
	if err != nil {
		return noopShutdown, fmt.Errorf("InitTracer: create resource: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
	)

	otel.SetTracerProvider(tp)

	return tp.Shutdown, nil
}

// noopShutdown is a no-op shutdown function for when tracing is disabled.
func noopShutdown(_ context.Context) error { return nil }

// SpanFromContext extracts trace_id and span_id from the current OTel span in ctx.
// Returns empty strings when no active span exists (noop or uninitialised).
func SpanFromContext(ctx context.Context) (traceID, spanID string) {
	if ctx == nil {
		return "", ""
	}
	sc := trace.SpanFromContext(ctx).SpanContext()
	if !sc.IsValid() {
		return "", ""
	}
	return sc.TraceID().String(), sc.SpanID().String()
}
