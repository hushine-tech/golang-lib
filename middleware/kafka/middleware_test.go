package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/IBM/sarama"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type fakeProducer struct {
	partition int32
	offset    int64
	err       error
}

func (p *fakeProducer) SendMessage(_ *sarama.ProducerMessage) (partition int32, offset int64, err error) {
	return p.partition, p.offset, p.err
}
func (p *fakeProducer) SendMessages(_ []*sarama.ProducerMessage) error { return nil }
func (p *fakeProducer) Close() error                                    { return nil }
func (p *fakeProducer) TxnStatus() sarama.ProducerTxnStatusFlag         { return sarama.ProducerTxnFlagReady }
func (p *fakeProducer) IsTransactional() bool                           { return false }
func (p *fakeProducer) BeginTxn() error                                 { return nil }
func (p *fakeProducer) CommitTxn() error                                { return nil }
func (p *fakeProducer) AbortTxn() error                                 { return nil }
func (p *fakeProducer) AddOffsetsToTxn(_ map[string][]*sarama.PartitionOffsetMetadata, _ string) error {
	return nil
}
func (p *fakeProducer) AddMessageToTxn(_ *sarama.ConsumerMessage, _ string, _ *string) error {
	return nil
}

type captureLogger struct {
	entries []elog.KafkaSentLogEntry
}

func (l *captureLogger) KafkaSent(_ context.Context, entry elog.KafkaSentLogEntry) {
	l.entries = append(l.entries, entry)
}

func TestKafkaProducerMiddlewareSendSuccess(t *testing.T) {
	logger := &captureLogger{}
	mw := NewKafkaProducerMiddleware(&fakeProducer{partition: 2, offset: 33}, logger)

	err := mw.Send(context.Background(), "orders", []byte("k1"), []byte(`{"symbol":"BTCUSDT"}`))
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}

	if len(logger.entries) != 1 {
		t.Fatalf("expected 1 log entry, got %d", len(logger.entries))
	}
	e := logger.entries[0]
	if e.Topic != "orders" || e.Partition != 2 || e.Offset != 33 {
		t.Fatalf("unexpected kafka metadata: %+v", e)
	}
	if e.MessageSize != len([]byte(`{"symbol":"BTCUSDT"}`)) {
		t.Fatalf("unexpected message_size: %d", e.MessageSize)
	}
}

func TestKafkaProducerMiddlewareSendErrorStillLogs(t *testing.T) {
	logger := &captureLogger{}
	mw := NewKafkaProducerMiddleware(&fakeProducer{err: errors.New("broker down")}, logger)

	err := mw.Send(context.Background(), "orders", nil, []byte("raw-payload"))
	if err == nil {
		t.Fatal("expected send error")
	}
	if len(logger.entries) != 1 {
		t.Fatalf("expected 1 log entry, got %d", len(logger.entries))
	}
	if logger.entries[0].Data["error"] != "broker down" {
		t.Fatalf("expected error in data, got %v", logger.entries[0].Data["error"])
	}
}

// captureProducer records the headers of the last sent message so we can
// verify trace context injection.
type captureProducer struct {
	fakeProducer
	lastHeaders []sarama.RecordHeader
}

func (p *captureProducer) SendMessage(msg *sarama.ProducerMessage) (int32, int64, error) {
	p.lastHeaders = msg.Headers
	return 0, 0, nil
}

// TestKafkaSpanCreatedAndInjected verifies that a producer span is created and
// that the W3C traceparent is injected into the Kafka message headers.
func TestKafkaSpanCreatedAndInjected(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}))
	defer tp.Shutdown(context.Background())

	prod := &captureProducer{}
	logger := &captureLogger{}
	mw := NewKafkaProducerMiddleware(prod, logger)

	err := mw.Send(context.Background(), "market-data", nil, []byte(`{}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	spans := exp.GetSpans()
	if len(spans) == 0 {
		t.Fatal("expected at least one span")
	}

	found := false
	for _, s := range spans {
		if s.Name == "Kafka Produce market-data" {
			found = true
		}
	}
	if !found {
		t.Errorf("no span named 'Kafka Produce market-data'; spans: %v", spans)
	}

	// Verify traceparent is injected into message headers.
	hasTraceparent := false
	for _, h := range prod.lastHeaders {
		if string(h.Key) == "traceparent" {
			hasTraceparent = true
		}
	}
	if !hasTraceparent {
		t.Error("traceparent header not found in Kafka message headers")
	}
}
