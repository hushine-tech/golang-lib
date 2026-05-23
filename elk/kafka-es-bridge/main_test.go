package main

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type fakeSession struct {
	ctx    context.Context
	marked []int64
}

func (s *fakeSession) Claims() map[string][]int32               { return nil }
func (s *fakeSession) MemberID() string                         { return "test-member" }
func (s *fakeSession) GenerationID() int32                      { return 1 }
func (s *fakeSession) MarkOffset(string, int32, int64, string)  {}
func (s *fakeSession) Commit()                                  {}
func (s *fakeSession) ResetOffset(string, int32, int64, string) {}
func (s *fakeSession) Context() context.Context                 { return s.ctx }

func (s *fakeSession) MarkMessage(msg *sarama.ConsumerMessage, _ string) {
	s.marked = append(s.marked, msg.Offset)
}

type fakeClaim struct {
	topic     string
	partition int32
	messages  chan *sarama.ConsumerMessage
}

func (c *fakeClaim) Topic() string                            { return c.topic }
func (c *fakeClaim) Partition() int32                         { return c.partition }
func (c *fakeClaim) InitialOffset() int64                     { return 0 }
func (c *fakeClaim) HighWaterMarkOffset() int64               { return 0 }
func (c *fakeClaim) Messages() <-chan *sarama.ConsumerMessage { return c.messages }

func TestEnvConfigValidateRejectsNonPositiveFlushInterval(t *testing.T) {
	cfg := envConfig{
		kafkaBrokers: []string{"kafka:9092"},
		topics:       []string{"app-logs"},
		groupID:      "group",
		esURL:        "http://elasticsearch:9200",
		indexPrefix:  "app-logs",
		batchSize:    10,
		flushEvery:   0,
	}

	if err := cfg.validate(); err == nil {
		t.Fatal("validate() should reject non-positive flush interval")
	}
}

func TestConsumeClaimDropsPermanentFailuresAndMarksProgress(t *testing.T) {
	handler := &bridgeHandler{
		esURL:       "http://example.invalid",
		indexPrefix: "app-logs",
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body: io.NopCloser(strings.NewReader(`{
					"errors": true,
					"items": [
						{"index": {"status": 201}},
						{"index": {"status": 400, "error": {"type": "mapper_parsing_exception", "reason": "bad field"}}},
						{"index": {"status": 201}}
					]
				}`)),
				Header: make(http.Header),
			}, nil
		})},
		batchSize:  10,
		flushEvery: time.Hour,
	}

	msgs := chanWithMessages(
		&sarama.ConsumerMessage{Topic: "app-logs", Partition: 1, Offset: 10, Value: []byte(`{"message":"ok1"}`)},
		&sarama.ConsumerMessage{Topic: "app-logs", Partition: 1, Offset: 11, Value: []byte(`{"message":"bad"}`)},
		&sarama.ConsumerMessage{Topic: "app-logs", Partition: 1, Offset: 12, Value: []byte(`{"message":"ok2"}`)},
	)
	session := &fakeSession{ctx: context.Background()}
	claim := &fakeClaim{topic: "app-logs", partition: 1, messages: msgs}

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("ConsumeClaim() error = %v", err)
	}
	if got, want := session.marked, []int64{10, 11, 12}; !equalOffsets(got, want) {
		t.Fatalf("marked offsets = %v, want %v", got, want)
	}
}

func TestConsumeClaimMarksOnlyContiguousPrefixOnRetryableItemFailure(t *testing.T) {
	handler := &bridgeHandler{
		esURL:       "http://example.invalid",
		indexPrefix: "app-logs",
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body: io.NopCloser(strings.NewReader(`{
					"errors": true,
					"items": [
						{"index": {"status": 201}},
						{"index": {"status": 429, "error": {"type": "es_rejected_execution_exception", "reason": "busy"}}},
						{"index": {"status": 201}}
					]
				}`)),
				Header: make(http.Header),
			}, nil
		})},
		batchSize:  10,
		flushEvery: time.Hour,
	}

	msgs := chanWithMessages(
		&sarama.ConsumerMessage{Topic: "app-logs", Partition: 1, Offset: 20, Value: []byte(`{"message":"ok1"}`)},
		&sarama.ConsumerMessage{Topic: "app-logs", Partition: 1, Offset: 21, Value: []byte(`{"message":"retry"}`)},
		&sarama.ConsumerMessage{Topic: "app-logs", Partition: 1, Offset: 22, Value: []byte(`{"message":"ok2"}`)},
	)
	session := &fakeSession{ctx: context.Background()}
	claim := &fakeClaim{topic: "app-logs", partition: 1, messages: msgs}

	if err := handler.ConsumeClaim(session, claim); err == nil {
		t.Fatal("ConsumeClaim() should return retryable item failure")
	}
	if got, want := session.marked, []int64{20}; !equalOffsets(got, want) {
		t.Fatalf("marked offsets = %v, want %v", got, want)
	}
}

func chanWithMessages(messages ...*sarama.ConsumerMessage) chan *sarama.ConsumerMessage {
	ch := make(chan *sarama.ConsumerMessage, len(messages))
	for _, msg := range messages {
		ch <- msg
	}
	close(ch)
	return ch
}

func equalOffsets(got, want []int64) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// ── dayFromPayload / indexName ──────────────────────────────────────────────

func TestDayFromPayload_UnixMillisFloat(t *testing.T) {
	// 1776313425000 ms → 2026-04-16 in UTC.
	payload := []byte(`{"timestamp":1776313425000,"type":"access"}`)
	day, malformed := dayFromPayload(payload)
	if malformed {
		t.Fatalf("unexpected malformed flag for unix-ms payload")
	}
	if day != "2026.04.16" {
		t.Fatalf("day = %q, want 2026.04.16", day)
	}
}

func TestDayFromPayload_RFC3339String(t *testing.T) {
	// Pre-fix schema (now cleaned up by entry.go change): timestamp was a
	// RFC3339 string. The bridge should still route such messages to the
	// right day rather than falling back to today.
	payload := []byte(`{"timestamp":"2026-04-12T23:00:00+08:00","type":"grpc_access"}`)
	day, malformed := dayFromPayload(payload)
	if malformed {
		t.Fatalf("unexpected malformed flag for RFC3339 string timestamp")
	}
	// 2026-04-12T23:00 +08 == 2026-04-12T15:00 UTC, same day in UTC
	if day != "2026.04.12" {
		t.Fatalf("day = %q, want 2026.04.12", day)
	}
}

func TestDayFromPayload_LogTimeFallback(t *testing.T) {
	// timestamp absent, log_time present → use log_time.
	payload := []byte(`{"log_time":"2026-04-14T10:00:00+08:00","type":"sql"}`)
	day, malformed := dayFromPayload(payload)
	if malformed {
		t.Fatalf("unexpected malformed flag when log_time is valid")
	}
	if day != "2026.04.14" {
		t.Fatalf("day = %q, want 2026.04.14", day)
	}
}

func TestDayFromPayload_MalformedRoutedToSeparateIndex(t *testing.T) {
	// No timestamp, no log_time → malformed=true, day=today. Operator can
	// find these docs under `<prefix>-malformed-YYYY.MM.DD` for triage
	// instead of them silently polluting the main daily index.
	payload := []byte(`{"type":"grpc_access","method":"/foo"}`)
	day, malformed := dayFromPayload(payload)
	if !malformed {
		t.Fatalf("expected malformed=true when no time field present")
	}
	today := time.Now().UTC().Format("2006.01.02")
	if day != today {
		t.Fatalf("day = %q, want today %q", day, today)
	}
}

func TestDayFromPayload_InvalidJSONIsMalformed(t *testing.T) {
	payload := []byte(`not-json`)
	_, malformed := dayFromPayload(payload)
	if !malformed {
		t.Fatalf("expected malformed=true on invalid JSON")
	}
}

func TestIndexName_RoutesMalformedToSeparateIndex(t *testing.T) {
	payload := []byte(`{"type":"grpc_access"}`) // no timestamp / log_time
	name := indexName("app-logs", payload)
	if !strings.HasPrefix(name, "app-logs-malformed-") {
		t.Fatalf("expected malformed routing, got %q", name)
	}
}

func TestIndexName_RoutesValidToMainIndex(t *testing.T) {
	payload := []byte(`{"timestamp":1776313425000}`)
	name := indexName("app-logs", payload)
	if name != "app-logs-2026.04.16" {
		t.Fatalf("unexpected index name: got %q", name)
	}
}
