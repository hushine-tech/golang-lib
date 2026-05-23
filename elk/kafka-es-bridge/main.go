// kafka-es-bridge consumes JSON log lines from Kafka and bulk-indexes them into Elasticsearch.
// Business apps stay decoupled: they only produce to Kafka; this service (and future consumers) handle delivery.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/IBM/sarama"
)

func main() {
	log.SetOutput(os.Stdout)
	log.SetFlags(0)
	log.Println("[kafka-es-bridge] starting...")

	cfg := loadConfigFromEnv()
	log.Printf("[kafka-es-bridge] brokers=%v topics=%v es=%s prefix=%s", cfg.kafkaBrokers, cfg.topics, cfg.esURL, cfg.indexPrefix)
	if err := cfg.validate(); err != nil {
		log.Fatalf("config: %v", err)
	}

	saramaCfg := sarama.NewConfig()
	saramaCfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategyRoundRobin(),
	}
	saramaCfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	saramaCfg.Consumer.Return.Errors = true
	saramaCfg.Net.DialTimeout = 10 * time.Second
	saramaCfg.Net.ReadTimeout = 10 * time.Second
	saramaCfg.Net.WriteTimeout = 10 * time.Second

	log.Printf("[kafka-es-bridge] connecting to Kafka brokers=%v...", cfg.kafkaBrokers)
	group, err := sarama.NewConsumerGroup(cfg.kafkaBrokers, cfg.groupID, saramaCfg)
	log.Printf("[kafka-es-bridge] consumer group created, err=%v", err)
	if err != nil {
		log.Fatalf("kafka consumer group: %v", err)
	}
	defer group.Close()

	handler := &bridgeHandler{
		esURL:       strings.TrimRight(cfg.esURL, "/"),
		indexPrefix: cfg.indexPrefix,
		client:      &http.Client{Timeout: 30 * time.Second},
		batchSize:   cfg.batchSize,
		flushEvery:  cfg.flushEvery,
		dropInvalid: cfg.dropInvalidJSON,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		for err := range group.Errors() {
			log.Printf("kafka consumer error: %v", err)
		}
	}()

	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		cancel()
	}()

	for {
		if ctx.Err() != nil {
			log.Println("shutting down")
			return
		}
		if debugBridge() {
			log.Printf("[kafka-es-bridge] Consume topics=%v", cfg.topics)
		}
		err := group.Consume(ctx, cfg.topics, handler)
		if debugBridge() {
			log.Printf("[kafka-es-bridge] Consume done err=%v", err)
		}
		if err != nil {
			if errors.Is(err, sarama.ErrClosedConsumerGroup) {
				return
			}
			log.Printf("consume: %v", err)
			time.Sleep(time.Second)
		}
	}
}

type envConfig struct {
	kafkaBrokers    []string
	topics          []string
	groupID         string
	esURL           string
	indexPrefix     string
	batchSize       int
	flushEvery      time.Duration
	dropInvalidJSON bool
}

func loadConfigFromEnv() envConfig {
	brokers := splitEnv("KAFKA_BROKERS", "kafka:29092")
	topics := splitEnv("KAFKA_TOPICS", "app-logs")
	group := os.Getenv("KAFKA_GROUP_ID")
	if group == "" {
		group = "kafka-es-bridge"
	}
	es := os.Getenv("ES_URL")
	if es == "" {
		es = "http://elasticsearch:9200"
	}
	prefix := os.Getenv("ES_INDEX_PREFIX")
	if prefix == "" {
		prefix = "app-logs"
	}
	batch := getenvInt("BATCH_SIZE", 200)
	flushMs := getenvInt("BATCH_FLUSH_MS", 2000)
	dropInvalid := getenvBool("DROP_INVALID_JSON", true)

	return envConfig{
		kafkaBrokers:    brokers,
		topics:          topics,
		groupID:         group,
		esURL:           es,
		indexPrefix:     prefix,
		batchSize:       batch,
		flushEvery:      time.Duration(flushMs) * time.Millisecond,
		dropInvalidJSON: dropInvalid,
	}
}

func (c envConfig) validate() error {
	if len(c.kafkaBrokers) == 0 {
		return fmt.Errorf("KAFKA_BROKERS is required")
	}
	if len(c.topics) == 0 {
		return fmt.Errorf("KAFKA_TOPICS is required")
	}
	if c.esURL == "" {
		return fmt.Errorf("ES_URL is required")
	}
	if c.indexPrefix == "" {
		return fmt.Errorf("ES_INDEX_PREFIX is required")
	}
	if c.batchSize < 1 {
		return fmt.Errorf("BATCH_SIZE must be >= 1")
	}
	if c.flushEvery <= 0 {
		return fmt.Errorf("BATCH_FLUSH_MS must be >= 1")
	}
	return nil
}

func splitEnv(key, def string) []string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		v = def
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func getenvInt(key string, def int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func getenvBool(key string, def bool) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	switch v {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return def
	}
}

type bridgeHandler struct {
	esURL       string
	indexPrefix string
	client      *http.Client
	batchSize   int
	flushEvery  time.Duration
	dropInvalid bool
}

type bulkItemError struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

type bulkResponseItem struct {
	Status int            `json:"status"`
	Error  *bulkItemError `json:"error,omitempty"`
}

type bulkResponse struct {
	Errors bool                          `json:"errors"`
	Items  []map[string]bulkResponseItem `json:"items"`
}

type bulkItemResult struct {
	permanent bool
	status    int
	reason    string
}

func debugBridge() bool {
	return strings.TrimSpace(os.Getenv("DEBUG_BRIDGE")) == "1"
}

func (h *bridgeHandler) Setup(session sarama.ConsumerGroupSession) error {
	if debugBridge() {
		log.Printf("[kafka-es-bridge] Setup generation=%v", session.GenerationID())
	}
	return nil
}
func (h *bridgeHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	if debugBridge() {
		log.Printf("[kafka-es-bridge] Cleanup")
	}
	return nil
}

func (h *bridgeHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	if debugBridge() {
		log.Printf("[kafka-es-bridge] ConsumeClaim topic=%s partition=%d", claim.Topic(), claim.Partition())
	}
	batch := make([]*sarama.ConsumerMessage, 0, h.batchSize)
	ticker := time.NewTicker(h.flushEvery)
	defer ticker.Stop()

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		results, err := h.bulkIndex(batch)
		if err != nil {
			return err
		}

		indexed := 0
		dropped := 0
		for i, result := range results {
			msg := batch[i]
			if result.status >= 200 && result.status < 300 {
				session.MarkMessage(msg, "")
				indexed++
				continue
			}
			if result.permanent {
				log.Printf(
					"[kafka-es-bridge] dropping message topic=%s partition=%d offset=%d status=%d reason=%s",
					msg.Topic, msg.Partition, msg.Offset, result.status, result.reason,
				)
				session.MarkMessage(msg, "")
				dropped++
				continue
			}
			return fmt.Errorf(
				"retryable bulk item failure topic=%s partition=%d offset=%d status=%d reason=%s",
				msg.Topic, msg.Partition, msg.Offset, result.status, result.reason,
			)
		}
		batch = batch[:0]
		log.Printf("[kafka-es-bridge] indexed %d event(s) into Elasticsearch", indexed)
		if dropped > 0 {
			log.Printf("[kafka-es-bridge] dropped %d event(s) due to permanent Elasticsearch errors", dropped)
		}
		return nil
	}

	for {
		select {
		case <-session.Context().Done():
			return flush()

		case <-ticker.C:
			if err := flush(); err != nil {
				log.Printf("bulk flush: %v", err)
				return err
			}

		case msg, ok := <-claim.Messages():
			if !ok {
				return flush()
			}
			payload := bytes.TrimSpace(msg.Value)
			if !json.Valid(payload) {
				log.Printf("invalid json on topic=%s partition=%d offset=%d (len=%d)", msg.Topic, msg.Partition, msg.Offset, len(msg.Value))
				if h.dropInvalid {
					session.MarkMessage(msg, "")
					continue
				}
				return fmt.Errorf("invalid json")
			}
			// Trim + heap copy: bulk line must be one JSON value; offsets stay on *msg.
			stored := new(sarama.ConsumerMessage)
			*stored = *msg
			stored.Value = append([]byte(nil), payload...)
			batch = append(batch, stored)
			if len(batch) >= h.batchSize {
				if err := flush(); err != nil {
					log.Printf("bulk flush: %v", err)
					return err
				}
			}
		}
	}
}

func (h *bridgeHandler) bulkIndex(messages []*sarama.ConsumerMessage) ([]bulkItemResult, error) {
	var buf bytes.Buffer
	for _, m := range messages {
		idx := indexName(h.indexPrefix, m.Value)
		meta := fmt.Sprintf(`{"index":{"_index":"%s","_id":"%s"}}`, idx, documentID(m))
		buf.WriteString(meta)
		buf.WriteByte('\n')
		buf.Write(m.Value)
		buf.WriteByte('\n')
	}

	req, err := http.NewRequest(http.MethodPost, h.esURL+"/_bulk", bytes.NewReader(buf.Bytes()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")

	resp, err := h.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("es bulk status %d: %s", resp.StatusCode, string(body))
	}

	var bulkResp bulkResponse
	if err := json.Unmarshal(body, &bulkResp); err != nil {
		return nil, fmt.Errorf("es bulk decode: %w body=%s", err, truncateForLog(body, 2048))
	}

	if len(bulkResp.Items) != len(messages) {
		return nil, fmt.Errorf(
			"es bulk response item count mismatch: got=%d want=%d body=%s",
			len(bulkResp.Items), len(messages), truncateForLog(body, 4096),
		)
	}

	results := make([]bulkItemResult, len(messages))
	for i, item := range bulkResp.Items {
		respItem, ok := item["index"]
		if !ok {
			return nil, fmt.Errorf("es bulk response missing index action at item %d: %s", i, truncateForLog(body, 4096))
		}

		results[i] = bulkItemResult{
			status: respItem.Status,
			reason: bulkItemReason(respItem),
		}
		if respItem.Status >= 200 && respItem.Status < 300 {
			continue
		}
		if !isRetryableStatus(respItem.Status) {
			results[i].permanent = true
		}
	}
	return results, nil
}

// indexName picks the ES index for one Kafka payload.
//
// Returns `<prefix>-YYYY.MM.DD` when the payload carries any parseable time
// (timestamp as unix_ms OR RFC3339 string, or log_time as RFC3339). Falls
// back to `<prefix>-malformed-YYYY.MM.DD` (bucketed by the bridge's own
// processing day) when NO time field is recoverable — this prevents old
// pre-schema-fix messages (timestamp=string w/o log_time) from getting
// silently re-dated to "today" and inflating the current daily index.
// Operators can spot malformed docs by querying the `*-malformed-*` indices
// directly.
func indexName(prefix string, payload []byte) string {
	day, malformed := dayFromPayload(payload)
	if malformed {
		return fmt.Sprintf("%s-malformed-%s", prefix, day)
	}
	return fmt.Sprintf("%s-%s", prefix, day)
}

// dayFromPayload extracts the logical "day" for the given JSON log line.
//
// Returns (day, malformed). `malformed=true` means no usable time field was
// found and the caller SHOULD route the document to a malformed bucket.
// When malformed=true, `day` is the bridge's current processing day (so the
// malformed index rolls over naturally).
func dayFromPayload(raw []byte) (string, bool) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return time.Now().UTC().Format("2006.01.02"), true
	}
	if ts, ok := m["timestamp"]; ok {
		switch v := ts.(type) {
		case float64:
			return dayFromUnixMilli(int64(v)), false
		case int64:
			return dayFromUnixMilli(v), false
		case json.Number:
			if i, err := v.Int64(); err == nil {
				return dayFromUnixMilli(i), false
			}
		case string:
			// Older log schemas (pre-golang-lib grpc_* fix) wrote `timestamp`
			// as an RFC3339 string. Parse it so those messages land in the
			// correct day rather than being treated as malformed.
			if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
				return t.UTC().Format("2006.01.02"), false
			}
			if t, err := time.Parse(time.RFC3339, v); err == nil {
				return t.UTC().Format("2006.01.02"), false
			}
		}
	}
	if lt, ok := m["log_time"].(string); ok {
		if t, err := time.Parse(time.RFC3339Nano, lt); err == nil {
			return t.UTC().Format("2006.01.02"), false
		}
		if t, err := time.Parse(time.RFC3339, lt); err == nil {
			return t.UTC().Format("2006.01.02"), false
		}
	}
	// No parseable time field: bucket under today's malformed index so the
	// main daily index isn't polluted with undated/ambiguous documents.
	return time.Now().UTC().Format("2006.01.02"), true
}

func dayFromUnixMilli(ms int64) string {
	sec := ms / 1000
	nsec := (ms % 1000) * int64(time.Millisecond)
	return time.Unix(sec, nsec).UTC().Format("2006.01.02")
}

func truncateForLog(b []byte, max int) string {
	s := string(b)
	if len(s) <= max {
		return s
	}
	return s[:max] + "...(truncated)"
}

func documentID(msg *sarama.ConsumerMessage) string {
	return fmt.Sprintf("%s:%d:%d", msg.Topic, msg.Partition, msg.Offset)
}

func bulkItemReason(item bulkResponseItem) string {
	if item.Error == nil {
		return ""
	}
	if item.Error.Type == "" {
		return item.Error.Reason
	}
	if item.Error.Reason == "" {
		return item.Error.Type
	}
	return item.Error.Type + ": " + item.Error.Reason
}

func isRetryableStatus(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
}

var _ sarama.ConsumerGroupHandler = (*bridgeHandler)(nil)
