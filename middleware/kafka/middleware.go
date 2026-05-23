package kafka

import (
	"context"
	"encoding/json"

	"github.com/IBM/sarama"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

type kafkaSentLogger interface {
	KafkaSent(ctx context.Context, entry elog.KafkaSentLogEntry)
}

type KafkaProducerMiddleware struct {
	producer sarama.SyncProducer
	logger   kafkaSentLogger
}

func NewKafkaProducerMiddleware(producer sarama.SyncProducer, logger kafkaSentLogger) *KafkaProducerMiddleware {
	return &KafkaProducerMiddleware{
		producer: producer,
		logger:   logger,
	}
}

// kafkaHeaderCarrier adapts Kafka message headers as an OTel TextMapCarrier so
// that W3C traceparent can be injected into outgoing Kafka messages.
type kafkaHeaderCarrier []sarama.RecordHeader

func (c *kafkaHeaderCarrier) Get(key string) string {
	for _, h := range *c {
		if string(h.Key) == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c *kafkaHeaderCarrier) Set(key, val string) {
	*c = append(*c, sarama.RecordHeader{Key: []byte(key), Value: []byte(val)})
}

func (c *kafkaHeaderCarrier) Keys() []string {
	out := make([]string, len(*c))
	for i, h := range *c {
		out[i] = string(h.Key)
	}
	return out
}

func (m *KafkaProducerMiddleware) Send(ctx context.Context, topic string, key []byte, value []byte) error {
	// Create a producer span and inject trace context into the message headers.
	tracer := otel.Tracer("middleware/kafka")
	ctx, span := tracer.Start(ctx, "Kafka Produce "+topic)
	span.SetAttributes(attribute.String("messaging.destination", topic))
	defer span.End()

	carrier := &kafkaHeaderCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	msg := &sarama.ProducerMessage{
		Topic:   topic,
		Key:     sarama.ByteEncoder(key),
		Value:   sarama.ByteEncoder(value),
		Headers: []sarama.RecordHeader(*carrier),
	}

	partition, offset, err := m.producer.SendMessage(msg)
	data := payloadMap(value)
	if err != nil {
		data["error"] = err.Error()
	}

	if m.logger != nil {
		m.logger.KafkaSent(ctx, elog.KafkaSentLogEntry{
			Topic:       topic,
			Partition:   partition,
			Offset:      offset,
			MessageSize: len(value),
			Data:        data,
		})
	}

	return err
}

func payloadMap(raw []byte) map[string]any {
	out := map[string]any{}
	if len(raw) == 0 {
		return out
	}

	if err := json.Unmarshal(raw, &out); err == nil {
		return out
	}

	out["raw"] = string(raw)
	return out
}
