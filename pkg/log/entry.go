package log

import (
	"context"
	"fmt"
	"time"
)

func nowRFC3339() string {
	return time.Now().In(time.Local).Format(time.RFC3339Nano)
}

// traceFields extracts trace_id and span_id from the OTel span in ctx.
// Returns empty strings when tracing is not initialised or no active span exists.
func traceFields(ctx context.Context) (traceID, spanID string) {
	if ctx == nil {
		return "", ""
	}
	return SpanFromContext(ctx)
}

func buildEntry(logType, msg string, level Level, sessionID string) map[string]interface{} {
	return map[string]interface{}{
		"timestamp":  time.Now().UnixMilli(),
		"log_time":  time.Now().In(time.Local).Format(time.RFC3339Nano),
		"level":      level.String(),
		"type":       logType,
		"host":       getHost(),
		"message":    truncateMessage(msg),
		"session_id": sessionID,
	}
}

func buildGRPCAccessEntry(ctx context.Context, access GRPCAccessLogEntry, sessionID string) map[string]interface{} {
	traceID, spanID := traceFields(ctx)
	// Use the same header shape (timestamp as unix-ms, log_time RFC3339,
	// level, host, message) as access/sql/ext_api/websocket builders so ES
	// mapping `timestamp: type=date` accepts the value as epoch-ms and
	// Kibana's "log_time" time field lines up across all log types.
	// Mismatch pre-fix: `timestamp` was a RFC3339 string and log_time/level/
	// host/message were entirely missing for grpc_* / kafka_* types.
	return map[string]interface{}{
		"timestamp":      time.Now().UnixMilli(),
		"log_time":       time.Now().In(time.Local).Format(time.RFC3339Nano),
		"level":          LevelInfo.String(),
		"type":           TypeGRPCAccess.String(),
		"host":           getHost(),
		"message":        truncateMessage(access.Method),
		"session_id":     sessionID,
		"trace_id":       traceID,
		"span_id":        spanID,
		"method":         access.Method,
		"client_ip":      access.ClientIP,
		"latency_ms":     access.LatencyMs,
		"status_code":    access.StatusCode,
		"error":          access.Error,
		"request_params": access.RequestParams,
		"response":       access.Response,
	}
}

func buildGRPCExtEntry(ctx context.Context, ext GRPCExtLogEntry, sessionID string) map[string]interface{} {
	traceID, spanID := traceFields(ctx)
	return map[string]interface{}{
		"timestamp":      time.Now().UnixMilli(),
		"log_time":       time.Now().In(time.Local).Format(time.RFC3339Nano),
		"level":          LevelInfo.String(),
		"type":           TypeGRPCExt.String(),
		"host":           getHost(),
		"message":        truncateMessage(fmt.Sprintf("%s %s", ext.Method, ext.TargetService)),
		"session_id":     sessionID,
		"trace_id":       traceID,
		"span_id":        spanID,
		"method":         ext.Method,
		"target_service": ext.TargetService,
		"latency_ms":     ext.LatencyMs,
		"status_code":    ext.StatusCode,
		"error":          ext.Error,
		"request_params": ext.RequestParams,
		"response":       ext.Response,
	}
}

func buildKafkaSentEntry(ctx context.Context, sent KafkaSentLogEntry, sessionID string) map[string]interface{} {
	traceID, spanID := traceFields(ctx)
	return map[string]interface{}{
		"timestamp":    time.Now().UnixMilli(),
		"log_time":     time.Now().In(time.Local).Format(time.RFC3339Nano),
		"level":        LevelInfo.String(),
		"type":         TypeKafkaSent.String(),
		"host":         getHost(),
		"message":      truncateMessage(fmt.Sprintf("%s partition=%d offset=%d", sent.Topic, sent.Partition, sent.Offset)),
		"session_id":   sessionID,
		"trace_id":     traceID,
		"span_id":      spanID,
		"topic":        sent.Topic,
		"partition":    sent.Partition,
		"offset":       sent.Offset,
		"message_size": sent.MessageSize,
		"data":         sent.Data,
	}
}

func buildKafkaRecvEntry(ctx context.Context, recv KafkaRecvLogEntry, sessionID string) map[string]interface{} {
	traceID, spanID := traceFields(ctx)
	return map[string]interface{}{
		"timestamp":      time.Now().UnixMilli(),
		"log_time":       time.Now().In(time.Local).Format(time.RFC3339Nano),
		"level":          LevelInfo.String(),
		"type":           TypeKafkaRecv.String(),
		"host":           getHost(),
		"message":        truncateMessage(fmt.Sprintf("%s partition=%d offset=%d", recv.Topic, recv.Partition, recv.Offset)),
		"session_id":     sessionID,
		"trace_id":       traceID,
		"span_id":        spanID,
		"topic":          recv.Topic,
		"partition":      recv.Partition,
		"offset":         recv.Offset,
		"lag_ms":         recv.LagMs,
		"message_size":   recv.MessageSize,
		"consumer_group": recv.ConsumerGroup,
		"data":           recv.Data,
	}
}

func buildAccessEntry(ctx context.Context, access AccessLogEntry, sessionID string) map[string]interface{} {
	traceID, spanID := traceFields(ctx)
	return map[string]interface{}{
		"timestamp":      time.Now().UnixMilli(),
		"log_time":       time.Now().In(time.Local).Format(time.RFC3339Nano),
		"level":          LevelInfo.String(),
		"type":           "access",
		"host":           getHost(),
		"message":        truncateMessage(fmt.Sprintf("%s %s", access.Method, access.Path)),
		"session_id":     sessionID,
		"trace_id":       traceID,
		"span_id":        spanID,
		"method":         access.Method,
		"path":           access.Path,
		"request_header": access.RequestHeader,
		"request_params": access.RequestParams,
		"request_body":   access.RequestBody,
		"response_body":  access.ResponseBody,
		"http_status":    access.HTTPStatus,
		"latency_ms":     access.LatencyMs,
	}
}

func buildExtAPIEntry(ctx context.Context, extAPI ExtAPILogEntry, sessionID string) map[string]interface{} {
	traceID, spanID := traceFields(ctx)
	return map[string]interface{}{
		"timestamp":      time.Now().UnixMilli(),
		"log_time":       time.Now().In(time.Local).Format(time.RFC3339Nano),
		"level":          LevelInfo.String(),
		"type":           "ext_api",
		"host":           getHost(),
		"message":        truncateMessage(fmt.Sprintf("%s %s", extAPI.APIName, extAPI.URL)),
		"session_id":     sessionID,
		"trace_id":       traceID,
		"span_id":        spanID,
		"api_name":       extAPI.APIName,
		"url":            extAPI.URL,
		"full_url":       extAPI.FullURL,
		"request_header": extAPI.RequestHeader,
		"request_params": extAPI.RequestParams,
		"request_body":   extAPI.RequestBody,
		"response_body":  extAPI.ResponseBody,
		"http_status":    extAPI.HTTPStatus,
		"latency_ms":     extAPI.LatencyMs,
	}
}

func buildSQLEntry(ctx context.Context, sqlLog SQLLogEntry, sessionID string) map[string]interface{} {
	traceID, spanID := traceFields(ctx)
	return map[string]interface{}{
		"timestamp":    time.Now().UnixMilli(),
		"log_time":     time.Now().In(time.Local).Format(time.RFC3339Nano),
		"level":        LevelInfo.String(),
		"type":         "sql",
		"host":         getHost(),
		"message":      truncateMessage(sqlLog.Statement),
		"session_id":   sessionID,
		"trace_id":     traceID,
		"span_id":      spanID,
		"statement":    sqlLog.Statement,
		"rows_affected": sqlLog.RowsAffected,
		"latency_ms":   sqlLog.LatencyMs,
	}
}

func buildWebSocketEntry(ctx context.Context, ws WebSocketLogEntry, sessionID string) map[string]interface{} {
	traceID, spanID := traceFields(ctx)
	return map[string]interface{}{
		"timestamp":  time.Now().UnixMilli(),
		"log_time":   time.Now().In(time.Local).Format(time.RFC3339Nano),
		"level":      LevelInfo.String(),
		"type":       "websocket",
		"host":       getHost(),
		"message":    truncateMessage(fmt.Sprintf("%s %s %s", ws.URL, ws.EventType, ws.Direction)),
		"session_id": sessionID,
		"trace_id":   traceID,
		"span_id":    spanID,
		"url":        ws.URL,
		"full_url":   ws.FullURL,
		"event_type": ws.EventType,
		"direction":  ws.Direction,
		"frame":      truncateMessage(ws.Frame),
		"latency_ms": ws.LatencyMs,
	}
}
