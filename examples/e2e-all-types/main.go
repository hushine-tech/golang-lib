// e2e-all-types 一次性打出 root / system / access / ext_api / websocket / sql，
// 用于验证本地文件或 Kafka→ELK 全链路。
//
// Kafka 模式（默认）：
//
//	cd examples && go run ./e2e-all-types --config ./log-kafka-demo.json
//
// 本地文件模式：
//
//	cd examples && go run ./e2e-all-types --config ./log-local-demo.json
//
// Kafka→ELK 自检：运行后等待约 4s，在 Kibana 或 ES 查询 session_id 打印值。
//
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	sdklog "github.com/hushine-tech/golang-lib/pkg/log"
)

func main() {
	config := flag.String("config", "./log-kafka-demo.json", "log config (kafka or local)")
	flag.Parse()

	if err := sdklog.InitLog(*config); err != nil {
		log.Fatalf("init: %v", err)
	}
	defer sdklog.Close()

	sessionID := fmt.Sprintf("e2e-all-%d", time.Now().UnixMilli())
	ctx := sdklog.WithSessionID(context.Background(), sessionID)

	fmt.Printf("session_id=%s\n", sessionID)

	sdklog.Info(ctx, "root", "e2e root smoke")
	sdklog.Info(ctx, "system", "e2e system smoke")

	sdklog.Access(ctx, sdklog.AccessLogEntry{
		Method:        "POST",
		Path:          "/api/e2e",
		RequestParams: map[string]any{"q": "e2e"},
		HTTPStatus:    200,
		LatencyMs:     12,
	})

	sdklog.ExtAPI(ctx, sdklog.ExtAPILogEntry{
		APIName:       "E2E",
		URL:           "GET /e2e",
		FullURL:       "https://example/e2e",
		RequestParams: map[string]any{"t": "e2e"},
		HTTPStatus:    200,
		LatencyMs:     34,
	})

	sdklog.WebSocket(ctx, sdklog.WebSocketLogEntry{
		URL:       "GET /ws/e2e",
		FullURL:   "wss://example/ws/e2e",
		EventType: "test",
		Direction: "recv",
		Frame:     `{"e2e":true,"payload":"ws"}`,
		LatencyMs: 0,
	})

	sdklog.SQL(ctx, sdklog.SQLLogEntry{
		Statement:    "SELECT 1 /* e2e */",
		RowsAffected: 1,
		LatencyMs:    1,
	})

	fmt.Println("ok: emitted root, system, access, ext_api, websocket, sql")
	fmt.Println("kibana: session_id:" + sessionID)
	if strings.Contains(*config, "kafka") {
		fmt.Println("elk: wait ~4s for kafka-es-bridge flush, then query app-logs-*")
	} else {
		fmt.Println("local: check ./e2e-local-out/*.log for session_id")
	}
}
