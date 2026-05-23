// Binance Spot WebSocket K-line → Kafka → ELK
//
// Connects to wss://stream.binance.com:9443/ws/btcusdt@kline_1m
// and sends each received kline as a websocket log entry via Kafka.
//
// Usage (from repo root):
//
//	cd examples && go run ./binance-ws --symbol btcusdt --interval 1m --limit 5 --config ./log-kafka-demo.json
//
// Logs go to Kafka topic "app-logs", then kafka-es-bridge → Elasticsearch.
// Verify in Kibana with: type:websocket AND session_id:<session>
//
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gorilla/websocket"

	sdklog "github.com/hushine-tech/golang-lib/pkg/log"
)

const wsBase = "wss://stream.binance.com:9443/ws"

func main() {
	symbol := flag.String("symbol", "btcusdt", "trading pair (lowercase)")
	interval := flag.String("interval", "1m", "kline interval (1m, 5m, 15m ...)")
	limit := flag.Int("limit", 5, "number of klines to receive before exiting (0 = unlimited)")
	config := flag.String("config", "./log-kafka-demo.json", "log config path (run from examples/ or pass absolute path)")
	flag.Parse()

	stream := fmt.Sprintf("%s@kline_%s", *symbol, *interval)
	wsURL := fmt.Sprintf("%s/%s", wsBase, stream)
	fmt.Printf("[ws]   url   = %s\n", wsURL)
	fmt.Printf("[ws]   limit = %d bars (0=unlimited)\n", *limit)
	fmt.Printf("[log]  config = %s\n", *config)

	if err := sdklog.InitLog(*config); err != nil {
		fmt.Fprintf(os.Stderr, "[init] WARNING: %v (continuing without SDK logger)\n", err)
	} else {
		fmt.Println("[init] py_log ready")
		defer sdklog.Close()
	}

	fmt.Printf("[ws]   connecting ...\n")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		log.Fatalf("[ws] dial error: %v", err)
	}
	fmt.Println("[ws]   connected")
	defer conn.Close()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	done := make(chan struct{})

	go func() {
		<-sigCh
		fmt.Println("\n[ws]   interrupted, closing ...")
		close(done)
	}()

	sessionID := fmt.Sprintf("binance-ws-%d", time.Now().UnixMilli())
	ctx := sdklog.WithSessionID(context.Background(), sessionID)
	fmt.Printf("[session] %s\n", sessionID)

	count := 0
	for {
		select {
		case <-done:
			sdklog.Info(ctx, "system", fmt.Sprintf("binance-ws received %d bars, exiting", count))
			fmt.Printf("[done] received %d bars\n", count)
			fmt.Printf("[kibana] type:websocket AND session_id:%s\n", sessionID)
			return
		default:
		}

		conn.SetReadDeadline(time.Now().Add(30 * time.Second))

		_, message, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				fmt.Fprintf(os.Stderr, "[ws] read error: %v\n", err)
			}
			continue
		}

		// Binance kline message:
		// {"e":"kline","E":1234567890,"s":"BTCUSDT","k":{"t":1234567800000,...}}
		// Note: outer "s" and inner kline "s" both exist — use map[string]any to avoid duplicate struct field
		var msg map[string]any
		if err := json.Unmarshal(message, &msg); err != nil {
			fmt.Fprintf(os.Stderr, "[json] unmarshal error: %v\n", err)
			continue
		}

		if msg["e"] != "kline" {
			continue
		}

		kRaw, ok := msg["k"].(map[string]any)
		if !ok {
			continue
		}

		startTimeMs := int64(0)
		if t, ok := kRaw["t"].(float64); ok {
			startTimeMs = int64(t)
		}
		openTime := time.UnixMilli(startTimeMs).UTC().Format(time.RFC3339)

		o, _ := kRaw["o"].(string)
		h, _ := kRaw["h"].(string)
		l, _ := kRaw["l"].(string)
		c, _ := kRaw["c"].(string)
		x, _ := kRaw["x"].(bool)

		fmt.Printf("[ws]   bar t=%s O=%s H=%s L=%s C=%s closed=%v\n",
			openTime, o, h, l, c, x)

		sdklog.WebSocket(ctx, sdklog.WebSocketLogEntry{
			URL:       fmt.Sprintf("GET /ws/%s@kline_%s", *symbol, *interval),
			FullURL:   wsURL,
			EventType: "kline",
			Direction: "recv",
			Frame:     string(message),
			LatencyMs: 0,
		})

		count++

		if *limit > 0 && count >= *limit {
			sdklog.Info(ctx, "system", fmt.Sprintf("binance-ws received %d bars, limit reached", count))
			fmt.Printf("[done] received %d bars (limit)\n", count)
			fmt.Printf("[kibana] type:websocket AND session_id:%s\n", sessionID)
			return
		}
	}
}
