// Binance Spot K-line (REST) → Kafka → ELK
//
// Fetches historical K-line data via Binance REST API and sends each bar
// as an ext_api log entry through Kafka.
//
// Usage (from repo root):
//
//	cd examples && go run ./binance-kline --symbol BTCUSDT --interval 1m --limit 5 --config ./log-kafka-demo.json
//
// Logs go to Kafka topic "app-logs", then kafka-es-bridge → Elasticsearch.
// Verify in Kibana with: type:ext_api AND session_id:<session>
//
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"time"

	sdklog "github.com/hushine-tech/golang-lib/pkg/log"
)

const binanceKlineAPI = "https://api.binance.com/api/v3/klines"

func main() {
	symbol := flag.String("symbol", "BTCUSDT", "trading symbol")
	interval := flag.String("interval", "1m", "kline interval")
	limit := flag.Int("limit", 5, "max bars to fetch")
	config := flag.String("config", "./log-kafka-demo.json", "log config path")
	flag.Parse()

	fmt.Printf("[api]   GET %s?symbol=%s&interval=%s&limit=%d\n",
		binanceKlineAPI, *symbol, *interval, *limit)

	if err := sdklog.InitLog(*config); err != nil {
		log.Fatalf("[init] %v", err)
	}
	defer sdklog.Close()

	sessionID := fmt.Sprintf("binance-kline-%d", time.Now().UnixMilli())
	ctx := sdklog.WithSessionID(context.Background(), sessionID)
	fmt.Printf("[session] %s\n", sessionID)

	reqURL := fmt.Sprintf("%s?symbol=%s&interval=%s&limit=%d",
		binanceKlineAPI, url.QueryEscape(*symbol), url.QueryEscape(*interval), *limit)
	req, err := http.NewRequest("GET", reqURL, nil)
	if err != nil {
		log.Fatalf("[req] %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	start := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Fatalf("[http] %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Fatalf("[read] %v", err)
	}
	latencyMs := time.Since(start).Milliseconds()

	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "[http] status=%d body=%s\n", resp.StatusCode, string(body))
		os.Exit(1)
	}

	var klines [][]any
	if err := json.Unmarshal(body, &klines); err != nil {
		log.Fatalf("[json] %v", err)
	}

	fmt.Printf("[api]   fetched %d bars (latency=%dms)\n", len(klines), latencyMs)

	sent := 0
	for i, k := range klines {
		if len(k) < 6 {
			continue
		}

		openTimeMs := int64(0)
		switch v := k[0].(type) {
		case float64:
			openTimeMs = int64(v)
		case int:
			openTimeMs = int64(v)
		}

		openTime := time.UnixMilli(openTimeMs).UTC().Format(time.RFC3339)
		open, _ := k[1].(string)
		high, _ := k[2].(string)
		low, _ := k[3].(string)
		close, _ := k[4].(string)
		volume, _ := k[5].(string)

		fmt.Printf("[bar]   [%2d] t=%s O=%s H=%s L=%s C=%s V=%s\n",
			i+1, openTime, open, high, low, close, volume)

		sdklog.ExtAPI(ctx, sdklog.ExtAPILogEntry{
			APIName:  "Binance",
			URL:      "/api/v3/klines",
			FullURL:  reqURL,
			HTTPStatus: resp.StatusCode,
			LatencyMs: latencyMs,
			RequestParams: map[string]any{
				"symbol":   *symbol,
				"interval": *interval,
				"limit":    *limit,
			},
			ResponseBody: string(body),
		})
		sent++
	}

	sdklog.Info(ctx, "system", fmt.Sprintf("binance-kline fetched %d bars", sent))
	fmt.Printf("[done] sent %d ext_api logs\n", sent)
	fmt.Printf("[kibana] type:ext_api AND session_id:%s\n", sessionID)
}
