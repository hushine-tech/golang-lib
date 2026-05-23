package wsclient

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
)

func TestClientConnectSendRecvCloseLogsEntries(t *testing.T) {
	logger, outputDir := newLoggerForTest(t)

	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
	server := newTCP4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade failed: %v", err)
			return
		}
		defer conn.Close()

		_, msg, err := conn.ReadMessage()
		if err != nil {
			t.Errorf("server read failed: %v", err)
			return
		}
		if err := conn.WriteMessage(websocket.TextMessage, append([]byte("ack:"), msg...)); err != nil {
			t.Errorf("server write failed: %v", err)
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	client := New(websocket.DefaultDialer, logger)

	ctx := elog.WithSessionID(context.Background(), "sid-ws-1")
	if err := client.Connect(ctx, wsURL+"/stream", nil); err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	if err := client.Send(ctx, "kline", []byte(`{"s":"BTCUSDT"}`)); err != nil {
		t.Fatalf("send failed: %v", err)
	}
	_, _, err := client.Recv(ctx, "kline")
	if err != nil {
		t.Fatalf("recv failed: %v", err)
	}
	if err := client.Close(ctx); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	entries := readAllJSONLines(t, filepath.Join(outputDir, "websocket.log"))
	if len(entries) < 4 {
		t.Fatalf("expected at least 4 websocket log lines, got %d", len(entries))
	}

	foundConnect := false
	foundSend := false
	foundRecv := false
	for _, entry := range entries {
		assertBaseFields(t, entry, "websocket", "sid-ws-1")
		switch entry["event_type"] {
		case "connect":
			foundConnect = true
		case "kline":
			if entry["direction"] == "send" {
				foundSend = true
			}
			if entry["direction"] == "recv" {
				foundRecv = true
			}
		}
	}

	if !foundConnect || !foundSend || !foundRecv {
		t.Fatalf("expected connect/send/recv websocket events, got connect=%v send=%v recv=%v", foundConnect, foundSend, foundRecv)
	}
}

func TestClientSendTruncatesFrameViaLoggerContract(t *testing.T) {
	logger, outputDir := newLoggerForTest(t)

	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
	server := newTCP4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade failed: %v", err)
			return
		}
		defer conn.Close()

		_, _, err = conn.ReadMessage()
		if err != nil {
			t.Errorf("server read failed: %v", err)
			return
		}
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	client := New(websocket.DefaultDialer, logger)

	if err := client.Connect(context.Background(), wsURL+"/stream", nil); err != nil {
		t.Fatalf("connect failed: %v", err)
	}

	longFrame := strings.Repeat("x", elog.MaxMessageLen+100)
	if err := client.Send(context.Background(), "kline", []byte(longFrame)); err != nil {
		t.Fatalf("send failed: %v", err)
	}

	entries := readAllJSONLines(t, filepath.Join(outputDir, "websocket.log"))
	var sendEntry map[string]any
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		if entry["direction"] == "send" {
			sendEntry = entry
			break
		}
	}

	if sendEntry == nil {
		t.Fatal("send entry not found")
	}

	frame, ok := sendEntry["frame"].(string)
	if !ok {
		t.Fatalf("expected frame string, got %T", sendEntry["frame"])
	}
	if !strings.HasSuffix(frame, "...(truncated)") {
		t.Fatalf("expected truncated suffix, got frame len=%d", len(frame))
	}
}

func newLoggerForTest(t *testing.T) (elog.Logger, string) {
	t.Helper()

	outputDir := t.TempDir()
	logger, err := elog.NewLogger(&elog.Config{
		OutputDir: outputDir,
		LocalFile: elog.LocalFileConfig{Enabled: true},
	})
	if err != nil {
		t.Fatalf("new logger failed: %v", err)
	}
	t.Cleanup(func() {
		_ = logger.Close()
	})
	return logger, outputDir
}

func newTCP4Server(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp4 failed: %v", err)
	}
	srv := httptest.NewUnstartedServer(handler)
	srv.Listener = ln
	srv.Start()
	return srv
}

func readAllJSONLines(t *testing.T, path string) []map[string]any {
	t.Helper()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read log file failed: %v", err)
	}
	rawLines := strings.Split(strings.TrimSpace(string(data)), "\n")
	out := make([]map[string]any, 0, len(rawLines))
	for _, line := range rawLines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("unmarshal line failed: %v", err)
		}
		out = append(out, entry)
	}
	return out
}

func assertBaseFields(t *testing.T, entry map[string]any, expectedType, expectedSessionID string) {
	t.Helper()

	if entry["type"] != expectedType {
		t.Fatalf("expected type=%s got %v", expectedType, entry["type"])
	}
	if _, ok := entry["timestamp"]; !ok {
		t.Fatal("expected timestamp")
	}
	if _, ok := entry["log_time"]; !ok {
		t.Fatal("expected log_time")
	}
	if _, ok := entry["level"]; !ok {
		t.Fatal("expected level")
	}
	if entry["session_id"] != expectedSessionID {
		t.Fatalf("expected session_id=%s got %v", expectedSessionID, entry["session_id"])
	}
}
