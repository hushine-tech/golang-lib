package httpclient

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	elog "github.com/hushine-tech/golang-lib/pkg/log"
)

type errorDoer struct {
	err error
}

func (d errorDoer) Do(req *http.Request) (*http.Response, error) {
	return nil, d.err
}

func TestClientDoSuccessLogsExtAPIEntry(t *testing.T) {
	logger, outputDir := newLoggerForTest(t)

	srv := newTCP4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	client := New(http.DefaultClient, logger, "Binance")

	req, err := http.NewRequest(http.MethodPost, srv.URL+"/api/v3/order?symbol=BTCUSDT", strings.NewReader(`{"qty":1}`))
	if err != nil {
		t.Fatalf("new request failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	ctx := elog.WithSessionID(context.Background(), "sid-http-success")
	resp, err := client.Do(ctx, req)
	if err != nil {
		t.Fatalf("do request failed: %v", err)
	}
	defer resp.Body.Close()

	entry := readLastJSONLine(t, filepath.Join(outputDir, "ext_api.log"))
	assertBaseFields(t, entry, "ext_api", "sid-http-success")

	if entry["api_name"] != "Binance" {
		t.Fatalf("expected api_name Binance, got %v", entry["api_name"])
	}
	if entry["url"] != "POST /api/v3/order" {
		t.Fatalf("expected url with method and path, got %v", entry["url"])
	}
	if entry["http_status"] != float64(200) {
		t.Fatalf("expected status 200, got %v", entry["http_status"])
	}
}

func TestClientDoErrorPathLogsEntry(t *testing.T) {
	logger, outputDir := newLoggerForTest(t)
	client := New(errorDoer{err: errors.New("network down")}, logger, "Binance")

	req, err := http.NewRequest(http.MethodGet, "https://example.com/api/v3/time", nil)
	if err != nil {
		t.Fatalf("new request failed: %v", err)
	}

	ctx := elog.WithSessionID(context.Background(), "sid-http-error")
	_, callErr := client.Do(ctx, req)
	if callErr == nil {
		t.Fatal("expected error to propagate")
	}

	entry := readLastJSONLine(t, filepath.Join(outputDir, "ext_api.log"))
	assertBaseFields(t, entry, "ext_api", "sid-http-error")
	if entry["http_status"] != float64(0) {
		t.Fatalf("expected status 0 on network error, got %v", entry["http_status"])
	}
	if !strings.Contains(entry["response_body"].(string), "network down") {
		t.Fatalf("expected response_body to include error, got %v", entry["response_body"])
	}
}

func TestClientDoNon2xxLogsStatus(t *testing.T) {
	logger, outputDir := newLoggerForTest(t)

	srv := newTCP4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "bad request", http.StatusBadRequest)
	}))
	defer srv.Close()

	client := New(http.DefaultClient, logger, "Binance")
	reqURL, _ := url.Parse(srv.URL + "/api/v3/order")
	req := &http.Request{
		Method: http.MethodGet,
		URL:    reqURL,
		Header: make(http.Header),
	}

	_, err := client.Do(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	entry := readLastJSONLine(t, filepath.Join(outputDir, "ext_api.log"))
	if entry["http_status"] != float64(http.StatusBadRequest) {
		t.Fatalf("expected status 400, got %v", entry["http_status"])
	}
}

func TestClientDo_PropagatesSessionIDHeader(t *testing.T) {
	logger, _ := newLoggerForTest(t)

	var receivedSID string
	srv := newTCP4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedSID = r.Header.Get("X-Session-ID")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := New(http.DefaultClient, logger, "test")
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/test", nil)
	ctx := elog.WithSessionID(context.Background(), "sess-propagate-123")
	resp, err := client.Do(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	if receivedSID != "sess-propagate-123" {
		t.Errorf("downstream received X-Session-ID = %q, want sess-propagate-123", receivedSID)
	}
}

func TestClientDo_NoSessionID_NoHeader(t *testing.T) {
	logger, _ := newLoggerForTest(t)

	var receivedSID string
	srv := newTCP4Server(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedSID = r.Header.Get("X-Session-ID")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := New(http.DefaultClient, logger, "test")
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/test", nil)
	// Fresh context with no session_id
	resp, err := client.Do(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	if receivedSID != "" {
		t.Errorf("should not set X-Session-ID when context has no session, got %q", receivedSID)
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

func readLastJSONLine(t *testing.T, path string) map[string]any {
	t.Helper()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read log failed: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) == 0 {
		t.Fatal("expected at least one log line")
	}

	out := map[string]any{}
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &out); err != nil {
		t.Fatalf("unmarshal log line failed: %v", err)
	}

	return out
}

func assertBaseFields(t *testing.T, entry map[string]any, expectedType, expectedSessionID string) {
	t.Helper()

	if entry["type"] != expectedType {
		t.Fatalf("expected type %s, got %v", expectedType, entry["type"])
	}
	if _, ok := entry["timestamp"]; !ok {
		t.Fatal("expected timestamp field")
	}
	if _, ok := entry["log_time"]; !ok {
		t.Fatal("expected log_time field")
	}
	if _, ok := entry["level"]; !ok {
		t.Fatal("expected level field")
	}
	if entry["session_id"] != expectedSessionID {
		t.Fatalf("expected session_id %s, got %v", expectedSessionID, entry["session_id"])
	}
	if _, ok := entry["message"]; !ok {
		t.Fatal("expected message field")
	}
}
