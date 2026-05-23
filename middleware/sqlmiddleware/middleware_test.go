package sqlmiddleware

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cerrors "github.com/hushine-tech/golang-lib/pkg/errors"
	"github.com/hushine-tech/golang-lib/pkg/errors/codes"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
)

type stubResult struct {
	rows int64
}

func (r stubResult) LastInsertId() (int64, error) {
	return 0, nil
}

func (r stubResult) RowsAffected() (int64, error) {
	return r.rows, nil
}

type stubExecer struct {
	result sql.Result
	err    error
}

func (s stubExecer) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return s.result, s.err
}

func TestExecContextLogsMutatingStatement(t *testing.T) {
	logger, outputDir := newLoggerForTest(t)
	m := New(stubExecer{result: stubResult{rows: 2}}, logger)

	ctx := elog.WithSessionID(context.Background(), "sid-sql-success")
	_, err := m.ExecContext(ctx, "UPDATE orders SET status='done' WHERE id=1")
	if err != nil {
		t.Fatalf("unexpected exec error: %v", err)
	}

	entry := readLastJSONLine(t, filepath.Join(outputDir, "sql.log"))
	assertBaseFields(t, entry, "sql", "sid-sql-success")
	if entry["statement"] != "UPDATE orders SET status='done' WHERE id=1" {
		t.Fatalf("unexpected statement: %v", entry["statement"])
	}
	if entry["rows_affected"] != float64(2) {
		t.Fatalf("expected rows_affected=2, got %v", entry["rows_affected"])
	}
}

func TestExecContextErrorPathStillLogsAndReturnsError(t *testing.T) {
	logger, outputDir := newLoggerForTest(t)
	m := New(stubExecer{err: errors.New("db timeout")}, logger)

	ctx := elog.WithSessionID(context.Background(), "sid-sql-error")
	_, err := m.ExecContext(ctx, "DELETE FROM orders WHERE id=2")
	if err == nil {
		t.Fatal("expected error to propagate")
	}

	entry := readLastJSONLine(t, filepath.Join(outputDir, "sql.log"))
	assertBaseFields(t, entry, "sql", "sid-sql-error")
	if entry["rows_affected"] != float64(0) {
		t.Fatalf("expected rows_affected=0, got %v", entry["rows_affected"])
	}
}

func TestExecContextSkipsReadOnlyStatements(t *testing.T) {
	logger, outputDir := newLoggerForTest(t)
	m := New(stubExecer{result: stubResult{rows: 1}}, logger)

	_, err := m.ExecContext(context.Background(), "SELECT * FROM orders")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	data, err := os.ReadFile(filepath.Join(outputDir, "sql.log"))
	if err != nil {
		t.Fatalf("read sql log failed: %v", err)
	}
	if strings.TrimSpace(string(data)) != "" {
		t.Fatalf("expected no sql logs for SELECT, got %s", string(data))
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

func readLastJSONLine(t *testing.T, path string) map[string]any {
	t.Helper()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read log failed: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) == 0 {
		t.Fatal("expected log line")
	}

	entry := map[string]any{}
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &entry); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	return entry
}

func assertBaseFields(t *testing.T, entry map[string]any, expectedType, expectedSessionID string) {
	t.Helper()

	if entry["type"] != expectedType {
		t.Fatalf("expected type=%s, got %v", expectedType, entry["type"])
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
		t.Fatalf("expected session_id=%s, got %v", expectedSessionID, entry["session_id"])
	}
}

// --- Panic recovery tests ---

type panicExecer struct{}

func (p panicExecer) ExecContext(_ context.Context, _ string, _ ...any) (sql.Result, error) {
	panic("driver: bad conn")
}

type mockSQLLogger struct {
	sqlEntries []elog.SQLLogEntry
	fatalMsgs  []string
}

func (m *mockSQLLogger) SQL(_ context.Context, entry elog.SQLLogEntry) {
	m.sqlEntries = append(m.sqlEntries, entry)
}

func (m *mockSQLLogger) Fatal(_ context.Context, _ string, msg string) {
	m.fatalMsgs = append(m.fatalMsgs, msg)
}

type panicFatalSQLLogger struct{ mockSQLLogger }

func (p *panicFatalSQLLogger) Fatal(_ context.Context, _ string, _ string) {
	panic("logger fatal panic")
}

func TestExecContext_PanicReturnsCommonError(t *testing.T) {
	logger := &mockSQLLogger{}
	m := New(panicExecer{}, logger)

	_, err := m.ExecContext(context.Background(), "INSERT INTO t VALUES(1)")
	if err == nil {
		t.Fatal("expected error from panic recovery")
	}
	if !strings.Contains(err.Error(), "driver: bad conn") {
		t.Errorf("error = %q, should contain panic value", err.Error())
	}
	// Verify it's a CommonError with correct code
	if got := cerrors.Code(err); got != codes.Internal {
		t.Errorf("Code = %d, want %d (Internal)", got, codes.Internal)
	}
	if got := cerrors.Source(err); got != "middleware/sqlmiddleware" {
		t.Errorf("Source = %q, want middleware/sqlmiddleware", got)
	}
	if len(logger.fatalMsgs) != 1 {
		t.Fatalf("expected 1 Fatal call, got %d", len(logger.fatalMsgs))
	}
}

func TestExecContext_PanicOnSelectReturnsError(t *testing.T) {
	logger := &mockSQLLogger{}
	m := New(panicExecer{}, logger)

	_, err := m.ExecContext(context.Background(), "SELECT * FROM t")
	if err == nil {
		t.Fatal("expected error from panic recovery")
	}
	if !strings.Contains(err.Error(), "driver: bad conn") {
		t.Errorf("error = %q, should contain panic value", err.Error())
	}
}

func TestExecContext_PanicLoggerPanic(t *testing.T) {
	logger := &panicFatalSQLLogger{}
	m := New(panicExecer{}, logger)

	_, err := m.ExecContext(context.Background(), "INSERT INTO t VALUES(1)")
	if err == nil {
		t.Fatal("expected error from panic recovery")
	}
	// Should not crash even when logger panics
}

func TestExecContext_NilLoggerPanic(t *testing.T) {
	m := New(panicExecer{}, nil)

	_, err := m.ExecContext(context.Background(), "INSERT INTO t VALUES(1)")
	if err == nil {
		t.Fatal("expected error from panic recovery")
	}
	if !strings.Contains(err.Error(), "driver: bad conn") {
		t.Errorf("error = %q, should contain panic value", err.Error())
	}
}
