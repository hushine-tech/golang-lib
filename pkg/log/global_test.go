package log

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSafeBackendCall_NormalExecution(t *testing.T) {
	called := false
	safeBackendCall(func() {
		called = true
	})
	if !called {
		t.Error("function should have been called")
	}
}

func TestSafeBackendCall_PanicSwallowed(t *testing.T) {
	// Capture stderr
	oldStderr := os.Stderr
	r, w, _ := os.Pipe()
	os.Stderr = w

	safeBackendCall(func() {
		panic("test backend panic")
	})

	w.Close()
	os.Stderr = oldStderr

	var buf bytes.Buffer
	buf.ReadFrom(r)
	output := buf.String()

	if !strings.Contains(output, "test backend panic") {
		t.Errorf("stderr should contain panic value, got: %q", output)
	}
	if !strings.Contains(output, "goroutine") {
		t.Errorf("stderr should contain stack trace, got: %q", output)
	}
}

func TestSafeBackendCall_IndependentIsolation(t *testing.T) {
	// First call panics, second should still run
	secondCalled := false

	oldStderr := os.Stderr
	_, w, _ := os.Pipe()
	os.Stderr = w

	safeBackendCall(func() {
		panic("first panics")
	})
	safeBackendCall(func() {
		secondCalled = true
	})

	w.Close()
	os.Stderr = oldStderr

	if !secondCalled {
		t.Error("second backend call should still execute after first panics")
	}
}

func TestInitLog_IgnoresSubsequentConfigPathAfterSuccess(t *testing.T) {
	resetGlobalLogger(t)

	configPath := writeTestLogConfig(t)
	if err := InitLog(configPath); err != nil {
		t.Fatalf("InitLog() first call error = %v", err)
	}

	missingPath := filepath.Join(t.TempDir(), "missing-log.json")
	if err := InitLog(missingPath); err != nil {
		t.Fatalf("InitLog() second call should reuse initialized logger, got %v", err)
	}
}

func TestInitLogWithConfig_AllowsRetryAfterClose(t *testing.T) {
	resetGlobalLogger(t)

	badCfg := &Config{
		LocalFile: LocalFileConfig{Enabled: true},
	}
	if err := InitLogWithConfig(badCfg); err == nil {
		t.Fatal("InitLogWithConfig() with invalid config should fail")
	}

	if err := Close(); err != nil {
		t.Fatalf("Close() after failed init error = %v", err)
	}

	goodCfg := &Config{
		OutputDir: filepath.Join(t.TempDir(), "logs"),
		LocalFile: LocalFileConfig{Enabled: true},
	}
	if err := InitLogWithConfig(goodCfg); err != nil {
		t.Fatalf("InitLogWithConfig() should succeed after Close(), got %v", err)
	}
}

func resetGlobalLogger(t *testing.T) {
	t.Helper()

	if err := Close(); err != nil {
		t.Fatalf("Close() setup error = %v", err)
	}

	t.Cleanup(func() {
		if err := Close(); err != nil {
			t.Fatalf("Close() cleanup error = %v", err)
		}
	})
}

func writeTestLogConfig(t *testing.T) string {
	t.Helper()

	dir := t.TempDir()
	configPath := filepath.Join(dir, "log.json")
	config := []byte(`{"output_dir":"` + filepath.Join(dir, "logs") + `","local_file":{"enabled":true},"kafka":{"enabled":false}}`)

	if err := os.WriteFile(configPath, config, 0644); err != nil {
		t.Fatalf("os.WriteFile() error = %v", err)
	}

	return configPath
}
