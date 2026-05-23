package harvester

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/hushine-tech/golang-lib/log-shipper/internal/checkpoint"
	"github.com/hushine-tech/golang-lib/log-shipper/internal/config"
)

func TestDiscoverFilesHonorsPatterns(t *testing.T) {
	dir := t.TempDir()
	checkpointDir := filepath.Join(dir, ".shipper", "checkpoints")
	if err := os.WriteFile(filepath.Join(dir, "system.log"), []byte("line\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ignored.txt"), []byte("line\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cpManager, err := checkpoint.NewManager(checkpointDir)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHarvester(&config.Config{
		Shipper: config.ShipperConfig{
			WatchDir:      dir,
			Patterns:      []string{"system*.log"},
			CheckpointDir: checkpointDir,
		},
	}, cpManager, nil)

	files, err := h.discoverFiles()
	if err != nil {
		t.Fatalf("discoverFiles() error = %v", err)
	}
	want := []string{filepath.Join(dir, "system.log")}
	if len(files) != len(want) || files[0] != want[0] {
		t.Fatalf("discoverFiles() = %v, want %v", files, want)
	}
}

func TestHarvestFileDoesNotAdvanceCheckpointOnSendError(t *testing.T) {
	dir := t.TempDir()
	checkpointDir := filepath.Join(dir, ".shipper", "checkpoints")
	path := filepath.Join(dir, "system.log")
	line := `{"message":"ok"}`
	if err := os.WriteFile(path, []byte(line+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cpManager, err := checkpoint.NewManager(checkpointDir)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHarvester(&config.Config{
		Shipper: config.ShipperConfig{
			WatchDir:      dir,
			Patterns:      []string{"*.log"},
			CheckpointDir: checkpointDir,
		},
	}, cpManager, nil)
	h.sendBatch = func(string, []harvestedEntry) ([]sendResult, error) {
		return nil, fmt.Errorf("es unavailable")
	}

	if err := h.harvestFile(path); err == nil {
		t.Fatal("harvestFile() should fail when sendBatch returns an error")
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := cpManager.Get(checkpointKey("system", path, fileInode(info)))
	if err != nil {
		t.Fatal(err)
	}
	if cp.Offset != 0 {
		t.Fatalf("checkpoint offset = %d, want 0", cp.Offset)
	}
}

func TestHarvestFileCommitsContiguousSuccessPrefix(t *testing.T) {
	dir := t.TempDir()
	checkpointDir := filepath.Join(dir, ".shipper", "checkpoints")
	path := filepath.Join(dir, "system.log")
	line1 := `{"message":"ok1"}`
	line2 := `{"message":"drop"}`
	line3 := `{"message":"retry"}`
	if err := os.WriteFile(path, []byte(line1+"\n"+line2+"\n"+line3+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cpManager, err := checkpoint.NewManager(checkpointDir)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHarvester(&config.Config{
		Shipper: config.ShipperConfig{
			WatchDir:      dir,
			Patterns:      []string{"*.log"},
			CheckpointDir: checkpointDir,
		},
	}, cpManager, nil)
	h.sendBatch = func(_ string, entries []harvestedEntry) ([]sendResult, error) {
		if len(entries) != 3 {
			t.Fatalf("entries len = %d, want 3", len(entries))
		}
		return []sendResult{
			{status: 201},
			{status: 400, permanent: true, reason: "mapper_parsing_exception"},
			{status: 429, reason: "busy"},
		}, nil
	}

	if err := h.harvestFile(path); err == nil {
		t.Fatal("harvestFile() should return retryable failure")
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := cpManager.Get(checkpointKey("system", path, fileInode(info)))
	if err != nil {
		t.Fatal(err)
	}

	wantOffset := int64(len(line1) + 1 + len(line2) + 1)
	if cp.Offset != wantOffset {
		t.Fatalf("checkpoint offset = %d, want %d", cp.Offset, wantOffset)
	}
}
