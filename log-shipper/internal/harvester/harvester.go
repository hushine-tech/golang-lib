package harvester

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
	"github.com/hushine-tech/golang-lib/log-shipper/internal/checkpoint"
	"github.com/hushine-tech/golang-lib/log-shipper/internal/config"
	"github.com/hushine-tech/golang-lib/log-shipper/internal/rotation"
)

type Harvester struct {
	cfg       *config.Config
	cpManager *checkpoint.Manager
	esClient  *elasticsearch.Client
	stopCh    chan struct{}
	wg        sync.WaitGroup
	sendBatch func(logType string, entries []harvestedEntry) ([]sendResult, error)
}

type harvestedEntry struct {
	line       string
	docID      string
	nextOffset int64
}

type sendResult struct {
	permanent bool
	status    int
	reason    string
}

type bulkItemError struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

type bulkResponseItem struct {
	Status int            `json:"status"`
	Error  *bulkItemError `json:"error,omitempty"`
}

type bulkResponse struct {
	Errors bool                          `json:"errors"`
	Items  []map[string]bulkResponseItem `json:"items"`
}

func NewHarvester(cfg *config.Config, cpManager *checkpoint.Manager, esClient *elasticsearch.Client) *Harvester {
	h := &Harvester{
		cfg:       cfg,
		cpManager: cpManager,
		esClient:  esClient,
		stopCh:    make(chan struct{}),
	}
	h.sendBatch = h.sendToES
	return h
}

func (h *Harvester) Start(ctx context.Context) error {
	h.wg.Add(1)
	go h.run(ctx)
	return nil
}

func (h *Harvester) Stop() error {
	close(h.stopCh)
	h.wg.Wait()
	return nil
}

func (h *Harvester) run(ctx context.Context) {
	defer h.wg.Done()

	h.harvestAll()

	ticker := time.NewTicker(h.cfg.Shipper.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			h.harvestAll()
			return
		case <-h.stopCh:
			h.harvestAll()
			return
		case <-ticker.C:
			h.harvestAll()
		}
	}
}

func (h *Harvester) harvestAll() {
	files, err := h.discoverFiles()
	if err != nil {
		log.Printf("[harvester] discover files: %v", err)
		return
	}

	for _, path := range files {
		if err := h.harvestFile(path); err != nil {
			log.Printf("[harvester] harvest %s: %v", path, err)
		}
	}
}

func (h *Harvester) discoverFiles() ([]string, error) {
	seen := make(map[string]struct{})
	files := make([]string, 0)

	for _, pattern := range h.cfg.Shipper.Patterns {
		globPattern := pattern
		if !filepath.IsAbs(globPattern) {
			globPattern = filepath.Join(h.cfg.Shipper.WatchDir, globPattern)
		}

		matches, err := filepath.Glob(globPattern)
		if err != nil {
			return nil, fmt.Errorf("glob %q: %w", globPattern, err)
		}

		for _, match := range matches {
			info, err := os.Stat(match)
			if err != nil || info.IsDir() {
				continue
			}
			if _, ok := seen[match]; ok {
				continue
			}
			seen[match] = struct{}{}
			files = append(files, match)
		}
	}

	sort.Strings(files)
	return files, nil
}

func (h *Harvester) harvestFile(path string) error {
	stat, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if stat.IsDir() {
		return nil
	}

	inode := fileInode(stat)
	logType := rotation.GuessLogType(path)
	cpKey := checkpointKey(logType, path, inode)
	cp, err := h.cpManager.Get(cpKey)
	if err != nil {
		return fmt.Errorf("get checkpoint: %w", err)
	}

	if cp.Offset > stat.Size() {
		cp.Offset = 0
	}

	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}
	defer file.Close()

	if _, err := file.Seek(cp.Offset, io.SeekStart); err != nil {
		return fmt.Errorf("seek to offset %d: %w", cp.Offset, err)
	}

	entries, err := readEntries(file, cp.Offset, inode)
	if err != nil {
		return fmt.Errorf("read entries: %w", err)
	}
	if len(entries) == 0 {
		return nil
	}

	results, err := h.sendBatch(logType, entries)
	if err != nil {
		return err
	}

	checkpointOffset := cp.Offset
	firstRetryable := -1
	for i, result := range results {
		if result.status >= 200 && result.status < 300 {
			checkpointOffset = entries[i].nextOffset
			continue
		}
		if result.permanent {
			log.Printf(
				"[harvester] dropping line file=%s inode=%d offset=%d status=%d reason=%s",
				path, inode, entries[i].nextOffset, result.status, result.reason,
			)
			checkpointOffset = entries[i].nextOffset
			continue
		}
		firstRetryable = i
		break
	}

	if checkpointOffset != cp.Offset {
		cp.File = path
		cp.Inode = inode
		cp.Offset = checkpointOffset
		cp.LastModified = stat.ModTime().Format(time.RFC3339)
		if err := h.cpManager.Save(cpKey, cp); err != nil {
			return fmt.Errorf("save checkpoint: %w", err)
		}
	}

	if firstRetryable >= 0 {
		return fmt.Errorf(
			"retryable Elasticsearch failure at offset %d status=%d reason=%s",
			entries[firstRetryable].nextOffset,
			results[firstRetryable].status,
			results[firstRetryable].reason,
		)
	}
	return nil
}

func readEntries(file *os.File, startOffset int64, inode uint64) ([]harvestedEntry, error) {
	reader := bufio.NewReader(file)
	offset := startOffset
	entries := make([]harvestedEntry, 0)

	for {
		lineBytes, err := reader.ReadBytes('\n')
		if len(lineBytes) > 0 {
			nextOffset := offset + int64(len(lineBytes))
			line := strings.TrimRight(string(lineBytes), "\r\n")
			entries = append(entries, harvestedEntry{
				line:       line,
				docID:      fileDocumentID(inode, offset),
				nextOffset: nextOffset,
			})
			offset = nextOffset
		}

		if err == nil {
			continue
		}
		if err == io.EOF {
			return entries, nil
		}
		return nil, err
	}
}

func (h *Harvester) sendToES(logType string, entries []harvestedEntry) ([]sendResult, error) {
	results := make([]sendResult, len(entries))
	if len(entries) == 0 {
		return results, nil
	}

	indexName := fmt.Sprintf(
		"%s-%s-%s",
		h.cfg.Elasticsearch.IndexPrefix,
		logType,
		time.Now().Format("2006.01.02"),
	)

	var buf bytes.Buffer
	requestIndexes := make([]int, 0, len(entries))
	for i, entry := range entries {
		payload := bytes.TrimSpace([]byte(entry.line))
		if len(payload) == 0 || !json.Valid(payload) {
			results[i] = sendResult{
				permanent: true,
				status:    http.StatusBadRequest,
				reason:    "invalid json",
			}
			continue
		}

		meta := fmt.Sprintf(`{"index":{"_index":"%s","_id":"%s"}}`, indexName, entry.docID)
		buf.WriteString(meta)
		buf.WriteByte('\n')
		buf.Write(payload)
		buf.WriteByte('\n')
		requestIndexes = append(requestIndexes, i)
	}

	if len(requestIndexes) == 0 {
		return results, nil
	}

	resp, err := esapi.BulkRequest{
		Body: bytes.NewReader(buf.Bytes()),
	}.Do(context.Background(), h.esClient.Transport)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.IsError() {
		return nil, fmt.Errorf("es bulk status %s: %s", resp.Status(), string(body))
	}

	var bulkResp bulkResponse
	if err := json.Unmarshal(body, &bulkResp); err != nil {
		return nil, fmt.Errorf("decode bulk response: %w", err)
	}
	if len(bulkResp.Items) != len(requestIndexes) {
		return nil, fmt.Errorf("bulk response item count mismatch: got=%d want=%d", len(bulkResp.Items), len(requestIndexes))
	}

	for i, item := range bulkResp.Items {
		respItem, ok := item["index"]
		if !ok {
			return nil, fmt.Errorf("bulk response missing index action at item %d", i)
		}

		origIdx := requestIndexes[i]
		results[origIdx] = sendResult{
			status: respItem.Status,
			reason: bulkItemReason(respItem),
		}
		if respItem.Status >= 200 && respItem.Status < 300 {
			continue
		}
		if !isRetryableStatus(respItem.Status) {
			results[origIdx].permanent = true
		}
	}

	return results, nil
}

func fileInode(info os.FileInfo) uint64 {
	if sys, ok := info.Sys().(*syscall.Stat_t); ok {
		return sys.Ino
	}
	return 0
}

func checkpointKey(logType, path string, inode uint64) string {
	if inode != 0 {
		return fmt.Sprintf("%s:%d", logType, inode)
	}
	return fmt.Sprintf("%s:%s", logType, filepath.Base(path))
}

func fileDocumentID(inode uint64, offset int64) string {
	return fmt.Sprintf("%d:%d", inode, offset)
}

func bulkItemReason(item bulkResponseItem) string {
	if item.Error == nil {
		return ""
	}
	if item.Error.Type == "" {
		return item.Error.Reason
	}
	if item.Error.Reason == "" {
		return item.Error.Type
	}
	return item.Error.Type + ": " + item.Error.Reason
}

func isRetryableStatus(status int) bool {
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
}
