package rotation

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var knownLogTypes = []string{
	"grpc_access",
	"grpc_ext",
	"kafka_sent",
	"kafka_recv",
	"websocket",
	"ext_api",
	"system",
	"access",
	"sql",
	"root",
}

type Rotator struct {
	watchDir string
	logTypes []string
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

func NewRotator(watchDir string, logTypes []string) *Rotator {
	return &Rotator{
		watchDir: watchDir,
		logTypes: logTypes,
		stopCh:   make(chan struct{}),
	}
}

func (r *Rotator) Start() {
	r.wg.Add(1)
	go r.run()
}

func (r *Rotator) Stop() error {
	close(r.stopCh)
	r.wg.Wait()
	return nil
}

func (r *Rotator) run() {
	defer r.wg.Done()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	lastHour := time.Now().Hour()
	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			now := time.Now()
			currentHour := now.Hour()

			if currentHour != lastHour {
				lastHour = currentHour
				r.rotateAll()
			}
		}
	}
}

func (r *Rotator) rotateAll() {
	now := time.Now()
	archiveSuffix := now.Format("20060102_150000")

	for _, logType := range r.logTypes {
		r.rotate(logType, archiveSuffix)
	}
}

func (r *Rotator) rotate(logType, archiveSuffix string) {
	logFilePath := filepath.Join(r.watchDir, logType+".log")
	archivePath := filepath.Join(r.watchDir, logType+"_"+archiveSuffix+".log")

	if _, err := os.Stat(logFilePath); os.IsNotExist(err) {
		return
	}

	if _, err := os.Stat(archivePath); err == nil {
		return
	}

	if err := os.Rename(logFilePath, archivePath); err != nil {
		return
	}

	_ = r.CreateIfMissing(logType)
}

func (r *Rotator) ShouldCreateNew(logType string) bool {
	logFilePath := filepath.Join(r.watchDir, logType+".log")
	_, err := os.Stat(logFilePath)
	return os.IsNotExist(err)
}

func (r *Rotator) CreateIfMissing(logType string) error {
	if !r.ShouldCreateNew(logType) {
		return nil
	}

	logFilePath := filepath.Join(r.watchDir, logType+".log")
	f, err := os.Create(logFilePath)
	if err != nil {
		return err
	}
	return f.Close()
}

func GuessLogType(filename string) string {
	name := filepath.Base(filename)
	name = strings.TrimSuffix(name, filepath.Ext(name))

	for _, logType := range knownLogTypes {
		if name == logType || strings.HasPrefix(name, logType+"_") {
			return logType
		}
	}
	return "root"
}

func DefaultLogTypes() []string {
	out := make([]string, len(knownLogTypes))
	copy(out, knownLogTypes)
	return out
}
