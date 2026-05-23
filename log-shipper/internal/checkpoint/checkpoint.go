package checkpoint

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

type Checkpoint struct {
	File         string `json:"file"`
	Inode        uint64 `json:"inode"`
	Offset       int64  `json:"offset"`
	LastModified string `json:"last_modified"`
}

type Manager struct {
	dir         string
	checkpoints map[string]*Checkpoint
	mu          sync.RWMutex
}

func NewManager(dir string) (*Manager, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	return &Manager{
		dir:         dir,
		checkpoints: make(map[string]*Checkpoint),
	}, nil
}

func (m *Manager) logTypeToFile(logType string) string {
	encoded := base64.RawURLEncoding.EncodeToString([]byte(logType))
	return filepath.Join(m.dir, encoded+".json")
}

func (m *Manager) Get(logType string) (*Checkpoint, error) {
	m.mu.RLock()
	if cp, ok := m.checkpoints[logType]; ok {
		m.mu.RUnlock()
		return cp, nil
	}
	m.mu.RUnlock()

	m.mu.Lock()
	defer m.mu.Unlock()

	// Re-check after acquiring write lock to avoid a race between the unlock and re-lock.
	if cp, ok := m.checkpoints[logType]; ok {
		return cp, nil
	}

	path := m.logTypeToFile(logType)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return &Checkpoint{Offset: 0, Inode: 0}, nil
		}
		return nil, err
	}

	var cp Checkpoint
	if err := json.Unmarshal(data, &cp); err != nil {
		return nil, err
	}

	m.checkpoints[logType] = &cp
	return &cp, nil
}

func (m *Manager) Save(logType string, cp *Checkpoint) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	path := m.logTypeToFile(logType)
	data, err := json.Marshal(cp)
	if err != nil {
		return fmt.Errorf("marshal checkpoint: %w", err)
	}

	if err := os.WriteFile(path, data, 0644); err != nil {
		return fmt.Errorf("write checkpoint: %w", err)
	}

	m.checkpoints[logType] = cp
	return nil
}
