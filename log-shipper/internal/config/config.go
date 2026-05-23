package config

import (
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Shipper       ShipperConfig       `yaml:"shipper"`
	Elasticsearch ElasticsearchConfig `yaml:"elasticsearch"`
	Buffer        BufferConfig        `yaml:"buffer"`
}

type ShipperConfig struct {
	WatchDir      string        `yaml:"watch_dir"`
	Patterns      []string      `yaml:"patterns"`
	Interval      time.Duration `yaml:"interval"`
	CheckpointDir string        `yaml:"checkpoint_dir"`
}

type ElasticsearchConfig struct {
	Addresses   []string `yaml:"addresses"`
	IndexPrefix string   `yaml:"index_prefix"`
	Username    string   `yaml:"username"`
	Password    string   `yaml:"password"`
	TLSEnabled  bool     `yaml:"tls_enabled"`
}

type BufferConfig struct {
	Size          int           `yaml:"size"`
	MaxRetries    int           `yaml:"max_retries"`
	RetryBaseDelay time.Duration `yaml:"retry_base_delay"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}

	setDefaults(&cfg)
	return &cfg, nil
}

func setDefaults(cfg *Config) {
	if cfg.Shipper.WatchDir == "" {
		cfg.Shipper.WatchDir = "/var/log/app"
	}
	if cfg.Shipper.Patterns == nil {
		cfg.Shipper.Patterns = []string{"*.log"}
	}
	if cfg.Shipper.Interval == 0 {
		cfg.Shipper.Interval = time.Second
	}
	if cfg.Shipper.CheckpointDir == "" {
		cfg.Shipper.CheckpointDir = "/var/log/app/.shipper/checkpoints"
	}
	if cfg.Elasticsearch.IndexPrefix == "" {
		cfg.Elasticsearch.IndexPrefix = "app-logs"
	}
	if cfg.Buffer.Size == 0 {
		cfg.Buffer.Size = 10000
	}
	if cfg.Buffer.MaxRetries == 0 {
		cfg.Buffer.MaxRetries = 3
	}
	if cfg.Buffer.RetryBaseDelay == 0 {
		cfg.Buffer.RetryBaseDelay = time.Second
	}
}
