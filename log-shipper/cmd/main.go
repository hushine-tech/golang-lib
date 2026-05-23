package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/hushine-tech/golang-lib/log-shipper/internal/checkpoint"
	"github.com/hushine-tech/golang-lib/log-shipper/internal/config"
	"github.com/hushine-tech/golang-lib/log-shipper/internal/harvester"
	"github.com/hushine-tech/golang-lib/log-shipper/internal/rotation"
)

var (
	configPath = flag.String("config", "config.yaml", "Path to configuration file")
)

func main() {
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	esCfg := elasticsearch.Config{
		Addresses: cfg.Elasticsearch.Addresses,
	}

	if cfg.Elasticsearch.Username != "" {
		esCfg.Username = cfg.Elasticsearch.Username
		esCfg.Password = cfg.Elasticsearch.Password
	}

	esClient, err := elasticsearch.NewClient(esCfg)
	if err != nil {
		log.Fatalf("Failed to create Elasticsearch client: %v", err)
	}

	cpManager, err := checkpoint.NewManager(cfg.Shipper.CheckpointDir)
	if err != nil {
		log.Fatalf("Failed to create checkpoint manager: %v", err)
	}

	logTypes := rotation.DefaultLogTypes()

	rotator := rotation.NewRotator(cfg.Shipper.WatchDir, logTypes)
	rotator.Start()

	h := harvester.NewHarvester(cfg, cpManager, esClient)
	ctx, cancel := context.WithCancel(context.Background())
	if err := h.Start(ctx); err != nil {
		log.Fatalf("Failed to start harvester: %v", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	fmt.Println("Log shipper started. Press Ctrl+C to stop.")

	<-sigCh
	fmt.Println("Shutting down...")

	cancel()
	rotator.Stop()
	h.Stop()

	fmt.Println("Log shipper stopped.")
}
