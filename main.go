package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"kafentry/config"
	"kafentry/kafka"
	"kafentry/metrics"
	"kafentry/server"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg, err := config.Load(os.Getenv("CONFIG_PATH"))
	if err != nil {
		logger.Error("fatal startup error", "error", err)
		os.Exit(1)
	}

	reporter := metrics.NewReporter(cfg.Metrics, cfg.Cluster, logger.With("scope", "metrics"))
	collector := kafka.NewMetadataCollector(cfg.Cluster, logger.With("scope", "collector:"+cfg.Cluster.Name), reporter)
	srv := server.New(cfg.Server, collector, logger.With("scope", "server:"+cfg.Cluster.Name), reporter)

	if err := srv.Start(); err != nil {
		logger.Error("fatal startup error", "error", err)
		os.Exit(1)
	}
	reporter.Start()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	go collector.Start(ctx)
	reporter.StartMetadataAgeUpdater(ctx, collector.SnapshotRefreshedAt)

	<-ctx.Done()
	logger.Info("shutting down")
	if err := srv.Stop(context.Background()); err != nil {
		logger.Error("shutdown failed", "error", err)
		os.Exit(1)
	}
	if err := reporter.Stop(context.Background()); err != nil {
		logger.Error("metrics shutdown failed", "error", err)
		os.Exit(1)
	}
}
