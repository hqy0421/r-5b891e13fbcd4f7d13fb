package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"servicefederator/internal/app"
	"servicefederator/internal/store"
)

func main() {
	var address, databasePath, clusterID string
	var probeInterval time.Duration
	var probeBatch, probeWorkers int
	flag.StringVar(&address, "listen", env("SERVICEFEDERATOR_LISTEN", ":8080"), "HTTP listen address")
	flag.StringVar(&databasePath, "db", env("SERVICEFEDERATOR_DB", "var/servicefederator.db"), "SQLite database path")
	flag.StringVar(&clusterID, "cluster", env("SERVICEFEDERATOR_CLUSTER", "cluster-a"), "local cluster identity")
	flag.DurationVar(&probeInterval, "probe-interval", envDuration("SERVICEFEDERATOR_PROBE_INTERVAL", time.Second), "probe scheduling cycle")
	flag.IntVar(&probeBatch, "probe-batch", envInt("SERVICEFEDERATOR_PROBE_BATCH", 64), "maximum probe tasks admitted per cycle")
	flag.IntVar(&probeWorkers, "probe-workers", envInt("SERVICEFEDERATOR_PROBE_WORKERS", 8), "maximum concurrent probes")
	flag.Parse()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	database, err := store.Open(ctx, databasePath, clusterID)
	if err != nil {
		logger.Error("open store", "error", err)
		os.Exit(1)
	}
	defer database.Close()
	service := app.New(app.Config{Store: database, Logger: logger, ExchangeTimeout: 4 * time.Second,
		ProbeTimeout: 2 * time.Second, ProbeLease: 15 * time.Second,
		ProbeInterval: probeInterval, ProbeBatch: probeBatch, ProbeWorkers: probeWorkers})
	schedulerDone := make(chan struct{})
	go func() {
		defer close(schedulerDone)
		service.ProbeScheduler.Run(ctx)
	}()
	server := &http.Server{Addr: address, Handler: service.Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	go func() {
		logger.Info("servicefederator listening", "address", address, "cluster_id", clusterID, "database", databasePath)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "error", err)
			stop()
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("http shutdown failed", "error", err)
	}
	<-schedulerDone
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func envInt(name string, fallback int) int {
	value, err := strconv.Atoi(os.Getenv(name))
	if err != nil {
		return fallback
	}
	return value
}

func envDuration(name string, fallback time.Duration) time.Duration {
	value, err := time.ParseDuration(os.Getenv(name))
	if err != nil {
		return fallback
	}
	return value
}
