// Command worker is the worker process of the workflow engine: it claims
// tasks from Postgres and runs them. In Phase 1 it is the whole engine
// besides the API.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/config"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/task"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/worker"
)

func main() {
	if err := run(); err != nil {
		slog.Error("worker exited", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.SlogLevel()})).
		With("component", "worker", "node_id", cfg.NodeID)
	slog.SetDefault(logger)

	// SIGINT/SIGTERM cancel ctx: the executor stops claiming, cancels
	// in-flight handlers and releases their tasks (T9), then returns.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := store.Open(ctx, cfg.DatabaseURL, cfg.NodeID)
	if err != nil {
		return err
	}
	defer pool.Close()

	reg := task.NewRegistry()
	task.RegisterDemo(reg)

	logger.Info("starting worker", "config", cfg, "task_types", reg.Types())
	e := worker.New(store.New(pool), reg, worker.Config{
		WorkerID:     cfg.NodeID,
		Concurrency:  cfg.WorkerConcurrency,
		Lease:        cfg.LeaseDuration,
		PollInterval: cfg.PollInterval,
	}, logger)
	err = e.Run(ctx)
	logger.Info("worker stopped")
	return err
}
