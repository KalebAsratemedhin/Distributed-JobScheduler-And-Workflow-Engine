// Command scheduler is the scheduler process of the workflow engine. In
// Phase 2 it runs the reaper, which recovers tasks from dead or stuck
// workers. Run exactly one instance until Phase 3 adds leader election
// (more would be safe, but would duplicate the work).
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/config"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/scheduler"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

func main() {
	if err := run(); err != nil {
		slog.Error("scheduler exited", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.SlogLevel()})).
		With("component", "scheduler", "node_id", cfg.NodeID)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := store.Open(ctx, cfg.DatabaseURL, cfg.NodeID)
	if err != nil {
		return err
	}
	defer pool.Close()

	logger.Info("starting scheduler", "config", cfg)
	r := scheduler.NewReaper(store.New(pool), scheduler.ReaperConfig{
		Interval: cfg.ReaperInterval,
		// One lease past the timeout: by then the worker has either
		// reported its own timeout or stopped heartbeating (and T7 applies).
		TimeoutGrace: cfg.LeaseDuration,
	}, logger)
	err = r.Run(ctx)
	logger.Info("scheduler stopped")
	return err
}
