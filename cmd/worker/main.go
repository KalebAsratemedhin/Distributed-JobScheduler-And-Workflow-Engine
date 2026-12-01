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
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/ledger"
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

	// SIGINT/SIGTERM cancel ctx: the executor stops claiming, gives
	// in-flight tasks SHUTDOWN_GRACE to finish, then cancels and releases
	// the rest (T9) and returns.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := store.Open(ctx, cfg.DatabaseURL, cfg.NodeID)
	if err != nil {
		return err
	}
	defer pool.Close()

	reg := task.NewRegistry()
	task.RegisterDemo(reg)
	// The ledger shares the engine's database (and pool) for convenience
	// only; treat it as an external system (see package ledger).
	task.RegisterLedger(reg, ledger.New(pool))

	logger.Info("starting worker", "config", cfg, "task_types", reg.Types())
	e := worker.New(store.New(pool), reg, worker.Config{
		WorkerID:          cfg.NodeID,
		Concurrency:       cfg.WorkerConcurrency,
		Lease:             cfg.LeaseDuration,
		HeartbeatInterval: cfg.HeartbeatInterval,
		PollInterval:      cfg.PollInterval,
		ShutdownGrace:     cfg.ShutdownGrace,
	}, logger)
	err = e.Run(ctx)
	s := e.Stats()
	logger.Info("worker stopped", "leases_lost", s.LeasesLost,
		"zombie_writes_rejected", s.ZombieWritesRejected, "heartbeat_failures", s.HeartbeatFailures)
	return err
}
