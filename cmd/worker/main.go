// Command worker is the worker process of the workflow engine: it claims
// tasks from Postgres and runs them.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/config"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/ledger"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/observability"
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
	logger := observability.NewLogger(os.Stdout, "worker", cfg.NodeID, cfg.SlogLevel())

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
	s := store.New(pool)

	reg := task.NewRegistry()
	task.RegisterDemo(reg)
	// The ledger shares the engine's database (and pool) for convenience
	// only; treat it as an external system (see package ledger).
	task.RegisterLedger(reg, ledger.New(pool))

	metrics := observability.NewRegistry()
	e := worker.New(s, reg, worker.Config{
		WorkerID:          cfg.NodeID,
		Concurrency:       cfg.WorkerConcurrency,
		Lease:             cfg.LeaseDuration,
		HeartbeatInterval: cfg.HeartbeatInterval,
		PollInterval:      cfg.PollInterval,
		ShutdownGrace:     cfg.ShutdownGrace,
		Metrics:           worker.NewMetrics(metrics),
	}, logger)

	// The metrics server and presence reports outlive ctx: they stop only
	// once the executor has drained, so a shutting-down worker stays
	// visible (and scrapeable) until its last task is reported.
	aux, stopAux := context.WithCancel(context.WithoutCancel(ctx))
	var wg sync.WaitGroup
	defer func() { stopAux(); wg.Wait() }()
	if cfg.MetricsPort > 0 {
		wg.Go(func() {
			if err := observability.Serve(aux, fmt.Sprintf(":%d", cfg.MetricsPort), metrics, logger); err != nil {
				logger.Error("metrics server stopped", "error", err)
			}
		})
	}
	wg.Go(func() {
		observability.ReportPresence(aux, s, cfg.HeartbeatInterval, func() store.NodePresence {
			capacity, inFlight := e.Concurrency(), e.InFlight()
			return store.NodePresence{ID: cfg.NodeID, Kind: store.NodeWorker, Capacity: &capacity, InFlight: &inFlight}
		}, logger)
	})

	logger.Info("starting worker", "config", cfg, "task_types", reg.Types())
	err = e.Run(ctx)
	st := e.Stats()
	logger.Info("worker stopped", "leases_lost", st.LeasesLost,
		"zombie_writes_rejected", st.ZombieWritesRejected, "heartbeat_failures", st.HeartbeatFailures)
	return err
}
