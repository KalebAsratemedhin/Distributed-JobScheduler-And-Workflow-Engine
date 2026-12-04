// Command scheduler is the scheduler process of the workflow engine.
//
// Run as many replicas as you like: they elect a leader through the
// leader_lease row. The leader reaps tasks from dead or stuck workers and
// fires cron schedules, every write fenced by its epoch, and delivers outbox
// events to WEBHOOK_URL. The others stand
// by, trying to acquire the lease, and take over when it expires (or at
// once, when the leader shuts down cleanly and resigns).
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
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/observability"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/outbox"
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
	logger := observability.NewLogger(os.Stdout, "scheduler", cfg.NodeID, cfg.SlogLevel())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := store.Open(ctx, cfg.DatabaseURL, cfg.NodeID)
	if err != nil {
		return err
	}
	defer pool.Close()
	s := store.New(pool)

	reg := observability.NewRegistry()
	metrics := scheduler.NewMetrics(reg)

	work := &scheduler.LeaderWork{
		Name:   scheduler.SchedulerLease,
		Holder: cfg.NodeID,
		Reaper: scheduler.NewReaper(s, scheduler.ReaperConfig{
			Interval: cfg.ReaperInterval,
			// One lease past the timeout: by then the worker has either
			// reported its own timeout or stopped heartbeating (and T7
			// applies).
			TimeoutGrace: cfg.LeaseDuration,
			Metrics:      metrics,
		}, logger),
		Firer: scheduler.NewFirer(s, scheduler.FirerConfig{Interval: cfg.ScheduleInterval, Metrics: metrics}, logger),
		Log:   logger,
	}
	if cfg.WebhookURL != "" {
		work.Relay = outbox.NewRelay(s, outbox.NewHTTPSender(cfg.WebhookURL),
			outbox.RelayConfig{PollInterval: cfg.OutboxPollInterval, Metrics: outbox.NewMetrics(reg)}, logger)
	} else {
		logger.Warn("WEBHOOK_URL not set: outbox events will accumulate undelivered")
	}

	// The leadership lease reuses the task lease timings: renew every
	// HEARTBEAT_INTERVAL (~lease/3), so two renewals can fail before the
	// lease runs out. A standby retries on the same interval, so a crashed
	// leader is replaced within LEASE_DURATION + HEARTBEAT_INTERVAL.
	elector := scheduler.NewElector(s, scheduler.ElectorConfig{
		Name:          scheduler.SchedulerLease,
		NodeID:        cfg.NodeID,
		Lease:         cfg.LeaseDuration,
		RenewInterval: cfg.HeartbeatInterval,
		Metrics:       metrics,
	}, work.Run, logger)

	// Metrics and presence stop after the elector has resigned.
	aux, stopAux := context.WithCancel(context.WithoutCancel(ctx))
	var wg sync.WaitGroup
	defer func() { stopAux(); wg.Wait() }()
	if cfg.MetricsPort > 0 {
		wg.Go(func() {
			if err := observability.Serve(aux, fmt.Sprintf(":%d", cfg.MetricsPort), reg, logger); err != nil {
				logger.Error("metrics server stopped", "error", err)
			}
		})
	}
	wg.Go(func() {
		observability.ReportPresence(aux, s, cfg.HeartbeatInterval, func() store.NodePresence {
			return store.NodePresence{ID: cfg.NodeID, Kind: store.NodeScheduler}
		}, logger)
	})

	logger.Info("starting scheduler", "config", cfg)
	err = elector.Run(ctx)
	logger.Info("scheduler stopped")
	return err
}
