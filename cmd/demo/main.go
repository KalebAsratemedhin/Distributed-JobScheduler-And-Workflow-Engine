// Command demo is the demo control service: it lets the dashboard's demo
// mode kill, stop, pause and restart worker and scheduler containers, search
// their logs, and read the ledger, so a live demo needs no terminal.
//
// It talks to the Docker daemon through its socket, which is root on the
// host. That is why it is a separate container, started only by
// `make demo` (compose profile "demo"), and why the engine never uses it.
// Never run it anywhere but a local demo.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/config"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/demo"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dockerctl"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/ledger"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/observability"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

func main() {
	if err := run(); err != nil {
		slog.Error("demo exited", "error", err)
		os.Exit(1)
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	logger := observability.NewLogger(os.Stdout, "demo", cfg.NodeID, cfg.SlogLevel())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := store.Open(ctx, cfg.DatabaseURL, cfg.NodeID)
	if err != nil {
		return err
	}
	defer pool.Close()

	grace, err := time.ParseDuration(env("DEMO_STOP_GRACE", "45s"))
	if err != nil {
		return fmt.Errorf("DEMO_STOP_GRACE: %w", err)
	}
	srv := &http.Server{
		Addr: fmt.Sprintf(":%d", cfg.HTTPPort),
		Handler: demo.New(dockerctl.New(env("DOCKER_SOCKET", "/var/run/docker.sock")), ledger.New(pool), demo.Config{
			Project:        env("COMPOSE_PROJECT", "workflow-engine"),
			StopGrace:      grace,
			Lease:          cfg.LeaseDuration,
			Heartbeat:      cfg.HeartbeatInterval,
			Reaper:         cfg.ReaperInterval,
			GrafanaPort:    env("GRAFANA_PORT", "3000"),
			PrometheusPort: env("PROMETHEUS_PORT", "9090"),
		}, logger).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errc := make(chan error, 1)
	go func() {
		logger.Info("starting demo control", "addr", srv.Addr)
		errc <- srv.ListenAndServe()
	}()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return err
	}
	if err := <-errc; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
