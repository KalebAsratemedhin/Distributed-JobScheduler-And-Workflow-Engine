// Command webhook-sink is a demo consumer of the engine's outbox events. It
// records every event it receives, dedupes by event ID, and serves what it
// has at GET /events.
//
// It is not part of the engine and needs no database. Settings:
//
//	HTTP_PORT       listen port (default 8090)
//	SINK_FAIL_RATE  fraction of new events answered with 500 *after* being
//	                recorded, to simulate lost acks and show the dedupe
//	                (default 0)
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/outbox"
)

func main() {
	if err := run(); err != nil {
		slog.Error("webhook-sink exited", "error", err)
		os.Exit(1)
	}
}

func run() error {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("component", "webhook-sink")

	port := envOr("HTTP_PORT", "8090")
	failRate, err := strconv.ParseFloat(envOr("SINK_FAIL_RATE", "0"), 64)
	if err != nil || failRate < 0 || failRate > 1 {
		return fmt.Errorf("SINK_FAIL_RATE must be a number in [0, 1], got %q", os.Getenv("SINK_FAIL_RATE"))
	}

	sink := &outbox.Sink{FailRate: failRate, Rand: rand.Float64, Log: logger}
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           sink.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	logger.Info("webhook-sink listening", "port", port, "fail_rate", failRate)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
