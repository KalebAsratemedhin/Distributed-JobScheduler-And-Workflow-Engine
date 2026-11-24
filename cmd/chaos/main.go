// Command chaos is the chaos process of the workflow engine.
package main

import (
	"log/slog"
	"os"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/config"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("component", "chaos")

	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	logger.Info("starting chaos", "config", cfg)
}
