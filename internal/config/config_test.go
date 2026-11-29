package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://u:p@localhost:5432/db")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.LeaseDuration != 30*time.Second {
		t.Errorf("LeaseDuration = %s, want 30s", cfg.LeaseDuration)
	}
	if cfg.HTTPPort != 8080 {
		t.Errorf("HTTPPort = %d, want 8080", cfg.HTTPPort)
	}
	if cfg.NodeID == "" {
		t.Error("NodeID should have a default")
	}
	if cfg.ShutdownGrace != 20*time.Second || cfg.ReaperInterval != 5*time.Second {
		t.Errorf("ShutdownGrace = %s, ReaperInterval = %s, want 20s, 5s", cfg.ShutdownGrace, cfg.ReaperInterval)
	}
}

// Two processes on one host (or a restarted container) must not share an ID.
func TestDefaultNodeIDIsUniquePerProcessStart(t *testing.T) {
	if a, b := defaultNodeID(), defaultNodeID(); a == b {
		t.Errorf("defaultNodeID() returned %q twice", a)
	}
}

func TestLoadErrors(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{"missing database url", map[string]string{"DATABASE_URL": ""}, "DATABASE_URL is required"},
		{"bad duration", map[string]string{"LEASE_DURATION": "soon"}, "LEASE_DURATION"},
		{"negative duration", map[string]string{"POLL_INTERVAL": "-1s"}, "must be positive"},
		{"bad int", map[string]string{"HTTP_PORT": "eighty"}, "HTTP_PORT"},
		{"zero concurrency", map[string]string{"WORKER_CONCURRENCY": "0"}, "WORKER_CONCURRENCY"},
		{"bad log level", map[string]string{"LOG_LEVEL": "loud"}, "LOG_LEVEL"},
		{"heartbeat not shorter than lease", map[string]string{
			"LEASE_DURATION": "10s", "HEARTBEAT_INTERVAL": "10s",
		}, "must be shorter"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "postgres://u:p@localhost:5432/db")
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Load() error = %v, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

func TestLogValueRedactsPassword(t *testing.T) {
	cfg := Config{DatabaseURL: "postgres://user:secret@localhost:5432/db"}
	got := cfg.LogValue().String()
	if strings.Contains(got, "secret") {
		t.Fatalf("LogValue leaked password: %s", got)
	}
}
