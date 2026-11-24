// Package config loads process configuration from environment variables.
//
// Every binary (api, scheduler, worker, chaos) uses the same Config struct so
// that timing knobs such as lease duration stay consistent across the cluster.
package config

import (
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"time"
)

// Config holds all runtime settings. Zero values are never used directly:
// Load fills every field with either an env var or a default.
type Config struct {
	// DatabaseURL is a Postgres connection string, e.g.
	// postgres://user:pass@localhost:5432/dbname?sslmode=disable
	DatabaseURL string

	// NodeID uniquely identifies this process in logs, leases and attempts.
	NodeID string

	// HTTPPort is the port for the API server and /metrics endpoints.
	HTTPPort int

	// LeaseDuration is how long a task or leadership lease is valid without renewal.
	LeaseDuration time.Duration

	// HeartbeatInterval is how often leases are renewed. Keep it ~1/3 of LeaseDuration.
	HeartbeatInterval time.Duration

	// PollInterval is how long an idle worker waits before trying to claim again.
	PollInterval time.Duration

	// LogLevel is one of debug, info, warn, error.
	LogLevel string
}

// Load reads configuration from the environment, applying defaults.
func Load() (Config, error) {
	var errs []error

	cfg := Config{
		DatabaseURL:       getString("DATABASE_URL", ""),
		NodeID:            getString("NODE_ID", defaultNodeID()),
		HTTPPort:          getInt("HTTP_PORT", 8080, &errs),
		LeaseDuration:     getDuration("LEASE_DURATION", 30*time.Second, &errs),
		HeartbeatInterval: getDuration("HEARTBEAT_INTERVAL", 10*time.Second, &errs),
		PollInterval:      getDuration("POLL_INTERVAL", 500*time.Millisecond, &errs),
		LogLevel:          getString("LOG_LEVEL", "info"),
	}

	if cfg.DatabaseURL == "" {
		errs = append(errs, fmt.Errorf("DATABASE_URL is required"))
	}
	if cfg.HeartbeatInterval >= cfg.LeaseDuration {
		errs = append(errs, fmt.Errorf("HEARTBEAT_INTERVAL (%s) must be shorter than LEASE_DURATION (%s)",
			cfg.HeartbeatInterval, cfg.LeaseDuration))
	}

	if len(errs) > 0 {
		return Config{}, fmt.Errorf("invalid configuration: %v", errs)
	}
	return cfg, nil
}

// LogValue implements slog.LogValuer so a Config can be logged safely:
// the database password is redacted.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("database_url", redactURL(c.DatabaseURL)),
		slog.String("node_id", c.NodeID),
		slog.Int("http_port", c.HTTPPort),
		slog.String("lease_duration", c.LeaseDuration.String()),
		slog.String("heartbeat_interval", c.HeartbeatInterval.String()),
		slog.String("poll_interval", c.PollInterval.String()),
		slog.String("log_level", c.LogLevel),
	)
}

func getString(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func getInt(key string, def int, errs *[]error) int {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %q is not an integer", key, v))
		return def
	}
	return n
}

func getDuration(key string, def time.Duration, errs *[]error) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %q is not a duration (e.g. 30s, 500ms)", key, v))
		return def
	}
	if d <= 0 {
		*errs = append(*errs, fmt.Errorf("%s: must be positive, got %s", key, d))
		return def
	}
	return d
}

func defaultNodeID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "node"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}

func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.User == nil {
		return raw
	}
	if _, has := u.User.Password(); has {
		u.User = url.UserPassword(u.User.Username(), "REDACTED")
	}
	return u.String()
}
