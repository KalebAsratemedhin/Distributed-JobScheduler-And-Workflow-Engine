package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/retry"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// Envelope is the JSON body of every delivered event.
type Envelope struct {
	// ID is the outbox row's ID: the same on every redelivery, so it is
	// what consumers dedupe on. Also sent as the Idempotency-Key header.
	ID        uuid.UUID       `json:"id"`
	Type      string          `json:"type"`
	CreatedAt time.Time       `json:"created_at"`
	Attempt   int             `json:"attempt"` // delivery attempt, 1-based
	Data      json.RawMessage `json:"data"`
}

// Sender delivers one event. A nil error means the consumer accepted it.
type Sender interface {
	Send(ctx context.Context, ev store.OutboxEvent) error
}

// HTTPSender POSTs events as Envelope JSON to URL. Any 2xx is success.
type HTTPSender struct {
	URL    string
	Client *http.Client // must have a Timeout: the outbox row is locked while we wait
}

// NewHTTPSender returns an HTTPSender with a 10s timeout.
func NewHTTPSender(url string) *HTTPSender {
	return &HTTPSender{URL: url, Client: &http.Client{Timeout: 10 * time.Second}}
}

// Send implements Sender.
func (h *HTTPSender) Send(ctx context.Context, ev store.OutboxEvent) error {
	body, err := json.Marshal(Envelope{
		ID: ev.ID, Type: ev.Type, CreatedAt: ev.CreatedAt, Attempt: ev.Attempt, Data: ev.Payload,
	})
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", ev.ID.String())

	resp, err := h.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	// Read a little of the body for the error message, and drain the rest
	// so the connection can be reused.
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 200))
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("webhook returned %s: %s", resp.Status, bytes.TrimSpace(snippet))
	}
	return nil
}

// RelayStore is the part of *store.Store the relay uses.
type RelayStore interface {
	DeliverOutbox(ctx context.Context, deliver func(context.Context, store.OutboxEvent) error, backoff func(int) time.Duration) (store.Delivery, error)
}

// RelayConfig tunes the relay.
type RelayConfig struct {
	// Concurrency is how many events are in flight at once. Each sender
	// holds one locked row and one connection while it waits on the
	// webhook. Default 4.
	Concurrency int
	// PollInterval is how long a sender waits after finding nothing due.
	// Default 1s.
	PollInterval time.Duration
	// Backoff spaces out redeliveries of a failing event (full jitter,
	// internal/retry). Only the delays are used: an event is never given
	// up on. Default 1s doubling to 1m.
	Backoff retry.Policy
	// Metrics receives delivery counters. nil: kept unexported.
	Metrics *Metrics
}

// Relay delivers outbox events through a Sender.
type Relay struct {
	store  RelayStore
	sender Sender
	cfg    RelayConfig
	log    *slog.Logger
}

// NewRelay returns a Relay, filling in config defaults.
func NewRelay(s RelayStore, sender Sender, cfg RelayConfig, log *slog.Logger) *Relay {
	if cfg.Concurrency < 1 {
		cfg.Concurrency = 4
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.Backoff.BaseDelay <= 0 {
		cfg.Backoff = retry.Policy{BaseDelay: time.Second, MaxDelay: time.Minute}
	}
	if cfg.Metrics == nil {
		cfg.Metrics = NewMetrics(nil)
	}
	return &Relay{store: s, sender: sender, cfg: cfg, log: log.With("component", "outbox-relay")}
}

// Run delivers events until ctx is done. Safe to run in several processes
// at once (SKIP LOCKED): at worst an event is delivered twice, which
// consumers handle anyway.
func (r *Relay) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for range r.cfg.Concurrency {
		wg.Go(func() { r.loop(ctx) })
	}
	wg.Wait()
	return ctx.Err()
}

func (r *Relay) loop(ctx context.Context) {
	for ctx.Err() == nil {
		if !r.DeliverOne(ctx) {
			select {
			case <-ctx.Done():
			case <-time.After(r.cfg.PollInterval):
			}
		}
	}
}

// DeliverOne delivers the next due event, if any, and reports whether it
// found one (true: call again right away, there may be more).
func (r *Relay) DeliverOne(ctx context.Context) bool {
	d, err := r.store.DeliverOutbox(ctx, r.sender.Send, r.cfg.Backoff.Delay)
	switch {
	case err != nil:
		if ctx.Err() == nil {
			r.log.Error("outbox delivery failed", "error", err)
		}
		return false
	case !d.Found:
		return false
	case d.Err != nil:
		r.cfg.Metrics.failed.WithLabelValues(d.Event.Type).Inc()
		r.log.Warn("event not delivered, will retry", "event_id", d.Event.ID, "type", d.Event.Type,
			"attempt", d.Event.Attempt, "retry_at", d.RetryAt, "error", d.Err)
	default:
		r.cfg.Metrics.delivered.WithLabelValues(d.Event.Type).Inc()
		r.log.Debug("event delivered", "event_id", d.Event.ID, "type", d.Event.Type, "attempt", d.Event.Attempt)
	}
	return true
}
