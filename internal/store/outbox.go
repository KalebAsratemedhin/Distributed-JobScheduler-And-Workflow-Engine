package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Outbox event types (design-plan §4.10). Each is written in the same
// transaction as the transition it reports, so it exists exactly when the
// transition committed.
const (
	EventRunStarted    = "run.started"
	EventTaskSucceeded = "task.succeeded"
	EventTaskFailed    = "task.failed"
	EventRunFinished   = "run.finished"
)

// Event payloads. Field names are the JSON contract consumers see.
type (
	runStartedEvent struct {
		RunID        uuid.UUID  `json:"run_id"`
		DefinitionID uuid.UUID  `json:"definition_id"`
		Workflow     string     `json:"workflow"`
		Schedule     string     `json:"schedule,omitempty"`      // set when cron started the run
		ScheduledFor *time.Time `json:"scheduled_for,omitempty"` // the logical fire time
	}
	taskEvent struct {
		RunID   uuid.UUID `json:"run_id"`
		TaskID  uuid.UUID `json:"task_id"`
		Task    string    `json:"task"`
		Attempt int       `json:"attempt"`
		Error   string    `json:"error,omitempty"` // task.failed only
	}
	runFinishedEvent struct {
		RunID uuid.UUID `json:"run_id"`
		State RunState  `json:"state"`
	}
)

// emit inserts an outbox event. Always call it with the transaction that
// makes the change the event reports, never the pool: the point is that the
// change and its event commit or roll back together. A crash before COMMIT
// loses both; after COMMIT, both exist and the relay will deliver the event.
func emit(ctx context.Context, tx pgx.Tx, eventType string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("outbox %s: encode: %w", eventType, err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (event_type, payload) VALUES ($1, $2::jsonb)`,
		eventType, string(b)); err != nil {
		return fmt.Errorf("outbox %s: %w", eventType, translate(err))
	}
	return nil
}

// OutboxEvent is one event as the relay delivers it.
type OutboxEvent struct {
	ID        uuid.UUID
	Type      string
	Payload   json.RawMessage
	CreatedAt time.Time
	// Attempt is the 1-based delivery attempt this is.
	Attempt int
}

// Delivery is what DeliverOutbox did.
type Delivery struct {
	// Found is false when no event was due (or every due one was locked by
	// another relay).
	Found bool
	Event OutboxEvent
	// Err is the delivery error, nil if the event was delivered.
	Err error
	// RetryAt is when a failed event is due again.
	RetryAt time.Time
}

// DeliverOutbox delivers the oldest due, unsent event, in one transaction:
//
//	SELECT ... WHERE sent_at IS NULL AND next_attempt_at <= now()
//	ORDER BY next_attempt_at LIMIT 1 FOR UPDATE SKIP LOCKED
//	deliver(event)
//	UPDATE outbox SET sent_at = now() ...                  (success)
//	UPDATE outbox SET next_attempt_at = now() + backoff ... (failure)
//
// FOR UPDATE SKIP LOCKED is what lets several relays run at once (several
// goroutines here, or two scheduler processes during a leader handover):
// each locks a different row, and none waits on another.
//
// The row stays locked while deliver runs, so deliver must be bounded (an
// HTTP client timeout). If this process dies after deliver succeeded but
// before COMMIT, the transaction rolls back: the event is still unsent and
// will be delivered again. That is the at-least-once in "consumers must
// dedupe by event ID", and it can't be fixed on this side: no transaction
// spans our database and the consumer.
//
// backoff(n) is the wait after failed delivery attempt n (1-based).
func (s *Store) DeliverOutbox(ctx context.Context, deliver func(context.Context, OutboxEvent) error, backoff func(attempt int) time.Duration) (Delivery, error) {
	var d Delivery
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var ev OutboxEvent
		err := tx.QueryRow(ctx, `
			SELECT id, event_type, payload, created_at, attempts + 1
			FROM outbox
			WHERE sent_at IS NULL AND next_attempt_at <= now()
			ORDER BY next_attempt_at
			LIMIT 1
			FOR UPDATE SKIP LOCKED`).Scan(&ev.ID, &ev.Type, &ev.Payload, &ev.CreatedAt, &ev.Attempt)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("outbox: next event: %w", err)
		}
		d.Found, d.Event = true, ev

		if d.Err = deliver(ctx, ev); d.Err == nil {
			_, err = tx.Exec(ctx, `
				UPDATE outbox SET sent_at = now(), attempts = attempts + 1, last_error = NULL
				WHERE id = $1`, ev.ID)
		} else {
			err = tx.QueryRow(ctx, `
				UPDATE outbox
				SET attempts = attempts + 1, last_error = $2, next_attempt_at = now() + $3::interval
				WHERE id = $1
				RETURNING next_attempt_at`,
				ev.ID, d.Err.Error(), backoff(ev.Attempt)).Scan(&d.RetryAt)
		}
		if err != nil {
			return fmt.Errorf("outbox: record delivery of %s: %w", ev.ID, err)
		}
		return nil
	})
	if err != nil {
		return Delivery{}, err
	}
	return d, nil
}
