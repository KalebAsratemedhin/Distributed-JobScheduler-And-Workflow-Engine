package task

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/ledger"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/retry"
)

// Ledger task types (Step 4.2): the same side effect with and without an
// idempotency key, so the Phase 4 checkpoint can show the difference.
const (
	TypeLedgerWrite       = "ledger_write"
	TypeLedgerWriteUnsafe = "ledger_write_unsafe"
)

// LedgerAppender is the ledger as the handlers see it (*ledger.Ledger, or a
// fake in tests).
type LedgerAppender interface {
	Append(ctx context.Context, e ledger.Entry) (inserted bool, err error)
}

// RegisterLedger registers ledger_write and ledger_write_unsafe on r.
func RegisterLedger(r *Registry, l LedgerAppender) {
	r.Register(TypeLedgerWrite, LedgerWrite(l, true))
	r.Register(TypeLedgerWriteUnsafe, LedgerWrite(l, false))
}

// LedgerParams configures the ledger tasks:
//
//	{"account": "acct-1", "amount": 1000, "hold": "20s"}
type LedgerParams struct {
	Account string `json:"account"`
	Amount  int64  `json:"amount"` // minor units (cents)

	// Hold keeps the attempt running for this long *after* the write. It
	// models the dangerous window of every real task: the side effect has
	// happened, but the engine hasn't recorded completion yet. A worker
	// that dies or is paused inside this window gets its task retried, and
	// the retry writes again. The longer the hold, the easier it is to hit
	// that window in a demo (docker pause / kill during the hold).
	Hold dag.Duration `json:"hold"`
}

// LedgerWrite returns the ledger handler. With idempotent set, the write
// carries the task's idempotency key ("<run_id>:<name>", the same for every
// attempt), so however many attempts run, the ledger gets one row. Without
// it, each attempt that reaches the write adds a row.
//
// Output: {"inserted": bool, "attempt": N}. inserted=false on an idempotent
// retry means "already done by an earlier attempt", which is a success.
func LedgerWrite(l LedgerAppender, idempotent bool) Handler {
	return func(ctx context.Context, t *Task) (json.RawMessage, error) {
		var p LedgerParams
		if err := t.DecodeInput(&p); err != nil {
			return nil, err
		}
		if p.Account == "" {
			return nil, retry.Permanent(fmt.Errorf("%s: account is required", t.Type))
		}
		if p.Hold < 0 {
			return nil, retry.Permanent(fmt.Errorf("%s: hold must be >= 0, got %s", t.Type, time.Duration(p.Hold)))
		}

		e := ledger.Entry{
			TaskKey: t.IdempotencyKey,
			Attempt: t.Attempt,
			Account: p.Account,
			Amount:  p.Amount,
		}
		if idempotent {
			e.IdempotencyKey = t.IdempotencyKey
		}
		inserted, err := l.Append(ctx, e)
		if err != nil {
			return nil, err // retryable: a DB blip is worth another attempt
		}
		t.Log().Info("ledger write", "idempotent", idempotent, "inserted", inserted,
			"account", p.Account, "amount", p.Amount)

		if d := time.Duration(p.Hold); d > 0 {
			timer := time.NewTimer(d)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				// The write already happened; the retry will try it again.
				// That's the whole point of the key.
				return nil, fmt.Errorf("%s interrupted after the write: %w", t.Type, context.Cause(ctx))
			}
		}
		return json.Marshal(map[string]any{"inserted": inserted, "attempt": t.Attempt})
	}
}
