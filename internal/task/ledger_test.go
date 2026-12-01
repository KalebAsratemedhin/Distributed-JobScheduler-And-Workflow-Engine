package task_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/ledger"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/retry"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/task"
)

// fakeLedger behaves like the real table: a non-empty key is unique, an
// empty one never conflicts.
type fakeLedger struct {
	mu      sync.Mutex
	entries []ledger.Entry
	keys    map[string]bool
	err     error
}

func (f *fakeLedger) Append(_ context.Context, e ledger.Entry) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return false, f.err
	}
	if e.IdempotencyKey != "" {
		if f.keys[e.IdempotencyKey] {
			return false, nil
		}
		if f.keys == nil {
			f.keys = map[string]bool{}
		}
		f.keys[e.IdempotencyKey] = true
	}
	f.entries = append(f.entries, e)
	return true, nil
}

const ledgerParams = `{"account":"acct-1","amount":1000}`

// Two attempts of the same task (same idempotency key): the idempotent
// handler writes once, the unsafe one twice.
func TestLedgerWriteRetries(t *testing.T) {
	for _, tc := range []struct {
		idempotent bool
		wantRows   int
		want2nd    string
	}{
		{true, 1, `{"attempt":2,"inserted":false}`},
		{false, 2, `{"attempt":2,"inserted":true}`},
	} {
		l := &fakeLedger{}
		h := task.LedgerWrite(l, tc.idempotent)

		first, second := newTask(ledgerParams), newTask(ledgerParams)
		second.Attempt = 2
		if _, err := h(t.Context(), first); err != nil {
			t.Fatal(err)
		}
		out, err := h(t.Context(), second)
		if err != nil {
			t.Fatal(err)
		}
		if string(out) != tc.want2nd {
			t.Errorf("idempotent=%v: retry output = %s, want %s", tc.idempotent, out, tc.want2nd)
		}
		if len(l.entries) != tc.wantRows {
			t.Errorf("idempotent=%v: %d rows, want %d", tc.idempotent, len(l.entries), tc.wantRows)
		}
		e := l.entries[0]
		if e.TaskKey != "run-1:t" || e.Account != "acct-1" || e.Amount != 1000 || e.Attempt != 1 {
			t.Errorf("entry = %+v", e)
		}
		if tc.idempotent != (e.IdempotencyKey == "run-1:t") {
			t.Errorf("idempotent=%v but key = %q", tc.idempotent, e.IdempotencyKey)
		}
	}
}

// Cancelled during the hold: the write has happened, the attempt fails with
// a retryable error, and the retry is deduped.
func TestLedgerWriteCancelledDuringHold(t *testing.T) {
	l := &fakeLedger{}
	h := task.LedgerWrite(l, true)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()

	_, err := h(ctx, newTask(`{"account":"a","amount":1,"hold":"1h"}`))
	if !errors.Is(err, context.DeadlineExceeded) || retry.IsPermanent(err) {
		t.Fatalf("error = %v, want retryable DeadlineExceeded", err)
	}
	if len(l.entries) != 1 {
		t.Errorf("%d rows, want 1: the write happens before the hold", len(l.entries))
	}
}

func TestLedgerWriteBadParams(t *testing.T) {
	for _, in := range []string{``, `{"amount":1}`, `{"account":"a","hold":"-1s"}`, `{"account":"a","typo":1}`} {
		_, err := task.LedgerWrite(&fakeLedger{}, true)(t.Context(), newTask(in))
		if !retry.IsPermanent(err) {
			t.Errorf("params %q: error = %v, want permanent", in, err)
		}
	}
}

func TestLedgerWriteStoreErrorIsRetryable(t *testing.T) {
	_, err := task.LedgerWrite(&fakeLedger{err: errors.New("connection reset")}, true)(t.Context(), newTask(ledgerParams))
	if err == nil || retry.IsPermanent(err) {
		t.Errorf("error = %v, want retryable", err)
	}
}
