//go:build integration

package outbox_test

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/outbox"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/retry"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
)

// End to end: events written by real transitions, delivered by two relays
// at once (as during a leader handover) to a sink that "loses" the ack for
// half of the events it processes. Every event ends up sent, and the sink
// has processed each one exactly once although some arrived several times.
func TestRelayDeliversEveryEventOnce(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	def, err := s.CreateDefinition(ctx, &dag.Workflow{Name: "wf", Tasks: []dag.TaskSpec{
		{Name: "a", Type: "echo", Timeout: dag.Duration(time.Second)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	const runs = 20
	for range runs {
		if _, _, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID}); err != nil {
			t.Fatal(err)
		}
	}

	// A seeded source, so the run is repeatable; locked, because
	// *rand.Rand isn't safe for concurrent use.
	var mu sync.Mutex
	r := rand.New(rand.NewPCG(1, 2))
	sink := &outbox.Sink{FailRate: 0.5, Rand: func() float64 { mu.Lock(); defer mu.Unlock(); return r.Float64() }}
	srv := httptest.NewServer(sink.Handler())
	defer srv.Close()

	cfg := outbox.RelayConfig{
		Concurrency:  3,
		PollInterval: 10 * time.Millisecond,
		Backoff:      retry.Policy{BaseDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond},
	}
	relayCtx, stopRelays := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for range 2 {
		relay := outbox.NewRelay(s, outbox.NewHTTPSender(srv.URL+"/events"), cfg, slog.New(slog.DiscardHandler))
		wg.Go(func() { _ = relay.Run(relayCtx) })
	}

	for {
		var unsent int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`).Scan(&unsent); err != nil {
			t.Fatal(err)
		}
		if unsent == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%d events still unsent", unsent)
		case <-time.After(20 * time.Millisecond):
		}
	}
	stopRelays()
	wg.Wait()

	st := sinkStats(t, srv.URL)
	if st.Unique != runs {
		t.Errorf("sink processed %d unique events, want %d", st.Unique, runs)
	}
	if st.Duplicates == 0 {
		t.Error("no duplicates reached the sink: the lost-ack path wasn't exercised")
	}
	if st.Deliveries != st.Unique+st.Duplicates {
		t.Errorf("deliveries %d != unique %d + duplicates %d", st.Deliveries, st.Unique, st.Duplicates)
	}

	// Each outbox event was processed exactly once, under its own ID.
	got := map[uuid.UUID]int{}
	for _, e := range st.Events {
		got[e.ID]++
	}
	rows, err := pool.Query(ctx, `SELECT id FROM outbox`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		if got[id] != 1 {
			t.Errorf("event %s processed %d times, want 1", id, got[id])
		}
	}
	t.Logf("%d events: %d deliveries, %d duplicates deduped by the sink", st.Unique, st.Deliveries, st.Duplicates)
}
