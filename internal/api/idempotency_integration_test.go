//go:build integration

package api_test

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/api"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
)

// Step 4.1 done-when, over real HTTP and a real database: the same request
// fired 10 times concurrently creates exactly one run. One caller gets 201,
// the rest 200, and all of them get the same run back. Reusing the key for
// a different request is a 409.
func TestCreateRunIdempotencyKeyConcurrent(t *testing.T) {
	pool := testdb.New(t)
	srv := httptest.NewServer(api.New(store.New(pool), slog.New(slog.DiscardHandler), api.Options{}).Handler())
	defer srv.Close()

	post := func(path, body, key string) (int, map[string]any) {
		req, err := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(body))
		if err != nil {
			t.Error(err)
			return 0, nil
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Error(err)
			return 0, nil
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		var out map[string]any
		_ = json.Unmarshal(raw, &out)
		return resp.StatusCode, out
	}

	if code, body := post("/workflows",
		`{"name":"pay","tasks":[{"name":"charge","type":"echo","timeout":"5s"}]}`, ""); code != http.StatusCreated {
		t.Fatalf("create workflow: %d %v", code, body)
	}

	const n = 10
	codes := make([]int, n)
	ids := make([]any, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			code, body := post("/workflows/pay/runs", `{"input":{"amount":1000}}`, "order-42")
			codes[i], ids[i] = code, body["id"]
		})
	}
	wg.Wait()

	created, replayed := 0, 0
	for i, c := range codes {
		switch c {
		case http.StatusCreated:
			created++
		case http.StatusOK:
			replayed++
		default:
			t.Errorf("request %d: status %d", i, c)
		}
		if ids[i] != ids[0] || ids[i] == nil {
			t.Errorf("request %d got run %v, want %v", i, ids[i], ids[0])
		}
	}
	if created != 1 || replayed != n-1 {
		t.Errorf("%d created, %d replayed; want 1 and %d", created, replayed, n-1)
	}

	// One run, and one run.started event: the replays wrote nothing.
	for table, want := range map[string]int{"workflow_runs": 1, "outbox": 1} {
		var got int
		if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM "+table).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("%s has %d rows, want %d", table, got, want)
		}
	}

	// Same key, different body: the key names one request, so this is a
	// client bug, not a retry.
	if code, body := post("/workflows/pay/runs", `{"input":{"amount":9999}}`, "order-42"); code != http.StatusConflict ||
		body["error"] == nil {
		t.Errorf("different body, same key: %d %v; want 409", code, body)
	}
}
