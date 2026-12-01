//go:build integration

package ledger_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/ledger"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
)

// Ten attempts writing at once: with the key, exactly one row and exactly
// one "inserted"; without it, ten rows.
func TestAppendConcurrent(t *testing.T) {
	pool := testdb.New(t)
	l := ledger.New(pool)
	const n = 10

	for _, keyed := range []bool{true, false} {
		taskKey := "run-1:charge"
		if !keyed {
			taskKey = "run-2:charge"
		}
		var inserted atomic.Int32
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() {
				e := ledger.Entry{TaskKey: taskKey, Attempt: i + 1, Account: "acct", Amount: 100}
				if keyed {
					e.IdempotencyKey = taskKey
				}
				ok, err := l.Append(context.Background(), e)
				if err != nil {
					t.Errorf("Append: %v", err)
				}
				if ok {
					inserted.Add(1)
				}
			})
		}
		wg.Wait()

		want := int32(n)
		if keyed {
			want = 1
		}
		var rows int32
		if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM ledger WHERE task_key = $1`, taskKey).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if rows != want || inserted.Load() != want {
			t.Errorf("keyed=%v: %d rows, %d inserted; want %d", keyed, rows, inserted.Load(), want)
		}
	}
}
