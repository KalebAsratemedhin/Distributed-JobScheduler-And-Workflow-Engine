package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
)

// Definition is one stored version of a workflow.
type Definition struct {
	ID        uuid.UUID
	Name      string
	Version   int
	Workflow  dag.Workflow
	CreatedAt time.Time
}

// CreateDefinition validates wf and stores it as the next version of
// wf.Name: 1 for a new name, otherwise latest + 1. Existing versions are
// never modified, so runs already started keep the DAG they were created
// with.
//
// A validation failure is returned as *dag.ValidationError (a client error);
// nothing is written.
//
// Concurrent calls for the same name are serialized by a transaction-scoped
// advisory lock, so each gets a distinct version instead of one of them
// failing on the (name, version) unique constraint.
func (s *Store) CreateDefinition(ctx context.Context, wf *dag.Workflow) (Definition, error) {
	if err := wf.Validate(); err != nil {
		return Definition{}, err
	}
	dagJSON, err := json.Marshal(wf)
	if err != nil {
		return Definition{}, fmt.Errorf("encode workflow: %w", err)
	}

	d := Definition{Name: wf.Name, Workflow: *wf}
	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		// "max + 1" is a read-then-write: two transactions can both read
		// max = 3 and both try to insert 4. The lock makes the second wait
		// until the first commits; it then reads max = 4. The lock is keyed
		// by a hash of the name, so different names don't block each other
		// (except on a hash collision, which only costs a brief wait). It is
		// released automatically at commit or rollback.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`,
			lockNSDefinitionName, wf.Name); err != nil {
			return fmt.Errorf("lock definition name: %w", err)
		}

		// An aggregate without GROUP BY always yields one row, so this
		// inserts version 1 when no version exists yet.
		err := tx.QueryRow(ctx, `
			INSERT INTO workflow_definitions (name, version, dag)
			SELECT $1::text, coalesce(max(version), 0) + 1, $2::jsonb
			FROM workflow_definitions
			WHERE name = $1
			RETURNING id, version, created_at`,
			wf.Name, dagJSON,
		).Scan(&d.ID, &d.Version, &d.CreatedAt)
		if err != nil {
			return fmt.Errorf("insert definition: %w", translate(err))
		}
		return nil
	})
	if err != nil {
		return Definition{}, err
	}
	return d, nil
}
