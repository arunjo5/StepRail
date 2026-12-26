package history

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

var ErrLeaseLost = errors.New("task lease expired or superseded")

// Lease identifies one claim. Even a worker reclaiming its own expired
// task gets a new attempt. The next history position starts at attempt one.
type Lease struct {
	WorkflowID string
	Seq        int64
	WorkerID   string
	Attempt    int64
}

type Task struct {
	Lease
	Name              string // Empty for a decision, which replays the full history.
	Input             json.RawMessage
	FirstScheduledSeq int64
	RemainingMicros   int64 // Zero only when there is no schedule deadline.
}

func (s *Store) ClaimDecision(ctx context.Context, owner string, ttl time.Duration) (*Task, error) {
	return s.claim(ctx, owner, []string{""}, ttl)
}

func (s *Store) ClaimActivity(ctx context.Context, owner string, names []string, ttl time.Duration) (*Task, error) {
	for _, name := range names {
		if !ValidName(name) {
			return nil, fmt.Errorf("%w: invalid activity name", ErrInvalid)
		}
	}
	return s.claim(ctx, owner, names, ttl)
}

func (s *Store) claim(ctx context.Context, owner string, names []string, ttl time.Duration) (*Task, error) {
	if !ValidName(owner) || ttl < time.Microsecond {
		return nil, fmt.Errorf("%w: invalid worker ID or lease duration", ErrInvalid)
	}
	if len(names) == 0 {
		return nil, nil
	}
	// A timer has an empty name and a deadline. Only FireDue can consume
	// those rows. An activity can be delivered only before its deadline.
	var task Task
	err := s.pool.QueryRow(ctx, `
		WITH candidate AS MATERIALIZED (
			SELECT workflow_id, seq FROM workflow_tasks
			WHERE name = ANY($1) AND available_at <= statement_timestamp()
			  AND (deadline IS NULL OR (name <> '' AND deadline > statement_timestamp()))
			ORDER BY available_at, workflow_id LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		UPDATE workflow_tasks t
		SET worker_id = $2, attempt = t.attempt + 1, available_at = clock_timestamp() + $3::interval
		FROM candidate c JOIN workflow_events e USING (workflow_id, seq)
		WHERE t.workflow_id = c.workflow_id AND t.seq = c.seq
		  AND (t.deadline IS NULL OR t.deadline > clock_timestamp())
		RETURNING t.workflow_id, t.seq, t.worker_id, t.attempt, t.name,
		          CASE WHEN t.name <> '' THEN e.payload END, e.first_scheduled_seq,
		          CASE WHEN t.deadline IS NULL THEN 0
		               ELSE greatest(1, (extract(epoch FROM t.deadline - clock_timestamp()) * 1000000)::bigint)
		          END`, names, owner, ttl).
		Scan(&task.WorkflowID, &task.Seq, &task.WorkerID, &task.Attempt, &task.Name, (*[]byte)(&task.Input),
			&task.FirstScheduledSeq, &task.RemainingMicros)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &task, nil
}

// Materialize the locked row before testing the deadline. A caller can
// enter the statement with a valid lease and lose it while waiting for a lock.
const lockLease = `
	WITH held AS MATERIALIZED (
		SELECT workflow_id, name, least(available_at, deadline) AS expires FROM workflow_tasks
		WHERE workflow_id = $1 AND seq = $2 AND worker_id = $3 AND attempt = $4
		FOR UPDATE
	) `

func (s *Store) Renew(ctx context.Context, lease Lease, ttl time.Duration) error {
	if ttl < time.Microsecond {
		return fmt.Errorf("%w: invalid lease duration", ErrInvalid)
	}
	tag, err := s.pool.Exec(ctx, lockLease+`
		UPDATE workflow_tasks t SET available_at = clock_timestamp() + $5::interval
		FROM held WHERE t.workflow_id = held.workflow_id AND held.expires > clock_timestamp()`,
		lease.WorkflowID, lease.Seq, lease.WorkerID, lease.Attempt, ttl)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return err
}

// Finish holds the lease row through the append. The insert trigger replaces
// or removes that row in the same transaction as the new history event.
func (s *Store) Finish(ctx context.Context, lease Lease, event Event) error {
	if event.Kind == ActivityTimedOut || event.Kind == TimerFired {
		return fmt.Errorf("%w: only FireDue may record a deadline", ErrTransition)
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var name string
		err := tx.QueryRow(ctx, lockLease+`
			SELECT name FROM held WHERE expires > clock_timestamp()`,
			lease.WorkflowID, lease.Seq, lease.WorkerID, lease.Attempt).Scan(&name)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrLeaseLost
		}
		if err != nil {
			return err
		}
		status := Running
		if name != "" {
			status = Waiting
		}
		if _, err := transition(status, lease.Seq, event); err != nil {
			return err
		}
		return insert(ctx, tx, lease.WorkflowID, lease.Seq+1, event)
	})
}

// FireDue races completion on the same task row. The insert and the
// trigger's replacement of the timer/activity with a decision are atomic.
// Concurrent coordinators can drain disjoint batches without a leader.
func (s *Store) FireDue(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		WITH due AS (
			SELECT workflow_id, seq, name FROM workflow_tasks
			WHERE deadline <= statement_timestamp()
			ORDER BY deadline, workflow_id LIMIT 64 FOR UPDATE SKIP LOCKED
		)
		INSERT INTO workflow_events (workflow_id, seq, kind, scheduled_seq, payload)
		SELECT workflow_id, seq + 1,
		       CASE WHEN name = '' THEN 'TimerFired' ELSE 'ActivityTimedOut' END,
		       seq, 'null'::json FROM due`)
	return tag.RowsAffected(), err
}
