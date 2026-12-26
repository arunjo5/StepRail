package history

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

//go:embed tasks.sql
var taskSchema string

// Store shares its caller's connection pool.
type Store struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Migrate initializes the schema. Only startup takes this advisory lock.
func (s *Store) Migrate(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext('execengine.history'))"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema+"\n"+taskSchema)
		return err
	})
}

// Start is safe to retry with the same ID, name, code version and input bytes,
// even after the workflow has completed. A different request cannot reuse an ID.
func (s *Store) Start(ctx context.Context, id, name string, version int, input json.RawMessage) error {
	if !ValidName(id) {
		return fmt.Errorf("%w: invalid workflow ID", ErrInvalid)
	}
	event := Event{Kind: WorkflowStarted, Name: name, Version: version, Payload: input}
	if err := event.validate(); err != nil {
		return err
	}
	if err := insert(ctx, s.pool, id, 1, event); !errors.Is(err, ErrConflict) {
		return err
	}
	// The start row is immutable. A fresh statement can see the winner even
	// if it committed while our INSERT was waiting for the unique key.
	var same bool
	err := s.pool.QueryRow(ctx, `
		SELECT name = $2 AND version = $3 AND payload::text = $4
		FROM workflow_events WHERE workflow_id = $1 AND seq = 1`,
		id, name, version, string(input)).Scan(&same)
	if err != nil {
		return err
	}
	if !same {
		return ErrIDInUse
	}
	return nil
}

// Append writes the whole batch or nothing. After a lost commit response,
// retry at the original expectedSeq. On ErrConflict reload before deciding
// what work remains. Blindly rebasing a stale batch can repeat an effect.
func (s *Store) Append(ctx context.Context, id string, expectedSeq int64, events ...Event) error {
	if len(events) == 0 || expectedSeq < 1 || !ValidName(id) {
		return fmt.Errorf("%w: append needs an ID, positive sequence and events", ErrInvalid)
	}
	// The observed prefix cannot change. If another writer extends it between
	// this read and our first INSERT, the primary key rejects our whole batch.
	var seq int64
	var kind Kind
	err := s.pool.QueryRow(ctx, `
		SELECT seq, kind FROM workflow_events
		WHERE workflow_id = $1 ORDER BY seq DESC LIMIT 1`, id).Scan(&seq, &kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if expectedSeq != seq {
		return fmt.Errorf("%w: expected %d, found %d", ErrConflict, expectedSeq, seq)
	}

	status := kind.status()
	for i, e := range events {
		if e.Kind == TimerFired || e.Kind == ActivityTimedOut {
			return fmt.Errorf("%w: only FireDue may record a deadline", ErrTransition)
		}
		status, err = transition(status, seq+int64(i), e)
		if err != nil {
			return err
		}
	}

	// One INSERT already commits atomically. Only a batch needs an explicit
	// transaction to prevent a partial history from becoming visible.
	if len(events) == 1 {
		return insert(ctx, s.pool, id, seq+1, events[0])
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		for i, e := range events {
			if err := insert(ctx, tx, id, seq+int64(i)+1, e); err != nil {
				return err
			}
		}
		return nil
	})
}

type executor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func insert(ctx context.Context, db executor, id string, seq int64, e Event) error {
	// Two writers can read the same tail. The first insert into the next
	// position arbitrates between them, even when the winner hasn't committed yet.
	tag, err := db.Exec(ctx, `
		INSERT INTO workflow_events (workflow_id, seq, kind, name, version, scheduled_seq, payload,
		    delay_ms, timeout_ms, max_attempts, initial_backoff_ms, max_backoff_ms, first_scheduled_seq)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		ON CONFLICT (workflow_id, seq) DO NOTHING`,
		id, seq, e.Kind, e.Name, e.Version, e.ScheduledSeq, e.Payload,
		e.Delay.Milliseconds(), e.Options.Timeout.Milliseconds(), e.Options.MaxAttempts,
		e.Options.InitialBackoff.Milliseconds(), e.Options.MaxBackoff.Milliseconds(), e.FirstScheduledSeq)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrConflict
	}
	return nil
}

// Load reads a consistent snapshot in one query. Sequence numbers determine
// order, including when multiple records have the same database timestamp.
func (s *Store) Load(ctx context.Context, id string) (History, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT seq, recorded_at, kind, name, version, scheduled_seq, payload,
		       delay_ms, timeout_ms, max_attempts, initial_backoff_ms, max_backoff_ms, first_scheduled_seq
		FROM workflow_events WHERE workflow_id = $1 ORDER BY seq`, id)
	if err != nil {
		return History{}, err
	}
	defer rows.Close()

	h := History{ID: id}
	for rows.Next() {
		var r Record
		var delay, timeout, initial, maximum int64
		if err := rows.Scan(&r.Seq, &r.RecordedAt, &r.Kind, &r.Name, &r.Version,
			&r.ScheduledSeq, (*[]byte)(&r.Payload), &delay, &timeout, &r.Options.MaxAttempts,
			&initial, &maximum, &r.FirstScheduledSeq); err != nil {
			return History{}, err
		}
		r.Delay = time.Duration(delay) * time.Millisecond
		r.Options.Timeout = time.Duration(timeout) * time.Millisecond
		r.Options.InitialBackoff = time.Duration(initial) * time.Millisecond
		r.Options.MaxBackoff = time.Duration(maximum) * time.Millisecond
		h.Events = append(h.Events, r)
	}
	if err := rows.Err(); err != nil {
		return History{}, err
	}
	if len(h.Events) == 0 {
		return History{}, ErrNotFound
	}
	h.Status = h.Events[len(h.Events)-1].Kind.status()
	if err := h.Validate(); err != nil {
		return History{}, err
	}
	return h, nil
}
