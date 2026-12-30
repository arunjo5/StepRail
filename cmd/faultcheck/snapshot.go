package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"syscall"
	"time"

	"execengine/internal/history"

	"github.com/jackc/pgx/v5"
)

func (l lane) kill(ctx context.Context, victim *process, t trial) (marker, error) {
	var m marker
	if err := json.NewDecoder(victim.out).Decode(&m); err != nil {
		return m, fmt.Errorf("injection point not reached: %w", err)
	}
	if m.cut != t.cut || (m.Backend == 0) != t.worker() {
		return m, fmt.Errorf("unexpected marker %+v", m)
	}
	if t.Delay > 0 {
		time.Sleep(t.Delay)
	}
	if t.Phase == before && t.Seq > 1 {
		var state string
		if err := l.db.QueryRow(ctx, "SELECT state FROM pg_stat_activity WHERE pid=$1", m.Backend).Scan(&state); err != nil {
			return m, err
		}
		if state != "idle in transaction" {
			return m, fmt.Errorf("expected an open transaction, got %q", state)
		}
	}
	if t.probeLease {
		// The victim is paused. Reject samples where the payment was
		// already eligible for redelivery or this wasn't the first attempt.
		var us int64
		err := l.db.QueryRow(ctx, `
			SELECT (extract(epoch FROM available_at-clock_timestamp())*1000000)::bigint
			FROM workflow_tasks WHERE workflow_id=$1 AND seq=2 AND attempt=1 AND name='ledger.post'`, t.ID).Scan(&us)
		if err != nil {
			return m, fmt.Errorf("probe active post lease: %w", err)
		}
		if us <= 0 {
			return m, errors.New("post lease expired before injection")
		}
		m.remaining = time.Duration(us) * time.Microsecond
	}
	m.killedAt = time.Now()
	if err := victim.stop(syscall.SIGKILL); err != nil {
		return m, err
	}
	// A COMMIT already in transit can land after the client dies. Observe
	// the prefix only once the backend has resolved that transaction.
	for m.Backend != 0 {
		var alive bool
		if err := l.db.QueryRow(ctx, "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE pid=$1)", m.Backend).Scan(&alive); err != nil {
			return m, err
		}
		if !alive {
			break
		}
		time.Sleep(time.Millisecond)
	}
	return m, ctx.Err()
}

func (t trial) accepts(n int) bool {
	switch t.Phase {
	case before:
		return n == t.Seq-1
	case commitRace:
		return n == t.Seq-1 || n == t.Seq
	case after, claimed, returned, handlerRace:
		return n == t.Seq
	default:
		return false
	}
}

func (l lane) snapshot(ctx context.Context, t trial, input []byte) (history.History, error) {
	h, err := history.New(l.db).Load(ctx, t.ID)
	if errors.Is(err, history.ErrNotFound) {
		h = history.History{ID: t.ID}
	} else if err != nil {
		return h, err
	}
	n := len(h.Events)
	if !t.accepts(n) {
		return h, fmt.Errorf("unexpected durable prefix length %d", n)
	}
	if n > 0 {
		if err := checkHistory(h, input, n); err != nil {
			return h, err
		}
	}
	return h, l.checkTask(ctx, h, t.worker() || n < t.Seq, t.worker())
}

// A lane serves just one live purchase. Any other task is a leak.
func (l lane) checkTask(ctx context.Context, h history.History, leased, victim bool) error {
	var count int
	var seq int64
	var id, name, owner string
	err := l.db.QueryRow(ctx, `
		SELECT count(*) OVER (),workflow_id,seq,name,coalesce(worker_id,'')
		FROM workflow_tasks`).Scan(&count, &id, &seq, &name, &owner)
	if len(h.Events) == 0 || h.Status == history.Completed {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return fmt.Errorf("expected empty task table, got workflow=%q err=%v", id, err)
	}
	if err != nil {
		return err
	}
	want := ""
	if h.Status == history.Waiting {
		want = h.Events[len(h.Events)-1].Name
	}
	if count != 1 || id != h.ID || seq != h.LastSeq() || name != want || (owner != "") != leased || (owner == "victim") != victim {
		return fmt.Errorf("unexpected task count=%d workflow=%s seq=%d name=%q owner=%q", count, id, seq, name, owner)
	}
	return nil
}

type observation struct {
	recovery, remaining time.Duration
	prefix              int
	post, reversal      string
}

// An outcome at 3 or 7 implies the ledger has committed, even before
// StepRail's own transaction commits. Only an interrupted handler can
// leave the effect genuinely uncertain at observation time.
func (o observation) check(t trial) error {
	for _, effect := range []struct {
		schedule int
		id       string
	}{{2, o.post}, {6, o.reversal}} {
		if effect.schedule >= t.length() {
			if effect.id != "" {
				return errors.New("unexpected reversal on paid order")
			}
			continue
		}
		if t.Seq == effect.schedule && t.Phase == handlerRace {
			continue
		}
		want := t.Seq > effect.schedule || (t.Seq == effect.schedule && t.Phase == returned)
		if (effect.id != "") != want {
			return fmt.Errorf("before recovery: effect at schedule %d visible=%t, want %t", effect.schedule, effect.id != "", want)
		}
	}
	return nil
}

func (m marker) checkResult(h history.History) error {
	seq := m.Seq
	if m.worker() {
		if m.Phase != returned {
			return nil
		}
		seq++ // the handler's receipt belongs to the following outcome
	}
	if !bytes.Equal(m.Result, h.Events[seq-1].Payload) {
		return fmt.Errorf("event %d changed across crash: %s -> %s", seq, m.Result, h.Events[seq-1].Payload)
	}
	return nil
}
