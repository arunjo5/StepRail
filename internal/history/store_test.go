package history

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Give each test and any child writers their own schema. Only the database
// container is shared, so tests can reuse IDs without deleting history.
func integrationStore(t testing.TB) *Store {
	t.Helper()
	dsn := os.Getenv("HISTORY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("run ./scripts/test-history.sh to include PostgreSQL tests")
	}
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := "history_test_" + strings.ToLower(rand.Text())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		admin.Close(ctx)
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		defer admin.Close(ctx)
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", name)
	u.RawQuery = q.Encode()
	t.Setenv("HISTORY_TEST_DATABASE_URL", u.String())
	pool, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	store := New(pool)
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return store
}

func loadHistory(t *testing.T, s *Store, id string) History {
	t.Helper()
	h, err := s.Load(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestStartIdentity(t *testing.T) {
	s := integrationStore(t)
	ctx := t.Context()
	const id = "payment-1"
	input := json.RawMessage(` { "cents": 9007199254740993, "account": "abc" } `)
	if _, err := s.Load(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing load: %v", err)
	}
	done := Event{Kind: WorkflowCompleted, Payload: json.RawMessage("null")}
	if err := s.Append(ctx, id, 1, done); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing append: %v", err)
	}
	if err := s.Start(ctx, id, "payment", 2, input); err != nil {
		t.Fatal(err)
	}
	first := loadHistory(t, s, id)
	want := Event{Kind: WorkflowStarted, Name: "payment", Version: 2, Payload: input}
	if first.ID != id || first.Status != Running || first.LastSeq() != 1 ||
		first.Events[0].RecordedAt.IsZero() || !reflect.DeepEqual(first.Events[0].Event, want) {
		t.Fatalf("unexpected start: %+v", first)
	}
	if err := s.Append(ctx, id, first.LastSeq(), done); err != nil {
		t.Fatal(err)
	}
	completed := loadHistory(t, s, id)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(ctx, id, "payment", 2, input); err != nil {
		t.Fatalf("identical retry: %v", err)
	}
	for _, err := range []error{
		s.Start(ctx, id, "refund", 2, input),
		s.Start(ctx, id, "payment", 3, input),
		s.Start(ctx, id, "payment", 2, json.RawMessage(strings.TrimSpace(string(input)))),
	} {
		if !errors.Is(err, ErrIDInUse) {
			t.Fatalf("different start: got %v, want ErrIDInUse", err)
		}
	}
	if got := loadHistory(t, s, id); !reflect.DeepEqual(got, completed) {
		t.Fatalf("start retry changed a completed workflow: %+v", got)
	}
}

func TestAppendRollbackAndActivityIdentity(t *testing.T) {
	s := integrationStore(t)
	ctx := t.Context()
	const id = "payment-2"
	input := json.RawMessage(`{"cents":100}`)
	if err := s.Start(ctx, id, "payment", 1, input); err != nil {
		t.Fatal(err)
	}
	schedule := Event{Kind: ActivityScheduled, Name: "post", Payload: input}
	failed := Event{Kind: ActivityFailed, ScheduledSeq: 2, Payload: json.RawMessage(`"timeout"`)}
	if err := s.Append(ctx, id, 1, schedule, failed, schedule); err != nil {
		t.Fatal(err)
	}
	waiting := loadHistory(t, s, id)
	if waiting.Status != Waiting || waiting.LastSeq() != 4 {
		t.Fatalf("expected second schedule, got %+v", waiting)
	}
	if err := s.Append(ctx, id, 4, failed); !errors.Is(err, ErrTransition) {
		t.Fatalf("late outcome for the first activity: %v", err)
	}
	failed.ScheduledSeq = 4
	stop := Event{Kind: WorkflowFailed, Payload: json.RawMessage(`"declined"`)}
	if err := s.Append(ctx, id, 4, failed, stop, schedule); !errors.Is(err, ErrTransition) {
		t.Fatalf("append past terminal event: %v", err)
	}
	if got := loadHistory(t, s, id); !reflect.DeepEqual(got, waiting) {
		t.Fatalf("partial batch committed: %+v", got)
	}
	if err := s.Append(ctx, id, 4, failed, stop); err != nil {
		t.Fatal(err)
	}
	if got := loadHistory(t, s, id); got.Status != Failed || got.LastSeq() != 6 {
		t.Fatalf("expected failed workflow, got %+v", got)
	}
	if err := s.Append(ctx, id, 6, schedule); !errors.Is(err, ErrTransition) {
		t.Fatalf("reopened failed workflow: %v", err)
	}
}

func TestConcurrentWriters(t *testing.T) {
	s := integrationStore(t)
	ctx := t.Context()
	const id = "race"
	const writers = 16
	type result struct {
		event Event
		err   error
	}
	started := make(chan error, writers)
	appendNow := make(chan struct{})
	results := make(chan result, writers)
	for i := range writers {
		go func() {
			started <- s.Start(ctx, id, "payment", 1, json.RawMessage("{}"))
			<-appendNow
			event := Event{Kind: ActivityScheduled, Name: "post", Payload: json.RawMessage(fmt.Sprint(i))}
			results <- result{event, s.Append(ctx, id, 1, event)}
		}()
	}
	for range writers {
		if err := <-started; err != nil {
			t.Errorf("identical start: %v", err)
		}
	}
	close(appendNow)
	var winners []Event
	for range writers {
		r := <-results
		switch {
		case r.err == nil:
			winners = append(winners, r.event)
		case !errors.Is(r.err, ErrConflict):
			t.Errorf("unexpected writer error: %v", r.err)
		}
	}
	got := loadHistory(t, s, id)
	if len(winners) != 1 || got.LastSeq() != 2 || !reflect.DeepEqual(got.Events[1].Event, winners[0]) {
		t.Fatalf("winners = %+v, history = %+v", winners, got)
	}
}

func TestLoadRejectsInvalidHistory(t *testing.T) {
	s := integrationStore(t)
	ctx := t.Context()
	if err := s.Start(ctx, "id", "payment", 1, json.RawMessage("{}")); err != nil {
		t.Fatal(err)
	}
	// Bypass the store and record an outcome without a schedule.
	_, err := s.pool.Exec(ctx, `INSERT INTO workflow_events
		(workflow_id, seq, kind, scheduled_seq, payload)
		VALUES ('id', 2, 'ActivityCompleted', 1, 'null')`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(ctx, "id"); !errors.Is(err, ErrTransition) {
		t.Fatalf("invalid persisted transition: %v", err)
	}
}

func TestDatabaseProtectsHistory(t *testing.T) {
	s := integrationStore(t)
	ctx := t.Context()
	if err := s.Start(ctx, "id", "payment", 1, json.RawMessage("{}")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ query, code string }{
		{"UPDATE workflow_events SET name = 'other'", "55000"},
		{"DELETE FROM workflow_events", "55000"},
		{"TRUNCATE workflow_events", "55000"},
		{`INSERT INTO workflow_events (workflow_id, seq, kind, payload)
		  VALUES ('id', 3, 'WorkflowCompleted', 'null')`, "23503"},
	} {
		_, err := s.pool.Exec(ctx, tc.query)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != tc.code {
			t.Fatalf("%s: got %v, want SQLSTATE %s", tc.query, err, tc.code)
		}
	}
}
