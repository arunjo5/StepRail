package history

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestAppendCrash(t *testing.T) {
	const id = "crash-test"
	events := []Event{
		{Kind: ActivityCompleted, ScheduledSeq: 2, Payload: json.RawMessage(`"posted"`)},
		{Kind: WorkflowCompleted, Payload: json.RawMessage(`"paid"`)},
	}
	batchFor := func(phase string) []Event {
		if phase == "after_autocommit" {
			return events[:1]
		}
		return events
	}

	// Only the subprocess installs a tracer. The parent observes the outcome
	// through an independent pool, exactly as a recovering worker would.
	if phase := os.Getenv("HISTORY_CRASH_PHASE"); phase != "" {
		cfg, err := pgxpool.ParseConfig(os.Getenv("HISTORY_TEST_DATABASE_URL"))
		if err != nil {
			t.Fatal(err)
		}
		cfg.ConnConfig.Tracer = appendBarrier(phase)
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		err = New(pool).Append(t.Context(), id, 2, batchFor(phase)...)
		t.Fatalf("append returned without stopping at %s: %v", phase, err)
	}

	for _, phase := range []string{"mid_batch", "before_commit", "after_commit", "after_autocommit"} {
		t.Run(phase, func(t *testing.T) {
			batch := batchFor(phase)
			store := integrationStore(t)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			load := func() History {
				t.Helper()
				h, err := store.Load(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				return h
			}
			if err := store.Start(ctx, id, "payment", 1, json.RawMessage(`{}`)); err != nil {
				t.Fatal(err)
			}
			schedule := Event{Kind: ActivityScheduled, Name: "post", Payload: json.RawMessage(`{}`)}
			if err := store.Append(ctx, id, 1, schedule); err != nil {
				t.Fatal(err)
			}
			initial := load()
			kill := pauseWriter(t, ctx, phase)
			kill()

			if phase == "mid_batch" || phase == "before_commit" {
				if got := load(); !reflect.DeepEqual(got, initial) {
					t.Fatalf("uncommitted append changed history: %+v", got)
				}
				if err := store.Append(ctx, id, 2, batch...); err != nil {
					t.Fatalf("retry interrupted append: %v", err)
				}
			}
			wantStatus := Completed
			if phase == "after_autocommit" {
				wantStatus = Running
			}
			got := load()
			if got.Status != wantStatus || len(got.Events) != 2+len(batch) || !reflect.DeepEqual(got.Events[:2], initial.Events) {
				t.Fatalf("expected unchanged prefix and complete batch: %+v", got)
			}
			for i, want := range batch {
				if rec := got.Events[i+2]; rec.Seq != int64(i+3) || !reflect.DeepEqual(rec.Event, want) {
					t.Fatalf("record %d = %+v, want %+v", i+3, rec, want)
				}
			}
			if err := store.Append(ctx, id, 2, batch...); !errors.Is(err, ErrConflict) {
				t.Fatalf("stale retry: got %v, want ErrConflict", err)
			}
			if retry := load(); !reflect.DeepEqual(retry, got) {
				t.Fatalf("stale retry changed history: %+v", retry)
			}
		})
	}
}

// pauseWriter returns only when the child is suspended at the requested
// database operation. The caller can observe other clients before killing it.
func pauseWriter(t *testing.T, ctx context.Context, phase string) func() {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAppendCrash$")
	cmd.Env = append(os.Environ(), "HISTORY_CRASH_PHASE="+phase)
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(out)
	for lines.Scan() {
		if lines.Text() == phase {
			break
		}
		t.Log(lines.Text())
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	if lines.Text() != phase {
		t.Fatalf("missed %s: pipe=%v context=%v", phase, lines.Err(), ctx.Err())
	}
	return func() {
		t.Helper()
		killErr := cmd.Process.Kill()
		waitErr := cmd.Wait()
		if killErr != nil || ctx.Err() != nil {
			t.Fatalf("kill at %s: kill=%v wait=%v context=%v", phase, killErr, waitErr, ctx.Err())
		}
		if cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatalf("expected SIGKILL, got %v", waitErr)
		}
	}
}

// The tracer stops the child inside the driver before Append can return.
// The parent waits for the chosen database operation, never a timed delay.
type appendBarrier string

func (b appendBarrier) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if b == "before_commit" && strings.EqualFold(data.SQL, "commit") {
		fmt.Println(b)
		<-ctx.Done()
	}
	return ctx
}

func (b appendBarrier) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if data.Err != nil {
		return
	}
	if ((b == "mid_batch" || b == "after_autocommit") && data.CommandTag.Insert() && data.CommandTag.RowsAffected() == 1) ||
		(b == "after_commit" && data.CommandTag.String() == "COMMIT") {
		fmt.Println(b)
		<-ctx.Done()
	}
}
