// Package history stores the ordered facts of a workflow execution.
package history

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrNotFound   = errors.New("workflow not found")
	ErrIDInUse    = errors.New("workflow ID already used for a different start")
	ErrConflict   = errors.New("history advanced, reload before appending")
	ErrInvalid    = errors.New("invalid history event")
	ErrTransition = errors.New("invalid workflow transition")
)

type Kind string

const (
	WorkflowStarted   Kind = "WorkflowStarted"
	ActivityScheduled Kind = "ActivityScheduled"
	ActivityCompleted Kind = "ActivityCompleted"
	ActivityFailed    Kind = "ActivityFailed"
	WorkflowCompleted Kind = "WorkflowCompleted"
	WorkflowFailed    Kind = "WorkflowFailed"
)

type Status string

const (
	Running   Status = "running"
	Waiting   Status = "waiting"
	Completed Status = "completed"
	Failed    Status = "failed"
)

func (k Kind) status() Status {
	switch k {
	case WorkflowStarted, ActivityCompleted, ActivityFailed:
		return Running
	case ActivityScheduled:
		return Waiting
	case WorkflowCompleted:
		return Completed
	case WorkflowFailed:
		return Failed
	default:
		return ""
	}
}

// Event is a proposed fact. Only the store assigns its position and timestamp.
// Payload holds the JSON input, result or error. Use literal null for no value.
type Event struct {
	Kind         Kind
	Name         string // Workflow or activity name at start or schedule time.
	Version      int    // Workflow code version, pinned by WorkflowStarted.
	ScheduledSeq int64  // Activity outcomes point to their scheduling event.
	Payload      json.RawMessage
}

type Record struct {
	Seq        int64
	RecordedAt time.Time
	Event
}

type History struct {
	ID     string
	Status Status
	Events []Record
}

// LastSeq is the expected position for the next Append.
func (h History) LastSeq() int64 { return int64(len(h.Events)) }

// ValidName checks names and IDs before storing them in PostgreSQL text fields.
func ValidName(s string) bool {
	return strings.TrimSpace(s) != "" && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func (e Event) validate() error {
	if !utf8.Valid(e.Payload) || !json.Valid(e.Payload) {
		return fmt.Errorf("%w: %s requires a JSON payload", ErrInvalid, e.Kind)
	}
	var valid bool
	switch e.Kind {
	case WorkflowStarted:
		valid = ValidName(e.Name) && e.Version > 0 && e.ScheduledSeq == 0
	case ActivityScheduled:
		valid = ValidName(e.Name) && e.Version == 0 && e.ScheduledSeq == 0
	case ActivityCompleted, ActivityFailed:
		valid = e.Name == "" && e.Version == 0 && e.ScheduledSeq > 0
	case WorkflowCompleted, WorkflowFailed:
		valid = e.Name == "" && e.Version == 0 && e.ScheduledSeq == 0
	}
	if !valid {
		return fmt.Errorf("%w: unexpected kind or fields for %q", ErrInvalid, e.Kind)
	}
	return nil
}

// Validate checks a complete snapshot, including histories supplied for
// offline replay. A result can only belong to the schedule that precedes it.
func (h History) Validate() error {
	if !ValidName(h.ID) || len(h.Events) == 0 {
		return fmt.Errorf("%w: missing workflow ID or start", ErrInvalid)
	}
	var status Status
	for i, r := range h.Events {
		if r.Seq != int64(i)+1 {
			return fmt.Errorf("%w: workflow %q expected sequence %d, got %d", ErrInvalid, h.ID, i+1, r.Seq)
		}
		next, err := transition(status, int64(i), r.Event)
		if err != nil {
			return fmt.Errorf("invalid history %q at %d: %w", h.ID, r.Seq, err)
		}
		status = next
	}
	if status != h.Status {
		return fmt.Errorf("%w: workflow %q has status %q, expected %q", ErrInvalid, h.ID, h.Status, status)
	}
	return nil
}

// Sequential workflows have at most one outstanding activity. Its schedule
// is always the last event until an outcome arrives, so the tail is enough to
// check a new write. Load applies the same rules to every event in order.
func transition(status Status, seq int64, e Event) (Status, error) {
	if err := e.validate(); err != nil {
		return "", err
	}
	var allowed bool
	switch e.Kind {
	case WorkflowStarted:
		allowed = status == "" && seq == 0
	case ActivityScheduled, WorkflowCompleted, WorkflowFailed:
		allowed = status == Running
	case ActivityCompleted, ActivityFailed:
		allowed = status == Waiting && e.ScheduledSeq == seq
	}
	if !allowed {
		return "", fmt.Errorf("%w: cannot apply %s to %q at sequence %d", ErrTransition, e.Kind, status, seq)
	}
	return e.Kind.status(), nil
}
