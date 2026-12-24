// Package workflow runs sequential Go workflows against immutable event histories.
// Workflow code makes decisions. Only activities may interact with the outside world.
package workflow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"

	"execengine/internal/history"
)

var (
	ErrNotRegistered  = errors.New("workflow version not registered")
	ErrWorkflowPanic  = errors.New("workflow panic")
	ErrNondeterminism = errors.New("workflow diverged from history")
	ErrCodec          = errors.New("workflow payload conversion failed")
)

type key struct {
	name    string
	version int
}

type definition struct {
	validate func(json.RawMessage) error
	run      func(*Context, json.RawMessage) (history.Event, error)
}

// Registry's zero value is ready to use. Each name and version can be bound
// exactly once. A missing version must never fall through to newer code.
type Registry struct {
	mu   sync.RWMutex
	defs map[key]*definition
}

// Register adapts a typed workflow to the JSON stored in history. Returning
// an error from the workflow is a business failure. A codec error is an engine
// error and leaves the workflow available for replay with compatible code.
func Register[I, O any](r *Registry, name string, version int, fn func(*Context, I) (O, error)) error {
	if !history.ValidName(name) || version < 1 || fn == nil {
		return errors.New("registration requires a name, positive version and function")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.defs == nil {
		r.defs = make(map[key]*definition)
	}
	k := key{name, version}
	if _, ok := r.defs[k]; ok {
		return fmt.Errorf("workflow %q v%d already registered", name, version)
	}
	d := &definition{}
	d.validate = func(raw json.RawMessage) error {
		_, err := decode[I](raw)
		return err
	}
	d.run = func(c *Context, raw json.RawMessage) (history.Event, error) {
		input, err := decode[I](raw)
		if err != nil {
			return history.Event{}, fmt.Errorf("input at event 1: %w", err)
		}
		output, failure := fn(c, input)
		kind := history.WorkflowCompleted
		var value any = output
		if failure != nil {
			kind, value = history.WorkflowFailed, failure.Error()
		}
		payload, err := json.Marshal(value)
		if err != nil {
			return history.Event{}, fmt.Errorf("%w: workflow result: %w", ErrCodec, err)
		}
		return history.Event{Kind: kind, Payload: payload}, nil
	}
	r.defs[k] = d
	return nil
}

// ValidateInput rejects unknown versions and incompatible JSON before a
// workflow ID is committed. It never runs workflow code or an activity.
func (r *Registry) ValidateInput(name string, version int, input json.RawMessage) (err error) {
	d := r.lookup(name, version)
	if d == nil {
		return ErrNotRegistered
	}
	if !json.Valid(input) {
		return ErrCodec
	}
	// A user-defined UnmarshalJSON can panic, just as it can during Replay.
	defer func() {
		if recover() != nil {
			err = ErrCodec
		}
	}()
	return d.validate(input)
}

func (r *Registry) lookup(name string, version int) *definition {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.defs[key{name, version}]
}

// History already checked JSON syntax. Reject unknown struct fields and a
// top-level null for value types. Required fields still need domain checks.
func decode[T any](raw json.RawMessage) (T, error) {
	var value T
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		switch reflect.TypeFor[T]().Kind() {
		case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface:
		default:
			return value, fmt.Errorf("%w: null cannot populate %v", ErrCodec, reflect.TypeFor[T]())
		}
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	if err := dec.Decode(&value); err != nil {
		return value, fmt.Errorf("%w: %w", ErrCodec, err)
	}
	return value, nil
}
