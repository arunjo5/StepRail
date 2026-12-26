package payment

import (
	"errors"
	"time"

	"execengine/internal/workflow"
)

type ScheduledInput struct {
	Cents int64         `json:"cents"`
	After time.Duration `json:"after_ns"`
}

// Scheduled is payment v2. Keep v1 registered so an old payment never
// acquires a new initial wait or retry policy during replay.
func Scheduled(ctx *workflow.Context, in ScheduledInput) (string, error) {
	if in.Cents <= 0 || in.After <= 0 || in.After%time.Millisecond != 0 {
		return "", errors.New("expected a positive amount and delay in whole milliseconds")
	}
	workflow.Sleep(ctx, in.After)
	opts := workflow.ActivityOptions{
		Timeout: 2 * time.Second, MaxAttempts: 3,
		InitialBackoff: time.Second, MaxBackoff: 2 * time.Second,
	}
	authorization, err := workflow.ActivityWithOptions[string](ctx, "authorize", in.Cents, opts)
	if err != nil {
		return "", err
	}
	return workflow.ActivityWithOptions[string](ctx, "capture", authorization, opts)
}
