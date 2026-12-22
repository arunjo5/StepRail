package main

import "execengine/internal/workflow"

// Payment is ordinary Go code. The authorization lives in a local variable.
// After a restart, the first call reconstructs it from the recorded result.
func Payment(ctx *workflow.Context, cents int64) (string, error) {
	authorization, err := workflow.Activity[string](ctx, "authorize", cents)
	if err != nil {
		return "", err
	}
	return workflow.Activity[string](ctx, "capture", authorization)
}
