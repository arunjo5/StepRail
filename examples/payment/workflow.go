package payment

import "execengine/internal/workflow"

// Workflow is ordinary Go code. The authorization lives in a local variable.
// After a restart, the first call reconstructs it from the recorded result.
func Workflow(ctx *workflow.Context, cents int64) (string, error) {
	authorization, err := workflow.Activity[string](ctx, "authorize", cents)
	if err != nil {
		return "", err
	}
	return workflow.Activity[string](ctx, "capture", authorization)
}
