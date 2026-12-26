package history

import (
	"fmt"
	"time"
)

// ActivityOptions is part of the recorded command. Zero values preserve
// the original single schedule with no deadline.
type ActivityOptions struct {
	Timeout        time.Duration // From scheduling to outcome, including queue time.
	MaxAttempts    int           // Counts the original schedule, not lease redeliveries.
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}

// ValidDuration uses an exact unit shared by Go, SQL and the replay format.
func ValidDuration(d time.Duration) bool { return d > 0 && d%time.Millisecond == 0 }

func (o ActivityOptions) Validate() error {
	switch {
	case o.Timeout != 0 && !ValidDuration(o.Timeout):
		return fmt.Errorf("%w: timeout must be a positive whole number of milliseconds", ErrInvalid)
	case o.MaxAttempts < 0:
		return fmt.Errorf("%w: negative attempt limit", ErrInvalid)
	case o.MaxAttempts <= 1:
		if o.InitialBackoff != 0 || o.MaxBackoff != 0 {
			return fmt.Errorf("%w: backoff requires multiple attempts", ErrInvalid)
		}
	case !ValidDuration(o.InitialBackoff) || !ValidDuration(o.MaxBackoff) || o.MaxBackoff < o.InitialBackoff:
		return fmt.Errorf("%w: expected positive whole milliseconds and initial backoff <= maximum backoff", ErrInvalid)
	}
	return nil
}
