package main

import (
	"context"
	"fmt"
	"slices"
	"time"

	"execengine/internal/ledgercheck"
)

// Each cut follows a real ledger commit. Before event 3 is durable,
// recovery must redeliver ledger.post before it can schedule fulfillment.
type scenario struct {
	name  string
	phase string
	lease time.Duration
}

func (s scenario) trial(i int) trial {
	seq := 3 // recording the ledger.post result
	if s.phase == returned {
		seq = 2 // handler has the receipt but hasn't sent it to the coordinator
	}
	return trial{cut: cut{ID: fmt.Sprintf("%s-%d", s.name, i+1), Seq: seq, Phase: s.phase},
		Cents: 1250, probeLease: s.phase != after}
}

func recovery(ctx context.Context, c *ledgercheck.Client, smoke bool) error {
	n, width := 300, 12
	if smoke {
		n, width = 2, 2
	}
	cases := []scenario{
		{"worker-returned-short", returned, 100 * time.Millisecond},
		{"worker-returned", returned, 3 * time.Second},
		{"coordinator-before", before, 3 * time.Second},
		{"coordinator-after", after, 3 * time.Second},
	}
	fmt.Printf("path=paid amount_cents=1250 lanes=%d samples_per_case=%d\n", width, n)
	lanes := make([]lane, width)
	for i := range lanes {
		l, err := newLane(ctx, c, i)
		if err != nil {
			return err
		}
		defer l.db.Close()
		lanes[i] = l
	}
	for _, s := range cases {
		elapsed := make([]time.Duration, n)
		remaining := make([]time.Duration, n)
		err := bounded(ctx, n, width, func(ctx context.Context, slot, i int) error {
			l := lanes[slot]
			l.lease = s.lease
			o, err := l.run(ctx, s.trial(i))
			if err != nil {
				return err
			}
			elapsed[i], remaining[i] = o.recovery, o.remaining
			return nil
		})
		if err != nil {
			return fmt.Errorf("%s: %w", s.name, err)
		}
		fmt.Printf("case=%s lease=%s verified_sigkill=%d\n", s.name, s.lease, n)
		if !smoke {
			if s.phase != after {
				report("lease_remaining", remaining)
			}
			report("kill_to_receipt", elapsed)
		}
	}
	count := n * len(cases)
	checks, err := c.Audit(ctx, count, 0)
	if err != nil {
		return err
	}
	fmt.Printf("PASS verified_sigkill=%d postings=%d pending=0 failed=0 reconciliation_checks=%d\n", count, count, checks)
	return nil
}

func report(label string, samples []time.Duration) {
	// Keep raw values in trial order to make both distributions auditable.
	fmt.Printf("%s_us", label)
	for _, d := range samples {
		fmt.Printf(" %d", d.Microseconds())
	}
	fmt.Println()
	slices.Sort(samples)
	fmt.Printf("%s_us p50=%d p95=%d p99=%d max=%d\n", label, percentile(samples, 50).Microseconds(), percentile(samples, 95).Microseconds(), percentile(samples, 99).Microseconds(), samples[len(samples)-1].Microseconds())
}
