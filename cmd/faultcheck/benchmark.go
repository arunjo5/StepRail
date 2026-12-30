package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"execengine/internal/ledgercheck"
)

// The benchmark shares the crash test's processes, purchase verifier and
// receipt polling interval. Each mode runs against an empty Compose project.
func benchmark(mode string, args []string) error {
	flags := flag.NewFlagSet(mode, flag.ContinueOnError)
	smoke := flags.Bool("smoke", false, "small functional check, omit performance summaries")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", flags.Args())
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	fmt.Printf("benchmark=%s smoke=%t go=%s platform=%s/%s describe_interval=%s\n",
		mode, *smoke, runtime.Version(), runtime.GOOS, runtime.GOARCH, describeInterval)
	ledger := ledgercheck.New(os.Getenv("LEDGER_URL"))
	if _, err := ledger.Audit(ctx, 0, 0); err != nil {
		return fmt.Errorf("benchmark requires an empty reconciled ledger: %w", err)
	}
	if mode == "throughput" {
		return throughput(ctx, ledger, *smoke)
	}
	return recovery(ctx, ledger, *smoke)
}

// bounded keeps up to width requests outstanding. Any failure invalidates
// the entire run. No missed deadlines or failed payments leave the denominator.
func bounded(ctx context.Context, count, width int, fn func(context.Context, int, int) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	var wg sync.WaitGroup
	for slot := range min(count, width) {
		wg.Go(func() {
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= count {
					return
				}
				if err := fn(ctx, slot, i); err != nil {
					cancel(fmt.Errorf("sample %d: %w", i+1, err))
					return
				}
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

// Nearest rank, one based. The samples are sorted by the caller.
func percentile[T float64 | time.Duration](sorted []T, p int) T {
	return sorted[(len(sorted)*p-1)/100]
}

func rates(elapsed []time.Duration, n int) []float64 {
	out := make([]float64, len(elapsed))
	for i, d := range elapsed {
		out[i] = float64(n) / d.Seconds()
	}
	slices.Sort(out)
	return out
}
