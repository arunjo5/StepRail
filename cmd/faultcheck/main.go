// Command faultcheck runs isolated payment sagas against real Postgres and
// LedgerCore. Run through scripts/test-faults.sh on a fresh Compose project.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"execengine/internal/history"
	"execengine/internal/ledgercheck"
)

func main() {
	log.SetFlags(0)
	if len(os.Args) == 2 && os.Args[1] == "child" {
		if err := child(context.Background()); err != nil {
			log.Fatal(err)
		}
		return
	}
	n := flag.Int("trials", 10000, "random trials after the fixed matrix")
	seed := flag.Uint64("seed", 42, "campaign seed")
	parallel := flag.Int("parallel", 16, "concurrent isolated schemas (1-32)")
	single := flag.Int("trial", 0, "run one numbered random trial alone (1-based)")
	flag.Parse()
	if *n < 0 || *single < 0 || *parallel < 1 || *parallel > 32 || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *n, *seed, *parallel, *single); err != nil {
		log.Fatal(err)
	}
}

func matrix() []trial {
	var all []trial
	for _, sold := range []bool{false, true} {
		t := trial{SoldOut: sold, Cents: 1250}
		for seq := 1; seq <= t.length(); seq++ {
			phases := []string{before, after}
			if seq%2 == 0 && seq < t.length() {
				phases = append(phases, claimed, returned)
			}
			for _, phase := range phases {
				t.cut = cut{fmt.Sprintf("fixed-%d", len(all)+1), seq, phase}
				all = append(all, t)
			}
		}
	}
	return all
}

// A trial has its own PRNG stream. A change in scheduling or parallelism
// must not affect any later choice of victim, amount, path, or delay.
func randomTrial(seed uint64, i int) trial {
	r := rand.New(rand.NewPCG(seed, uint64(i)))
	t := trial{SoldOut: r.IntN(2) == 1, Cents: 1 + r.Int64N(1000000)}
	t.ID = fmt.Sprintf("random-%d", i)
	if r.IntN(2) == 0 {
		t.Seq = 1 + r.IntN(t.length())
		t.Phase = []string{before, after, commitRace, commitRace}[r.IntN(4)]
		if t.Seq == t.length() {
			t.Phase = before // Keep the random campaign strictly pre-terminal.
		}
	} else {
		t.Seq = 2 * (1 + r.IntN(t.length()/2-1))
		t.Phase = []string{claimed, returned, handlerRace, handlerRace}[r.IntN(4)]
	}
	if t.Phase == handlerRace || (t.Phase == commitRace && r.IntN(2) == 1) {
		t.Delay = time.Duration(r.IntN(2001)) * time.Microsecond
	}
	return t
}

func run(ctx context.Context, n int, seed uint64, parallel, single int) error {
	fixed := matrix()
	if single != 0 {
		parallel = 1
		fixed = nil
		n = 1
	}
	fmt.Printf("seed=%d parallel=%d lease=100ms fixed=%d random=%d trial=%d\n", seed, parallel, len(fixed), n, single)
	ledger := ledgercheck.New(os.Getenv("LEDGER_URL"))
	lanes := make([]lane, parallel)
	for i := range lanes {
		schema := fmt.Sprintf("lane_%d", i)
		db, err := openPool(ctx, schema, nil)
		if err != nil {
			return err
		}
		defer db.Close()
		if _, err := db.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
			return err
		}
		if err := history.New(db).Migrate(ctx); err != nil {
			return err
		}
		lanes[i] = lane{schema, db, ledger}
	}
	var totals stats
	if len(fixed) > 0 {
		if err := totals.batch(ctx, lanes, fixed, true); err != nil {
			return fmt.Errorf("fixed matrix: %w", err)
		}
	}
	if n > 0 {
		random := make([]trial, n)
		for i := range random {
			random[i] = randomTrial(seed, i+1)
		}
		if single != 0 {
			random[0] = randomTrial(seed, single)
			fmt.Printf("selected %+v\n", random[0])
		}
		if err := totals.batch(ctx, lanes, random, false); err != nil {
			return fmt.Errorf("seed=%d: %w", seed, err)
		}
	}
	checks, err := ledger.Audit(ctx, totals.kills+totals.reversed, 0)
	if err != nil {
		return err
	}
	fmt.Printf("PASS purchases=%d confirmed_SIGKILL=%d postings=%d reversals=%d pending=0 failed=0 reconciliation_checks=%d\n",
		totals.kills, totals.kills, totals.kills, totals.reversed, checks)
	return nil
}

type stats struct {
	kills, reversed int
}

func (s *stats) batch(ctx context.Context, lanes []lane, trials []trial, fixed bool) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	queue := make(chan trial, len(trials))
	for _, t := range trials {
		queue <- t
	}
	close(queue)
	type result struct {
		trial
		observation
	}
	results := make(chan result, len(lanes))
	var wg sync.WaitGroup
	for _, l := range lanes {
		wg.Go(func() {
			for t := range queue {
				if ctx.Err() != nil {
					return
				}
				n, err := l.run(ctx, t)
				if err != nil {
					cancel(fmt.Errorf("%+v: %w", t, err))
					return
				}
				results <- result{t, n}
			}
		})
	}
	go func() { wg.Wait(); close(results) }()
	phases := map[string]int{}
	var paid, compensated [9]int
	verified, won, lostPost, lostReversal := 0, 0, 0, 0
	for r := range results {
		verified++
		s.kills++
		phases[r.Phase]++
		if r.Phase == commitRace && r.prefix == r.Seq {
			won++
		}
		if r.post != "" && r.prefix < 3 {
			lostPost++
		}
		if r.reversal != "" && r.prefix < 7 {
			lostReversal++
		}
		if r.SoldOut {
			s.reversed++
			compensated[r.prefix]++
		} else {
			paid[r.prefix]++
		}
		if verified%500 == 0 {
			log.Printf("verified %d/%d randomized purchases", verified, len(trials))
		}
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if verified != len(trials) {
		return fmt.Errorf("only verified %d/%d trials", verified, len(trials))
	}
	label := "random"
	if fixed {
		label = "fixed"
	}
	fmt.Printf("%s verified=%d coordinator=%d worker=%d\n", label, verified, phases[before]+phases[after]+phases[commitRace], phases[claimed]+phases[returned]+phases[handlerRace])
	fmt.Printf("  before=%d after=%d commit_race=%d (committed=%d rolled_back_or_absent=%d)\n", phases[before], phases[after], phases[commitRace], won, phases[commitRace]-won)
	fmt.Printf("  claimed=%d returned=%d handler_race=%d\n", phases[claimed], phases[returned], phases[handlerRace])
	fmt.Printf("  committed without a recorded receipt before recovery: postings=%d reversals=%d\n", lostPost, lostReversal)
	fmt.Printf("  kills by durable prefix (starting at 0): paid=%v compensated=%v\n", paid[:7], compensated)
	return nil
}
