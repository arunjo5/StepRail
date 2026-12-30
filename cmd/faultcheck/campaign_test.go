package main

import (
	"encoding/json"
	"testing"
	"time"
)

func TestMatrixCoversEveryBoundaryExactlyOnce(t *testing.T) {
	type target struct {
		soldOut bool
		seq     int
		phase   string
	}
	want := map[target]bool{}
	// Identify the worker cuts from real saga schedules, independent
	// of the position arithmetic used to generate the campaign.
	for _, sold := range []bool{false, true} {
		h, _ := purchaseHistory(t, sold)
		for _, e := range h.Events {
			for _, phase := range []string{before, after} {
				want[target{sold, int(e.Seq), phase}] = true
			}
			if e.Kind == "ActivityScheduled" {
				for _, phase := range []string{claimed, returned} {
					want[target{sold, int(e.Seq), phase}] = true
				}
			}
		}
	}
	ids := map[string]bool{}
	for _, c := range matrix() {
		key := target{c.SoldOut, c.Seq, c.Phase}
		if !want[key] || ids[c.ID] {
			t.Fatalf("duplicate or invalid case: %+v", c)
		}
		ids[c.ID] = true
		delete(want, key)
	}
	if len(want) != 0 || len(ids) != 38 {
		t.Fatalf("got %d distinct cases, missing %v", len(ids), want)
	}
}

func TestRandomPlanIsReproducibleAndPreterminal(t *testing.T) {
	// A single-case rerun must target the same operation as the full run.
	want := trial{cut: cut{ID: "random-150", Seq: 3, Phase: before}, SoldOut: true, Cents: 796173}
	if got := randomTrial(42, 150); got != want {
		t.Fatalf("changed seeded reproducer: %+v", got)
	}
	for i := 1; i <= 10000; i++ {
		c := randomTrial(42, i)
		if c.Seq < 1 || c.Seq > c.length() || c.accepts(c.length()) || c.Delay < 0 || c.Delay > 2*time.Millisecond ||
			(c.worker() && c.Seq%2 != 0) || (!c.accepts(c.Seq) && !c.accepts(c.Seq-1)) {
			t.Fatalf("unreachable or terminal target: %+v", c)
		}
	}
}

func TestRejectMissedBoundary(t *testing.T) {
	for _, tc := range []struct {
		phase    string
		min, max int
	}{
		{before, 1, 1}, {after, 2, 2}, {commitRace, 1, 2},
		{claimed, 2, 2}, {returned, 2, 2}, {handlerRace, 2, 2},
	} {
		c := trial{cut: cut{Seq: 2, Phase: tc.phase}}
		for n := 0; n <= 4; n++ {
			if c.accepts(n) != (n >= tc.min && n <= tc.max) {
				t.Fatalf("wrong acceptance for %s at prefix %d", tc.phase, n)
			}
		}
	}
}

func TestEffectsAtCrash(t *testing.T) {
	empty := observation{}
	paid := observation{post: "p"}
	refunded := observation{post: "p", reversal: "r"}
	for _, tc := range []struct {
		phase   string
		seq     int
		visible observation
		ok      bool
	}{
		{claimed, 2, paid, false},
		{returned, 2, empty, false},
		{handlerRace, 2, empty, true},
		{handlerRace, 2, paid, true},
		{before, 3, paid, true},
		{before, 3, empty, false},
		{returned, 4, refunded, false},
		{claimed, 6, paid, true},
		{handlerRace, 6, empty, false},
		{handlerRace, 6, refunded, true},
		{returned, 6, paid, false},
		{before, 7, refunded, true},
	} {
		c := trial{cut: cut{Seq: tc.seq, Phase: tc.phase}, SoldOut: true}
		if err := tc.visible.check(c); (err == nil) != tc.ok {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}

func TestRejectChangedReceiptAfterRedelivery(t *testing.T) {
	h, _ := purchaseHistory(t, true)
	for _, m := range []marker{
		{cut: cut{Seq: 2, Phase: returned}, Result: h.Events[2].Payload},
		{cut: cut{Seq: 7, Phase: before}, Result: h.Events[6].Payload},
	} {
		if err := m.checkResult(h); err != nil {
			t.Fatal(err)
		}
		m.Result = json.RawMessage(`{"state":"committed","id":"55555555-5555-5555-5555-555555555555"}`)
		if m.checkResult(h) == nil {
			t.Fatalf("accepted changed receipt at %v", m.cut)
		}
	}
}
