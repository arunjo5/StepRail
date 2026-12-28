package ledger

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

const (
	from = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	to   = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	post = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
	undo = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
)

func clientFor(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := New(server.URL + "/api/v1/")
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func receipt(id, original string, cents int64) string {
	return fmt.Sprintf(`{"id":%q,"status":"committed","reverses_transaction_id":%q,"committed_at":"2026-01-01T00:00:00Z","entries":[
		{"id":1,"transaction_id":%q,"account_id":%q,"currency":"USD","amount":%d},
		{"id":2,"transaction_id":%q,"account_id":%q,"currency":"USD","amount":%d}]}`,
		id, original, id, from, -cents, id, to, cents)
}

// Lose the reply on a reused connection. Neither posting nor reversal may
// trigger an implicit second POST inside the transport. The next invocation
// must reproduce the original bytes and accept the cached receipt.
func TestLostReply(t *testing.T) {
	const wire = `{"description":"StepRail payment","entries":[{"account_id":"` + from + `","currency":"USD","amount":-2500},{"account_id":"` + to + `","currency":"USD","amount":2500}]}`
	for _, tc := range []struct {
		op, original, id, path, body string
		cents                        int64
	}{
		{"post", "", post, "/transactions", wire, 2500},
		{"reverse", post, undo, "/transactions/" + post + "/reverse", "", -2500},
	} {
		t.Run(tc.op, func(t *testing.T) {
			var calls atomic.Int32
			req := Request{Transfer: Transfer{from, to, 2500}, Original: tc.original}
			if string(req.Body()) != tc.body {
				t.Fatalf("changed wire contract: %s", req.Body())
			}
			client := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil || string(body) != tc.body || r.Method != "POST" || r.URL.Path != "/api/v1"+tc.path {
					t.Errorf("unexpected request: %s %s %s, %v", r.Method, r.URL.Path, body, err)
				}
				const hash = "3bf8b157c4238eefe5ae4a66eca81c6b887d4dcedb58dd674271859f4dc2edfd"
				if key := r.Header.Get("Idempotency-Key"); key != "steprail:v1:"+hash+":"+tc.op+":0" {
					t.Errorf("changed idempotency key: %s", key)
				}
				switch calls.Add(1) {
				case 1:
					w.WriteHeader(409)
					io.WriteString(w, `{"code":"in_progress"}`)
				case 2:
					panic(http.ErrAbortHandler)
				default:
					w.Header().Set("Idempotent-Replayed", "true")
					w.WriteHeader(201)
					io.WriteString(w, receipt(tc.id, tc.original, tc.cents))
				}
			})
			for i, want := range []Result{
				{State: Unknown, Code: "in_progress"},
				{State: Unknown, Code: "transport"},
				{State: Committed, ID: tc.id},
			} {
				got := client.Submit(t.Context(), "order-42", req)
				if got != want || int(calls.Load()) != i+1 {
					t.Fatalf("submission %d returned %+v after %d requests, want %+v", i+1, got, calls.Load(), want)
				}
			}
		})
	}
}

func TestKeyIdentity(t *testing.T) {
	keys := make(chan string, 1)
	client := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
		keys <- r.Header.Get("Idempotency-Key")
		w.WriteHeader(409)
		io.WriteString(w, `{"code":"idempotency_conflict"}`)
	})
	id := strings.Repeat("unicode\nΔ", 500)
	key := func(id string, req Request) string {
		t.Helper()
		if got := client.Submit(t.Context(), id, req); got.State != Conflict {
			t.Fatal(got)
		}
		return <-keys
	}
	r := Request{Transfer: Transfer{from, to, 1}}
	first := key(id, r)
	r.Cents++
	if len(first) == 0 || len(first) > 255 || key(id, r) != first || key(id+"x", r) == first {
		t.Fatal("key must depend on workflow identity independently of body or input length")
	}
	r.Generation++
	if key(id, r) == first {
		t.Fatal("confirmed failed generation must have a distinct successor")
	}
}

func TestAmbiguousResults(t *testing.T) {
	good := receipt(post, "", 2500)
	for _, tc := range []struct {
		status int
		body   string
	}{
		{201, good + "{}"},
		{201, good + strings.Repeat(" ", 65536)},
		{201, strings.Replace(good, "committed", "pending", 1)},
		{201, strings.Replace(good, `"id":2`, `"id":1`, 1)},
		{201, strings.Replace(good, post, undo, 1)},
		{201, strings.Replace(good, from, to, 1)},
		{201, strings.ReplaceAll(good, "USD", "EUR")},
		{201, receipt(post, undo, 2500)},
		{201, receipt(post, "", 2499)},
		{201, receipt(post, "", -2500)},
		{200, good},
		{503, `{"code":"prior_attempt_failed"}`},
		{409, `{"code":"prior_attempt_failed"`},
		{409, `{"code":"in_progress","code":"prior_attempt_failed"}`},
		{409, `{"code":"idempotency_conflict","CODE":"prior_attempt_failed"}`},
		{409, `{"code":"overdraft"}`},
		{400, `{"code":"prior_attempt_failed"}`},
		{400, `{"code":"unknown_external_text"}`},
		{302, ""},
	} {
		client := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/v1/transactions" {
				t.Error("followed redirect")
			}
			w.Header().Set("Location", "/other")
			w.WriteHeader(tc.status)
			io.WriteString(w, tc.body)
		})
		got := client.Submit(t.Context(), "wf", Request{Transfer: Transfer{from, to, 2500}})
		if got.State != Unknown || got.ID != "" || got.Code == "unknown_external_text" {
			t.Fatalf("unsafe result %+v for HTTP %d, %.120s", got, tc.status, tc.body)
		}
	}
}

func TestReversalRequiresOppositeEntriesAndOriginalID(t *testing.T) {
	for _, body := range []string{
		receipt(undo, from, -2500), // linked to the wrong transaction
		receipt(undo, post, 2500),  // same sign as the original
		receipt(post, post, -2500), // reused the original ID
	} {
		client := clientFor(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(201)
			io.WriteString(w, body)
		})
		r := Request{Transfer: Transfer{from, to, 2500}, Original: post}
		if got := client.Submit(t.Context(), "wf", r); got.State != Unknown || got.ID != "" {
			t.Fatalf("accepted an invalid reversal: %+v", got)
		}
	}
}

func TestDefinitiveErrors(t *testing.T) {
	for _, tc := range []struct {
		status      int
		code, state string
	}{
		{409, "prior_attempt_failed", Failed},
		{409, "idempotency_conflict", Conflict},
		{409, "not_committed", Conflict},
		{400, "overdraft", Rejected},
		{400, "unknown_account", Rejected},
	} {
		body := []byte(fmt.Sprintf(`{"code":%q,"error":"server detail"}`, tc.code))
		if got := classify(tc.status, body); got != (Result{State: tc.state, Code: tc.code}) {
			t.Fatalf("%s: %+v", tc.code, got)
		}
	}
}

func TestInvalidInputNeverReachesLedger(t *testing.T) {
	for _, base := range []string{"", "/api/v1", "file:///tmp", "https://u:p@host", "http://host?key=x", "http://host#fragment"} {
		if _, err := New(base); err == nil {
			t.Errorf("accepted invalid base %q", base)
		}
	}
	client := clientFor(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected call") })
	for _, r := range []Request{
		{Transfer: Transfer{from, from, 2500}},
		{Transfer: Transfer{from, strings.ToUpper(to), 2500}},
		{Transfer: Transfer{from, "not-a-uuid", 2500}},
		{Transfer: Transfer{from, to, 0}},
		{Transfer: Transfer{from, to, -1}},
		{Transfer: Transfer{from, to, 1_000_000_000_000_001}},
		{Transfer: Transfer{from, to, 2500}, Original: "../admin"},
	} {
		if result := client.Submit(t.Context(), "wf", r); result.State != Rejected {
			t.Fatalf("invalid input %+v gave %+v", r, result)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if result := client.Submit(ctx, "wf", Request{Transfer: Transfer{from, to, 1}}); result.State != Unknown {
		t.Fatalf("canceled request gave %+v", result)
	}
}
