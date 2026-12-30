package ledgercheck

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func serve(t *testing.T, replies map[string]string) *Client {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, ok := replies[r.Method+" "+strings.TrimPrefix(r.RequestURI, "/api/v1")]
		if !ok {
			t.Errorf("unexpected request %s %s", r.Method, r.RequestURI)
			http.NotFound(w, r)
			return
		}
		io.WriteString(w, body)
	}))
	t.Cleanup(s.Close)
	return New(s.URL + "/api/v1/")
}

func TestVerify(t *testing.T) {
	const (
		from        = "00000000-0000-0000-0000-000000000001"
		to          = "00000000-0000-0000-0000-000000000002"
		post        = "00000000-0000-0000-0000-000000000003"
		undo        = "00000000-0000-0000-0000-000000000004"
		postPath    = "GET /transactions/" + post
		undoPath    = "GET /transactions/" + undo
		debits      = "GET /accounts/" + from + "/entries?limit=3"
		credits     = "GET /accounts/" + to + "/entries?limit=3"
		fromBalance = "GET /accounts/" + from + "/balance"
		toBalance   = "GET /accounts/" + to + "/balance"
	)
	line := func(id int, account, tx string, amount int) string {
		return fmt.Sprintf(`{"id":%d,"account_id":%q,"transaction_id":%q,"currency":"USD","amount":%d}`, id, account, tx, amount)
	}
	debit, credit := line(1, from, post, -500), line(2, to, post, 500)
	refund, charge := line(3, from, undo, 500), line(4, to, undo, -500)
	extra := line(5, to, undo, 500) + "," + line(6, to, post, -500)
	for _, tc := range []struct {
		name                            string
		soldOut                         bool
		path, old, replacement, wantErr string
	}{
		{"paid", false, "", "", "", ""},
		{"compensated", true, "", "", "", ""},
		{"offsetting transfers", false, credits, credit, extra + "," + credit, "unexpected history entry"},
		{"missing debit", true, debits, "," + debit, "", "entries missing"},
		{"repeated entry", true, credits, charge, credit, "unexpected history entry"},
		{"changed transaction ID", false, debits, post, undo, "unexpected history entry"},
		{"changed entry ID", false, credits, `"id":2`, `"id":7`, "unexpected history entry"},
		{"reused entry ID across postings", true, undoPath, `"id":3`, `"id":1`, "unexpected entry"},
		{"wrong reversal link", true, undoPath, post, undo, "invalid transaction"},
		{"wrong sign", false, postPath, "-500", "500", "unexpected entry"},
		{"extra debit", false, postPath, credit, debit, "unexpected entry"},
		{"wrong balance", false, fromBalance, "-500", "500", "expected -500 USD"},
		{"missing zero balance", true, toBalance, `,"amount":0`, "", "expected 0 USD"},
		{"wrong status", true, "receipt", "compensated", "paid", "expected compensation"},
		{"same reversal ID", true, "receipt", undo, post, "distinct reversal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left, right, net := debit, credit, 500
			receipt := fmt.Sprintf(`{"status":"paid","transaction_id":%q}`, post)
			if tc.soldOut {
				left, right, net = refund+","+debit, charge+","+credit, 0
				receipt = fmt.Sprintf(`{"status":"compensated","transaction_id":%q,"reversal_id":%q}`, post, undo)
			}
			replies := map[string]string{
				"receipt":   receipt,
				postPath:    fmt.Sprintf(`{"id":%q,"status":"committed","entries":[%s,%s]}`, post, credit, debit),
				undoPath:    fmt.Sprintf(`{"id":%q,"status":"committed","reverses_transaction_id":%q,"entries":[%s,%s]}`, undo, post, refund, charge),
				debits:      fmt.Sprintf(`{"account_id":%q,"entries":[%s]}`, from, left),
				credits:     fmt.Sprintf(`{"account_id":%q,"entries":[%s]}`, to, right),
				fromBalance: fmt.Sprintf(`{"account_id":%q,"balances":[{"currency":"USD","amount":%d}]}`, from, -net),
				toBalance:   fmt.Sprintf(`{"account_id":%q,"balances":[{"currency":"USD","amount":%d}]}`, to, net),
			}
			if tc.path != "" {
				replies[tc.path] = strings.Replace(replies[tc.path], tc.old, tc.replacement, 1)
			}
			c := serve(t, replies)
			err := c.Verify(t.Context(), []byte(replies["receipt"]), from, to, 500, tc.soldOut)
			if tc.wantErr == "" && err != nil {
				t.Fatal(err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("wanted %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestAudit(t *testing.T) {
	const counts = `{"total":3,"committed":2,"failed":1,"pending":0}`
	const report = `{"ok":true,"checks":[{"name":"balance","ok":true}]}`
	for _, tc := range []struct {
		name, overview, reconcile string
		valid                     bool
	}{
		{"clean ledger", counts, report, true},
		{"extra posting", `{"total":4,"committed":3,"failed":1,"pending":0}`, report, false},
		{"pending intent", `{"total":4,"committed":2,"failed":1,"pending":1}`, report, false},
		{"missing pending count", `{"total":3,"committed":2,"failed":1}`, report, false},
		{"empty report", counts, `{"ok":true,"checks":[]}`, false},
		{"failed check", counts, `{"ok":true,"checks":[{"name":"balance","ok":false}]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := serve(t, map[string]string{"GET /overview": tc.overview, "POST /admin/reconcile": tc.reconcile})
			checks, err := c.Audit(t.Context(), 2, 1)
			if (err == nil) != tc.valid || (tc.valid && checks != 1) {
				t.Fatalf("checks=%d err=%v", checks, err)
			}
		})
	}
}

func TestObserveBeforeRecovery(t *testing.T) {
	const (
		account = "00000000-0000-0000-0000-000000000001"
		post    = "00000000-0000-0000-0000-000000000002"
		undo    = "00000000-0000-0000-0000-000000000003"
	)
	entry := func(id string, amount int) string {
		return fmt.Sprintf(`{"account_id":%q,"transaction_id":%q,"amount":%d,"currency":"USD"}`, account, id, amount)
	}
	debit, credit := entry(post, -500), entry(undo, 500)
	for _, tc := range []struct {
		name, entries, posting, reversal string
		valid                            bool
	}{
		{"no posting", "[]", "", "", true},
		{"paid", "[" + debit + "]", post, "", true},
		{"refunded", "[" + credit + "," + debit + "]", post, undo, true},
		{"duplicate debit", "[" + debit + "," + debit + "]", "", "", false},
		{"wrong value", "[" + entry(post, -501) + "]", "", "", false},
		{"missing data", "null", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := serve(t, map[string]string{"GET /accounts/" + account + "/entries?limit=3": fmt.Sprintf(`{"account_id":%q,"entries":%s}`, account, tc.entries)})
			p, r, err := c.Observe(t.Context(), account, 500)
			if (err == nil) != tc.valid || p != tc.posting || r != tc.reversal {
				t.Fatalf("observed %q %q, err=%v", p, r, err)
			}
		})
	}
}
