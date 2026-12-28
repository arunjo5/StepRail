// Command ledgercheck verifies payments in the isolated demo. It reads the
// public APIs independently of the worker's ledger adapter and its decoders.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"

	"execengine/internal/rpc"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	base   = flag.String("url", "http://ledger:8080/api/v1", "LedgerCore API base URL")
	addr   = flag.String("addr", "127.0.0.1:7233", "coordinator address")
	uuid   = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	client = &http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
)

func must[T any](value T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return value
}

func request(method, path string, want int, dst any) {
	var body io.Reader
	if method == http.MethodPost {
		body = strings.NewReader("{}")
	}
	req := must(http.NewRequest(method, strings.TrimRight(*base, "/")+path, body))
	req.Header.Set("Content-Type", "application/json")
	res := must(client.Do(req))
	defer res.Body.Close()
	if res.StatusCode != want {
		log.Fatalf("%s %s returned %s, want %d", method, path, res.Status, want)
	}
	raw := must(io.ReadAll(io.LimitReader(res.Body, 1<<20)))
	if err := json.Unmarshal(raw, dst); err != nil {
		log.Fatalf("%s: %v", path, err)
	}
}

func account() string {
	var a struct {
		ID        string
		Protected *bool `json:"overdraft_protected"`
	}
	request("POST", "/accounts", 201, &a)
	if !uuid.MatchString(a.ID) || a.Protected == nil || *a.Protected {
		log.Fatal("expected a new unprotected demo account")
	}
	return a.ID
}

// The harness supplies one purchase at a time. Track the actual pending ID
// so later checks can distinguish completion from a replacement intent.
func pendingID() string {
	var overview struct {
		Pending int
		Recent  []struct {
			ID, Status string
			Lines      int
		}
	}
	request("GET", "/overview", 200, &overview)
	if overview.Pending == 1 {
		for _, tx := range overview.Recent {
			if tx.Status == "pending" && tx.Lines == 0 && uuid.MatchString(tx.ID) {
				return tx.ID
			}
		}
	}
	log.Fatal("expected one pending transaction with no entries")
	return ""
}

func posting(id, reverses, from, to string, cents int64) {
	var tx struct {
		ID, Status string
		Original   string `json:"reverses_transaction_id"`
		Entries    []struct {
			ID, Amount  int64
			Currency    string
			Transaction string `json:"transaction_id"`
			Account     string `json:"account_id"`
		}
	}
	request("GET", "/transactions/"+id, 200, &tx)
	if tx.ID != id || tx.Status != "committed" || tx.Original != reverses ||
		len(tx.Entries) != 2 || tx.Entries[0].ID == tx.Entries[1].ID {
		log.Fatalf("invalid transaction %s: %+v", id, tx)
	}
	// Order does not matter. Each account must occur exactly once.
	want := map[string]int64{from: -cents, to: cents}
	for _, line := range tx.Entries {
		amount, ok := want[line.Account]
		if !ok || line.Amount != amount || line.Currency != "USD" || line.ID <= 0 || line.Transaction != id {
			log.Fatalf("unexpected entry for %s: %+v", id, line)
		}
		delete(want, line.Account)
	}
}

func balance(account string, want int64) {
	var result struct {
		Account  string `json:"account_id"`
		Balances []struct {
			Currency string
			Amount   *int64
		}
	}
	request("GET", "/accounts/"+account+"/balance", 200, &result)
	if result.Account != account || len(result.Balances) != 1 || result.Balances[0].Currency != "USD" ||
		result.Balances[0].Amount == nil || *result.Balances[0].Amount != want {
		log.Fatalf("account %s expected %d USD cents, got %s", account, want, must(json.Marshal(result)))
	}
}

func main() {
	log.SetFlags(0)
	id := flag.String("id", "", "workflow ID")
	from := flag.String("from", "", "new debit account")
	to := flag.String("to", "", "new credit account")
	cents := flag.Int64("cents", 0, "payment in USD cents")
	status := flag.String("status", "", "paid or compensated")
	committed := flag.Int("committed", -1, "expected cumulative committed count")
	failed := flag.Int("failed", 0, "expected cumulative failed count")
	hold := flag.String("hold", "", "withhold a post or reverse response in the crash test")
	flag.Parse()
	if flag.NArg() == 1 && flag.Arg(0) == "gate" {
		log.Fatal(gate(*hold))
	}
	if flag.NArg() == 1 && flag.Arg(0) == "pending" {
		fmt.Println(pendingID())
		return
	}
	if flag.NArg() == 1 && flag.Arg(0) == "failed" && uuid.MatchString(*id) {
		var tx struct {
			ID, Status string
			Entries    []json.RawMessage
		}
		request("GET", "/transactions/"+*id, 200, &tx)
		if tx.ID != *id || tx.Status != "failed" || tx.Entries == nil || len(tx.Entries) != 0 {
			log.Fatal("abandoned intent must be failed with zero entries")
		}
		return
	}
	if flag.NArg() == 1 && flag.Arg(0) == "setup" {
		a, b := account(), account()
		if a == b {
			log.Fatal("duplicate account ID")
		}
		fmt.Println(a, b)
		return
	}
	if flag.NArg() != 1 || flag.Arg(0) != "verify" || *id == "" || *cents <= 0 ||
		!uuid.MatchString(*from) || !uuid.MatchString(*to) || *from == *to || *committed < 1 ||
		*failed < 0 || (*status != "paid" && *status != "compensated") {
		log.Fatal("usage: ledgercheck setup | ledgercheck -id ID -from UUID -to UUID -cents N -status paid|compensated -committed N [-failed N] verify")
	}
	conn := must(grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials())))
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	state := must(rpc.NewEngineClient(conn).Describe(ctx, &rpc.WorkflowID{WorkflowId: *id}))
	var receipt struct {
		Status      string
		Transaction string `json:"transaction_id"`
		Reversal    string `json:"reversal_id"`
	}
	if state.Status != "completed" || json.Unmarshal(state.Result, &receipt) != nil ||
		receipt.Status != *status || !uuid.MatchString(receipt.Transaction) {
		log.Fatalf("unexpected %s workflow outcome: %s", state.Status, state.Result)
	}
	posting(receipt.Transaction, "", *from, *to, *cents)
	net := *cents
	if *status == "compensated" {
		if !uuid.MatchString(receipt.Reversal) || receipt.Reversal == receipt.Transaction {
			log.Fatal("expected a distinct reversal ID")
		}
		posting(receipt.Reversal, receipt.Transaction, *to, *from, *cents)
		net = 0
	} else if receipt.Reversal != "" {
		log.Fatal("unexpected reversal for a paid order")
	}
	balance(*from, -net)
	balance(*to, net)

	// The transaction list is capped. Overview counts the entire ledger.
	type counts struct{ Total, Committed, Failed, Pending int }
	got := counts{-1, -1, -1, -1}
	request("GET", "/overview", 200, &got)
	want := counts{*committed + *failed, *committed, *failed, 0}
	if got != want {
		log.Fatalf("ledger counts %+v, want %+v", got, want)
	}
	var report struct {
		OK     bool
		Checks []struct {
			Name string
			OK   bool
		}
	}
	request("POST", "/admin/reconcile", 200, &report)
	if !report.OK || len(report.Checks) == 0 {
		log.Fatalf("ledger reconciliation failed: %+v", report)
	}
	for _, check := range report.Checks {
		if !check.OK {
			log.Fatalf("failed reconciliation check %s", check.Name)
		}
	}
	fmt.Printf("PASS: %s %s transaction=%s reversal=%q USD-cents=(%d,%d) committed=%d failed=%d pending=0 checks=%d\n",
		*id, *status, receipt.Transaction, receipt.Reversal, -net, net, got.Committed, got.Failed, len(report.Checks))
}
