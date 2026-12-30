// Package ledgercheck verifies the payment demo through LedgerCore's public
// HTTP API. It deliberately shares no decoders with the workflow or worker.
package ledgercheck

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
)

var uuid = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func ValidID(id string) bool { return uuid.MatchString(id) }

type Client struct {
	base string
	http *http.Client
}

// New accepts a base URL including /api/v1. Trials can share a client.
func New(baseURL string) *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = transport.MaxIdleConns
	return &Client{base: strings.TrimRight(baseURL, "/"), http: &http.Client{
		Transport:     transport,
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (c *Client) request(ctx context.Context, method, path string, want int, dst any) error {
	var body io.Reader
	if method == http.MethodPost {
		body = strings.NewReader("{}")
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != want {
		return fmt.Errorf("%s %s returned %s, want %d", method, path, res.Status, want)
	}
	const limit = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if len(raw) > limit {
		return fmt.Errorf("%s: oversized response", path)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

// Setup allocates two fresh accounts so their entire history belongs to one trial.
func (c *Client) Setup(ctx context.Context) (from, to string, err error) {
	var ids [2]string
	for i := range ids {
		var a struct {
			ID        string
			Protected *bool `json:"overdraft_protected"`
		}
		if err := c.request(ctx, "POST", "/accounts", 201, &a); err != nil {
			return "", "", err
		}
		if !ValidID(a.ID) || a.Protected == nil || *a.Protected {
			return "", "", errors.New("expected a new unprotected demo account")
		}
		ids[i] = a.ID
	}
	if ids[0] == ids[1] {
		return "", "", errors.New("duplicate account ID")
	}
	return ids[0], ids[1], nil
}

type Receipt struct {
	Status      string
	Transaction string `json:"transaction_id"`
	Reversal    string `json:"reversal_id"`
}

type entry struct {
	ID, Amount  int64
	Currency    string
	Transaction string `json:"transaction_id"`
	Account     string `json:"account_id"`
}

// Verify checks a terminal receipt against both transaction and account views.
// Other trials may write to the ledger concurrently on their own accounts.
func (c *Client) Verify(ctx context.Context, raw []byte, from, to string, cents int64, soldOut bool) error {
	if !ValidID(from) || !ValidID(to) || from == to || cents <= 0 {
		return errors.New("expected distinct accounts and positive cents")
	}
	var receipt Receipt
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return fmt.Errorf("decode receipt: %w", err)
	}
	if !ValidID(receipt.Transaction) {
		return fmt.Errorf("invalid transaction ID %q", receipt.Transaction)
	}
	if soldOut {
		if receipt.Status != "compensated" || !ValidID(receipt.Reversal) || receipt.Reversal == receipt.Transaction {
			return fmt.Errorf("expected compensation with a distinct reversal: %+v", receipt)
		}
	} else if receipt.Status != "paid" || receipt.Reversal != "" {
		return fmt.Errorf("expected payment without reversal: %+v", receipt)
	}

	remaining := make(map[int64]entry)
	if err := c.posting(ctx, receipt.Transaction, "", from, to, cents, remaining); err != nil {
		return err
	}
	net := cents
	if soldOut {
		if err := c.posting(ctx, receipt.Reversal, receipt.Transaction, to, from, cents, remaining); err != nil {
			return err
		}
		net = 0
	}
	if err := c.account(ctx, from, -net, remaining); err != nil {
		return err
	}
	if err := c.account(ctx, to, net, remaining); err != nil {
		return err
	}
	if len(remaining) != 0 {
		return fmt.Errorf("entries missing from account histories: %+v", remaining)
	}
	return nil
}

func (c *Client) posting(ctx context.Context, id, reverses, from, to string, cents int64, remaining map[int64]entry) error {
	var tx struct {
		ID, Status string
		Original   string `json:"reverses_transaction_id"`
		Entries    []entry
	}
	if err := c.request(ctx, "GET", "/transactions/"+id, 200, &tx); err != nil {
		return err
	}
	if tx.ID != id || tx.Status != "committed" || tx.Original != reverses || len(tx.Entries) != 2 {
		return fmt.Errorf("invalid transaction %s: %+v", id, tx)
	}
	want := map[string]int64{from: -cents, to: cents}
	for _, line := range tx.Entries {
		amount, ok := want[line.Account]
		_, duplicate := remaining[line.ID]
		if !ok || duplicate || line.Amount != amount || line.Currency != "USD" || line.ID <= 0 || line.Transaction != id {
			return fmt.Errorf("unexpected entry for %s: %+v", id, line)
		}
		delete(want, line.Account)
		remaining[line.ID] = line
	}
	return nil
}

func (c *Client) account(ctx context.Context, id string, want int64, remaining map[int64]entry) error {
	var result struct {
		Account  string `json:"account_id"`
		Balances []struct {
			Currency string
			Amount   *int64
		}
	}
	path := "/accounts/" + id
	if err := c.request(ctx, "GET", path+"/balance", 200, &result); err != nil {
		return err
	}
	if result.Account != id || len(result.Balances) != 1 || result.Balances[0].Currency != "USD" ||
		result.Balances[0].Amount == nil || *result.Balances[0].Amount != want {
		got, _ := json.Marshal(result)
		return fmt.Errorf("account %s expected %d USD cents, got %s", id, want, got)
	}

	lines, err := c.entries(ctx, id)
	if err != nil {
		return err
	}
	for _, line := range lines {
		expected, ok := remaining[line.ID]
		if !ok || expected != line {
			return fmt.Errorf("unexpected history entry for %s: %+v", id, line)
		}
		delete(remaining, line.ID)
	}
	return nil
}

// At most two entries are legal. Asking for one more catches extra
// transfers even when they cancel out in the balance.
func (c *Client) entries(ctx context.Context, id string) ([]entry, error) {
	var history struct {
		Account string  `json:"account_id"`
		Entries []entry `json:"entries"`
	}
	if err := c.request(ctx, "GET", "/accounts/"+id+"/entries?limit=3", 200, &history); err != nil {
		return nil, err
	}
	if history.Account != id || history.Entries == nil {
		return nil, fmt.Errorf("invalid account history for %s", id)
	}
	for _, line := range history.Entries {
		if line.Account != id {
			return nil, fmt.Errorf("entry for a different account: %+v", line)
		}
	}
	return history.Entries, nil
}

// Observe reads the debit account before recovery. A committed effect
// can already be visible here even if no receipt reached StepRail.
func (c *Client) Observe(ctx context.Context, from string, cents int64) (post, reversal string, err error) {
	lines, err := c.entries(ctx, from)
	if err != nil {
		return "", "", err
	}
	for _, e := range lines {
		if e.Currency != "USD" || !ValidID(e.Transaction) {
			return "", "", fmt.Errorf("invalid entry: %+v", e)
		}
		switch {
		case e.Amount == -cents && post == "":
			post = e.Transaction
		case e.Amount == cents && reversal == "":
			reversal = e.Transaction
		default:
			return "", "", fmt.Errorf("unexpected history entry for %s: %+v", from, e)
		}
	}
	return post, reversal, nil
}

// Audit compares the entire isolated ledger to the expected totals once all
// trials have stopped writing. The transaction list is capped.
func (c *Client) Audit(ctx context.Context, committed, failed int) (checks int, err error) {
	type counts struct{ Total, Committed, Failed, Pending int }
	got := counts{-1, -1, -1, -1}
	if err := c.request(ctx, "GET", "/overview", 200, &got); err != nil {
		return 0, err
	}
	want := counts{committed + failed, committed, failed, 0}
	if committed < 0 || failed < 0 || got != want {
		return 0, fmt.Errorf("ledger counts %+v, want %+v", got, want)
	}
	var report struct {
		OK     bool
		Checks []struct {
			Name string
			OK   bool
		}
	}
	if err := c.request(ctx, "POST", "/admin/reconcile", 200, &report); err != nil {
		return 0, err
	}
	if !report.OK || len(report.Checks) == 0 {
		return 0, fmt.Errorf("ledger reconciliation failed: %+v", report)
	}
	for _, check := range report.Checks {
		if !check.OK {
			return 0, fmt.Errorf("failed reconciliation check %s", check.Name)
		}
	}
	return len(report.Checks), nil
}

// PendingID is for the single-purchase crash test. Track the original intent
// so recovery can distinguish completion from a replacement transaction.
func (c *Client) PendingID(ctx context.Context) (string, error) {
	var overview struct {
		Pending int
		Recent  []struct {
			ID, Status string
			Lines      *int
		}
	}
	if err := c.request(ctx, "GET", "/overview", 200, &overview); err != nil {
		return "", err
	}
	if overview.Pending == 1 {
		for _, tx := range overview.Recent {
			if tx.Status == "pending" && tx.Lines != nil && *tx.Lines == 0 && ValidID(tx.ID) {
				return tx.ID, nil
			}
		}
	}
	return "", errors.New("expected one pending transaction with no entries")
}

func (c *Client) Failed(ctx context.Context, id string) error {
	if !ValidID(id) {
		return errors.New("invalid failed transaction ID")
	}
	var tx struct {
		ID, Status string
		Entries    []json.RawMessage
	}
	if err := c.request(ctx, "GET", "/transactions/"+id, 200, &tx); err != nil {
		return err
	}
	if tx.ID != id || tx.Status != "failed" || tx.Entries == nil || len(tx.Entries) != 0 {
		return errors.New("abandoned intent must be failed with zero entries")
	}
	return nil
}
