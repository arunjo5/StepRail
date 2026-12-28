// Package ledger is the HTTP boundary between StepRail and LedgerCore.
// It makes one observation per attempt. Only workflow replay can decide
// whether a failed generation should be replaced.
package ledger

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

type Transfer struct {
	From  string `json:"from"`
	To    string `json:"to"`
	Cents int64  `json:"cents"`
}

var uuid = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func (t Transfer) Validate() error {
	if !uuid.MatchString(t.From) || !uuid.MatchString(t.To) || t.From == t.To {
		return errors.New("expected two distinct lowercase account UUIDs")
	}
	if t.Cents < 1 || t.Cents > 1_000_000_000_000_000 {
		return errors.New("amount in cents must be between 1 and 1000000000000000")
	}
	return nil
}

type Request struct {
	Transfer
	Original   string `json:"original,omitempty"` // Nonempty for a reversal.
	Generation uint64 `json:"generation"`
}

const (
	Committed = "committed"
	Unknown   = "unknown"  // The effect could already exist.
	Failed    = "failed"   // LedgerCore confirmed the key is permanently failed.
	Rejected  = "rejected" // Definitive request rejection.
	Conflict  = "conflict"
)

type Result struct {
	State string `json:"state"`
	ID    string `json:"id,omitempty"`
	Code  string `json:"code,omitempty"`
}

type Client struct {
	base string
	http *http.Client
}

func New(baseURL string) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("invalid LedgerCore API base URL")
	}
	return &Client{
		base: strings.TrimRight(baseURL, "/"),
		http: &http.Client{
			Timeout:       6 * time.Second, // LedgerCore waits up to three seconds on pending duplicates.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

type line struct {
	AccountID string `json:"account_id"`
	Currency  string `json:"currency"`
	Amount    int64  `json:"amount"`
}

func (r Request) lines() [2]line {
	amount := r.Cents
	if r.Original != "" {
		amount = -amount
	}
	return [2]line{{r.From, "USD", -amount}, {r.To, "USD", amount}}
}

// Body is the exact byte sequence hashed by LedgerCore for a posting.
// Reversals have no body. Their hash comes from the original transaction ID.
func (r Request) Body() []byte {
	if r.Original != "" {
		return nil
	}
	data, _ := json.Marshal(struct {
		Description string  `json:"description"`
		Entries     [2]line `json:"entries"`
	}{"StepRail payment", r.lines()})
	return data
}

// Submit uses a separate key per operation. Amount, account IDs and original
// transaction ID deliberately stay out of the key so a changed request for
// the same effect triggers LedgerCore's conflict check.
func (c *Client) Submit(ctx context.Context, workflowID string, req Request) Result {
	if strings.TrimSpace(workflowID) == "" || req.Transfer.Validate() != nil ||
		(req.Original != "" && !uuid.MatchString(req.Original)) {
		return Result{State: Rejected, Code: "invalid_request"}
	}

	op, path := "post", "/transactions"
	if req.Original != "" {
		op, path = "reverse", path+"/"+req.Original+"/reverse"
	}
	// A rewindable POST with Idempotency-Key opts into implicit net/http
	// retries on reused connections. Pass a one-shot reader even when empty.
	body := req.Body()
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, io.NopCloser(bytes.NewReader(body)))
	if err != nil {
		return Result{State: Rejected, Code: "invalid_request"}
	}
	r.ContentLength = int64(len(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", fmt.Sprintf("steprail:v1:%x:%s:%d", sha256.Sum256([]byte(workflowID)), op, req.Generation))
	resp, err := c.http.Do(r)
	if err != nil {
		return Result{State: Unknown, Code: "transport"}
	}
	defer resp.Body.Close()
	const maxBytes = 64 << 10
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil || len(data) > maxBytes {
		return Result{State: Unknown, Code: "invalid_response"}
	}
	if resp.StatusCode != http.StatusCreated {
		return classify(resp.StatusCode, data)
	}
	var tx transaction
	if json.Unmarshal(data, &tx) != nil || !tx.matches(req.Original, req.lines()) {
		return Result{State: Unknown, Code: "invalid_receipt"}
	}
	slog.Info("ledger committed", "workflow", workflowID, "operation", op, "generation", req.Generation,
		"transaction", tx.ID, "replayed", resp.Header.Get("Idempotent-Replayed") == "true")
	return Result{State: Committed, ID: tx.ID}
}

type transaction struct {
	ID          string     `json:"id"`
	Status      string     `json:"status"`
	Original    string     `json:"reverses_transaction_id"`
	CommittedAt *time.Time `json:"committed_at"`
	Entries     []struct {
		line
		ID            int64  `json:"id"`
		TransactionID string `json:"transaction_id"`
	} `json:"entries"`
}

func (tx transaction) matches(original string, want [2]line) bool {
	if !uuid.MatchString(tx.ID) || tx.Status != Committed || tx.CommittedAt == nil || tx.CommittedAt.IsZero() ||
		tx.Original != original || tx.ID == original || len(tx.Entries) != 2 {
		return false
	}
	a, b := tx.Entries[0], tx.Entries[1]
	if a.TransactionID != tx.ID || b.TransactionID != tx.ID || a.ID <= 0 || b.ID <= 0 || a.ID == b.ID {
		return false
	}
	return (a.line == want[0] && b.line == want[1]) || (a.line == want[1] && b.line == want[0])
}

// encoding/json normally lets the last copy of a field win. Two conflicting
// codes must never authorize moving on to another idempotency key.
type errorCode struct{ value string }

func (c *errorCode) UnmarshalJSON(raw []byte) error {
	if c.value != "" || json.Unmarshal(raw, &c.value) != nil || c.value == "" {
		return errors.New("ambiguous ledger error code")
	}
	return nil
}

// Only a documented status/code pair establishes a definitive outcome.
// Do not copy arbitrary server text into deterministic history.
func classify(status int, body []byte) Result {
	var reply struct {
		Code errorCode `json:"code"`
	}
	unknown := Result{State: Unknown, Code: "unexpected_response"}
	if json.Unmarshal(body, &reply) != nil {
		return unknown
	}
	code := reply.Code.value
	switch status {
	case http.StatusConflict:
		switch code {
		case "prior_attempt_failed":
			return Result{State: Failed, Code: code}
		case "in_progress":
			return Result{State: Unknown, Code: code}
		case "idempotency_conflict", "not_committed":
			return Result{State: Conflict, Code: code}
		}
	case http.StatusBadRequest:
		switch code {
		case "overdraft", "unknown_account", "invalid_body", "invalid_id", "invalid_transaction", "not_balanced", "missing_idempotency_key":
			return Result{State: Rejected, Code: code}
		}
	}
	return unknown
}
