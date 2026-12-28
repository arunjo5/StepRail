package payment

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"execengine/internal/ledger"
	"execengine/internal/worker"
)

// An old schedule can reach a new worker without another replay first.
// Refuse an incompatible encoder or route before issuing any HTTP request.
func TestWorkerChecksDurableCommand(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("incompatible schedule reached the ledger")
	}))
	defer server.Close()
	client, err := ledger.New(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	handlers := Handlers(client)
	req := ledger.Request{Transfer: ledger.Transfer{From: buyer, To: shop, Cents: 2500}}
	for _, tc := range []struct {
		name string
		cmd  submission
	}{
		{"ledger.post", submission{Request: req, Body: []byte(postBody + " ")}},
		{"ledger.reverse", submission{Request: req, Body: []byte(postBody)}},
		{"ledger.post", submission{Request: ledger.Request{Transfer: req.Transfer, Original: txID}}},
	} {
		task := worker.Task{WorkflowID: "order", ScheduledSeq: 2, Name: tc.name, Input: encoded(tc.cmd)}
		data, err := handlers[tc.name](t.Context(), task)
		var result ledger.Result
		if err != nil || json.Unmarshal(data, &result) != nil ||
			result.State != ledger.Conflict || result.Code != "incompatible_command" {
			t.Fatalf("%s: expected a command conflict, got %s, %v", tc.name, data, err)
		}
	}
}
