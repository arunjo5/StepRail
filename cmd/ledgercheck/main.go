// Command ledgercheck verifies payments in the isolated demo. It reads the
// public APIs independently of the worker's ledger adapter and its decoders.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"time"

	"execengine/internal/ledgercheck"
	"execengine/internal/rpc"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	base = flag.String("url", "http://ledger:8080/api/v1", "LedgerCore API base URL")
	addr = flag.String("addr", "127.0.0.1:7233", "coordinator address")
)

func must[T any](value T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return value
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
	ctx := context.Background()
	c := ledgercheck.New(*base)
	if flag.NArg() == 1 {
		switch flag.Arg(0) {
		case "gate":
			log.Fatal(gate(*hold))
		case "pending":
			fmt.Println(must(c.PendingID(ctx)))
			return
		case "failed":
			if err := c.Failed(ctx, *id); err != nil {
				log.Fatal(err)
			}
			return
		case "setup":
			a, b, err := c.Setup(ctx)
			if err != nil {
				log.Fatal(err)
			}
			fmt.Println(a, b)
			return
		}
	}
	if flag.NArg() != 1 || flag.Arg(0) != "verify" || *id == "" || *cents <= 0 ||
		!ledgercheck.ValidID(*from) || !ledgercheck.ValidID(*to) || *from == *to || *committed < 1 ||
		*failed < 0 || (*status != "paid" && *status != "compensated") {
		log.Fatal("usage: ledgercheck setup | ledgercheck -id ID -from UUID -to UUID -cents N -status paid|compensated -committed N [-failed N] verify")
	}
	conn := must(grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials())))
	defer conn.Close()
	describeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	state := must(rpc.NewEngineClient(conn).Describe(describeCtx, &rpc.WorkflowID{WorkflowId: *id}))
	if state.Status != "completed" {
		log.Fatalf("unexpected %s workflow outcome: %s", state.Status, state.Result)
	}
	soldOut := *status == "compensated"
	if err := c.Verify(ctx, state.Result, *from, *to, *cents, soldOut); err != nil {
		log.Fatal(err)
	}
	checks := must(c.Audit(ctx, *committed, *failed))
	var receipt ledgercheck.Receipt
	if err := json.Unmarshal(state.Result, &receipt); err != nil {
		log.Fatal(err)
	}
	net := *cents
	if soldOut {
		net = 0
	}
	fmt.Printf("PASS: %s %s transaction=%s reversal=%q USD-cents=(%d,%d) committed=%d failed=%d pending=0 checks=%d\n",
		*id, *status, receipt.Transaction, receipt.Reversal, -net, net, *committed, *failed, checks)
}
