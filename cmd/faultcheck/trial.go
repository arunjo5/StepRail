package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"reflect"
	"syscall"
	"time"

	"execengine/examples/payment"
	"execengine/internal/history"
	"execengine/internal/ledger"
	"execengine/internal/ledgercheck"
	"execengine/internal/rpc"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

type trial struct {
	cut
	SoldOut bool
	Cents   int64
	Delay   time.Duration
}

func (t trial) length() int {
	if t.SoldOut {
		return 8
	}
	return 6
}

type lane struct {
	schema string
	db     *pgxpool.Pool // independent observer, never used by the coordinator
	ledger *ledgercheck.Client
}

// One listener survives coordinator death. The same worker reconnects to
// the same address. For a worker kill, the coordinator never goes down.
func (l lane) run(ctx context.Context, t trial) (o observation, err error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	from, to, err := l.ledger.Setup(ctx)
	if err != nil {
		return o, err
	}
	input, err := json.Marshal(payment.Order{Transfer: ledger.Transfer{From: from, To: to, Cents: t.Cents}, SoldOut: t.SoldOut})
	if err != nil {
		return o, err
	}
	socket, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return o, err
	}
	addr := socket.Addr().String()
	listener, err := socket.File()
	socket.Close()
	if err != nil {
		return o, err
	}
	defer listener.Close()
	coord, work := role{Schema: l.schema}, role{Address: addr}
	if t.worker() {
		work.Target = &t.cut
	} else {
		coord.Target = &t.cut
	}
	server, err := spawn(ctx, coord, listener)
	if err != nil {
		return o, err
	}
	var worker *process
	defer func() {
		err = errors.Join(err, worker.stop(syscall.SIGTERM), server.stop(syscall.SIGTERM), ctx.Err())
	}()
	worker, err = spawn(ctx, work, nil)
	if err != nil {
		return o, err
	}
	conn, err := dial(addr)
	if err != nil {
		return o, err
	}
	defer conn.Close()
	client := rpc.NewEngineClient(conn)
	req := &rpc.StartRequest{WorkflowId: t.ID, Name: "purchase", Version: 1, Input: input}
	// Start itself can be the blocked RPC. Never interpret a transport
	// error as evidence that its INSERT was or wasn't durable.
	start := make(chan error, 1)
	go func() {
		_, e := client.Start(ctx, req)
		start <- e
	}()
	if t.Seq != 1 {
		if err := <-start; err != nil {
			return o, fmt.Errorf("start: %w", err)
		}
	}

	victim := server
	if t.worker() {
		victim = worker
	}
	m, err := l.kill(ctx, victim, t)
	if err != nil {
		return o, err
	}
	if t.worker() {
		worker = nil
	} else {
		server = nil
	}
	if t.Seq == 1 {
		<-start
	}
	snapshot, err := l.snapshot(ctx, t, input)
	if err != nil {
		return o, fmt.Errorf("at kill: %w", err)
	}
	o.prefix = len(snapshot.Events)
	o.post, o.reversal, err = l.ledger.Observe(ctx, from, t.Cents)
	if err != nil {
		return o, err
	}
	if err := o.check(t); err != nil {
		return o, err
	}
	if t.worker() {
		worker, err = spawn(ctx, role{Address: addr}, nil)
	} else {
		server, err = spawn(ctx, role{Schema: l.schema}, listener)
		// The old transport may still have a queued EOF from SIGKILL.
		// Observe the replacement exclusively over a fresh connection.
		if err == nil {
			replacement, dialErr := dial(addr)
			if dialErr != nil {
				return o, dialErr
			}
			defer replacement.Close()
			client = rpc.NewEngineClient(replacement)
		}
	}
	if err != nil {
		return o, err
	}
	// Only an absent Start needs client resubmission. All other recovery
	// depends exclusively on the durable task projection and history.
	if o.prefix == 0 {
		if _, err := client.Start(ctx, req, grpc.WaitForReady(true)); err != nil {
			return o, fmt.Errorf("resubmit: %w", err)
		}
	}
	result, err := await(ctx, client, t)
	if err != nil {
		return o, err
	}
	h, err := history.New(l.db).Load(ctx, t.ID)
	if err != nil {
		return o, err
	}
	if err := checkHistory(h, input, t.length()); err != nil {
		return o, fmt.Errorf("recovered history: %w", err)
	}
	if o.prefix > 0 && !reflect.DeepEqual(snapshot.Events, h.Events[:o.prefix]) {
		return o, errors.New("recovery changed the durable prefix")
	}
	if err := l.checkTask(ctx, h, false, false); err != nil {
		return o, err
	}
	if err := m.checkResult(h); err != nil {
		return o, err
	}
	if !bytes.Equal(result, h.Events[len(h.Events)-1].Payload) {
		return o, errors.New("Describe receipt differs from terminal event")
	}
	var receipt ledgercheck.Receipt
	if err := json.Unmarshal(result, &receipt); err != nil {
		return o, err
	}
	if (o.post != "" && o.post != receipt.Transaction) || (o.reversal != "" && o.reversal != receipt.Reversal) {
		return o, fmt.Errorf("ledger IDs changed after restart: %+v -> %+v", o, receipt)
	}
	return o, l.ledger.Verify(ctx, result, from, to, t.Cents, t.SoldOut)
}

func await(ctx context.Context, client rpc.EngineClient, t trial) ([]byte, error) {
	for {
		reply, err := client.Describe(ctx, &rpc.WorkflowID{WorkflowId: t.ID}, grpc.WaitForReady(true))
		if err != nil {
			return nil, fmt.Errorf("describe after kill: %w", err)
		}
		switch history.Status(reply.Status) {
		case history.Completed:
			if reply.Seq != int64(t.length()) {
				return nil, fmt.Errorf("completed with %d events, want %d", reply.Seq, t.length())
			}
			return reply.Result, nil
		case history.Failed:
			return nil, fmt.Errorf("workflow failed: %s", reply.Result)
		}
		time.Sleep(15 * time.Millisecond)
	}
}
