package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"syscall"
	"time"

	"execengine/examples/payment"
	"execengine/internal/coordinator"
	"execengine/internal/history"
	"execengine/internal/ledger"
	"execengine/internal/rpc"
	"execengine/internal/worker"
	"execengine/internal/workflow"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type role struct {
	Lease   time.Duration
	Schema  string
	Address string // Workers dial this address. Coordinators inherit a listener.
	Target  *cut
}

func child(ctx context.Context) error {
	slog.SetLogLoggerLevel(slog.LevelError)
	var r role
	if err := json.NewDecoder(os.Stdin).Decode(&r); err != nil {
		return err
	}
	if r.Address != "" {
		conn, err := dial(r.Address)
		if err != nil {
			return err
		}
		defer conn.Close()
		client, err := ledger.New(os.Getenv("LEDGER_URL"))
		if err != nil {
			return err
		}
		id := "worker"
		handlers := payment.Handlers(client)
		if r.Target != nil {
			id = "victim"
			for name, fn := range handlers {
				handlers[name] = r.Target.wrap(fn)
			}
		}
		return worker.Run(ctx, rpc.NewEngineClient(conn), id, handlers)
	}

	// The supervisor binds once and passes the same socket across restarts.
	file := os.NewFile(3, "listener")
	listener, err := net.FileListener(file)
	file.Close()
	if err != nil {
		return err
	}
	defer listener.Close()
	pool, err := openPool(ctx, r.Schema, r.Target)
	if err != nil {
		return err
	}
	defer pool.Close()
	var registry workflow.Registry
	if err := workflow.Register(&registry, "purchase", 1, payment.Saga); err != nil {
		return err
	}
	engine := coordinator.New(history.New(pool), &registry, r.Lease)
	server := grpc.NewServer()
	rpc.RegisterEngineServer(server, engine)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 2)
	go func() { done <- engine.Run(runCtx) }()
	go func() { done <- server.Serve(listener) }()
	err = <-done
	cancel()
	server.Stop()
	<-done
	return err
}

func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func openPool(ctx context.Context, schema string, target *cut) (*pgxpool.Pool, error) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return nil, fmt.Errorf("DATABASE_URL required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 1
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	if target != nil {
		cfg.ConnConfig.Tracer = &barrier{cut: *target}
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

type process struct {
	cmd  *exec.Cmd
	ctx  context.Context
	out  io.ReadCloser
	done chan error
}

func spawn(ctx context.Context, r role, listener *os.File) (*process, error) {
	config, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, os.Args[0], "child")
	cmd.Env = append(os.Environ(), "GOMAXPROCS=2")
	cmd.Stdin = bytes.NewReader(config)
	cmd.Stderr = os.Stderr
	if listener != nil {
		cmd.ExtraFiles = []*os.File{listener}
	}
	// Own the reader so Wait can reap an early exit without closing it
	// underneath the supervisor's marker decoder.
	out, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer w.Close()
	cmd.Stdout = w
	if err := cmd.Start(); err != nil {
		out.Close()
		return nil, err
	}
	p := &process{cmd: cmd, ctx: ctx, out: out, done: make(chan error, 1)}
	go func() {
		p.done <- cmd.Wait()
		close(p.done)
	}()
	return p, nil
}

func (p *process) stop(signal syscall.Signal) error {
	if p == nil {
		return nil
	}
	defer p.out.Close()
	select {
	case err, ok := <-p.done:
		if !ok {
			return fmt.Errorf("child already stopped")
		}
		return fmt.Errorf("child exited before %s: %v", signal, err)
	default:
	}
	sent := p.cmd.Process.Signal(signal)
	err := <-p.done
	if sent != nil {
		return fmt.Errorf("sending %s: %w (child exit: %v)", signal, sent, err)
	}
	// A deadline can also trigger SIGKILL via CommandContext. Never count it.
	if p.ctx.Err() != nil {
		return p.ctx.Err()
	}
	exit, ok := err.(*exec.ExitError)
	if !ok || exit.Sys().(syscall.WaitStatus).Signal() != signal {
		return fmt.Errorf("expected child exit by %s, got %v", signal, err)
	}
	return nil
}
