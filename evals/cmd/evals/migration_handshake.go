package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var handshakeRounds = []string{"resume", "expire", "cancel"}

// Accept TCP but defer dialing the real database. No SQL protocol bytes are
// read or forwarded before restoration. Established sessions remain usable.
func sqlHandshakeListener(ctx context.Context, dir string) (net.Listener, error) {
	port := "5432"
	if os.Getenv("MIGRATION_MYSQL") == "true" {
		port = "33306"
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("MIGRATION_SQL_POOL") != "true" ||
		os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != port ||
		os.Getenv("DBNAME") != "temporal_business_ids" || os.Getenv("VISIBILITY_DBNAME") != "temporal_visibility_business_ids" {
		return nil, fmt.Errorf("expected disposable Actions SQL service")
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go relaySQLHandshake(ctx, conn, dir, port)
		}
	}()
	return listener, nil
}

func relaySQLHandshake(ctx context.Context, conn net.Conn, dir, port string) {
	defer conn.Close()
	for _, impl := range []string{cluster.Go, cluster.Rust} {
		for _, round := range handshakeRounds {
			base := filepath.Join(dir, "pool-"+impl, round)
			if _, err := os.Stat(base + ".stall"); err != nil {
				continue
			}
			if _, err := os.Stat(base + ".restore"); err == nil {
				continue
			}
			if err := os.WriteFile(base+".accepted", nil, 0600); err != nil {
				return
			}
			tick := time.NewTicker(5 * time.Millisecond)
			for {
				if _, err := os.Stat(base + ".restore"); err == nil {
					break
				}
				select {
				case <-ctx.Done():
					tick.Stop()
					return
				case <-tick.C:
				}
			}
			tick.Stop()
		}
	}
	upstream, err := (&net.Dialer{}).DialContext(ctx, "tcp4", "127.0.0.1:"+port)
	if err != nil {
		return
	}
	defer upstream.Close()
	go func() {
		_, _ = io.Copy(upstream, conn)
		upstream.Close()
	}()
	_, _ = io.Copy(conn, upstream)
}

// The pool controller first holds every slot. Once the branch is waiting it
// retires those sockets, forcing a fresh dial through the paused listener.
func handshakeStart(ctx context.Context, impl, round string, client wf.WorkflowServiceClient, o *sqlStartObservation, signal, wait func(string) error) error {
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	defer signal(".restore")
	budget := 5 * time.Second
	if round == "expire" {
		budget = 800 * time.Millisecond
	}
	result := make(chan error, 1)
	go func() { result <- o.attempt(call, client, impl, round, budget) }()
	if err := wait(".waiting"); err != nil {
		return err
	}
	if err := signal(".stall"); err != nil {
		return err
	}
	if err := signal(".release"); err != nil {
		return err
	}
	for _, marker := range []string{".done", ".accepted"} {
		if err := wait(marker); err != nil {
			return err
		}
	}
	select {
	case err := <-result:
		return fmt.Errorf("%s returned before handshake stall was witnessed: %v", round, err)
	default:
	}
	if round == "cancel" {
		cancel()
		if err := <-result; status.Code(err) != codes.Canceled {
			return fmt.Errorf("expected canceled RPC: %v", err)
		}
	} else if round == "expire" {
		if err := <-result; status.Code(err) != codes.DeadlineExceeded {
			return fmt.Errorf("expected expired RPC: %v", err)
		}
	}
	if err := signal(".restore"); err != nil {
		return err
	}
	if round == "resume" {
		if err := <-result; err != nil {
			return err
		}
	} else if err := o.attempt(ctx, client, impl, round+"-retry", 5*time.Second); err != nil {
		return err
	}
	fmt.Printf("SQL handshake restored impl=%s round=%s accepted=true retired=4\n", impl, round)
	return nil
}
