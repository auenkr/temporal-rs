package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

// Keep one streaming RPC outstanding while both invalid generations and the
// final valid generation are observed on independent handshakes.
func watchRotation(ctx context.Context, conn *grpc.ClientConn, impl string) (func() error, context.CancelFunc, error) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	stream, err := health.NewHealthClient(conn).Watch(ctx, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.WorkflowService"})
	if err != nil {
		cancel()
		return nil, nil, err
	}
	first, err := stream.Recv()
	if err != nil || first.GetStatus() != health.HealthCheckResponse_SERVING {
		cancel()
		return nil, nil, fmt.Errorf("%s initial health watch %v: %v", impl, first, err)
	}
	ended := make(chan error, 1)
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				ended <- err
				return
			}
			if msg.GetStatus() != health.HealthCheckResponse_SERVING {
				ended <- fmt.Errorf("health changed to %v", msg)
				return
			}
		}
	}()
	start := time.Now()
	return func() error {
		select {
		case err := <-ended:
			return fmt.Errorf("%s health watch ended early: %w", impl, err)
		default:
		}
		cancel()
		if err := <-ended; status.Code(err) != codes.Canceled {
			return fmt.Errorf("%s unexpected watch termination: %v", impl, err)
		}
		fmt.Printf("%s Health/Watch SERVING for %s through rotation until explicit cancellation\n", impl, time.Since(start))
		return nil
	}, cancel, nil
}

func stageListener(ctx context.Context, impl, dir string, initial, replacement *tls.Config, id *string) error {
	base := filepath.Dir(dir)
	stage, err := os.MkdirTemp(base, "incomplete-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	for _, name := range []string{"server.pem", "ca.pem"} {
		if err := os.Symlink(filepath.Join(base, "replacement", name), filepath.Join(stage, name)); err != nil {
			return err
		}
	}
	oldKey, err := os.ReadFile(filepath.Join(dir, "server.key"))
	if err != nil {
		return err
	}
	log := filepath.Join(os.Getenv("RESULTS"), "namespace-logs", "native-https-"+impl+".log")
	for i, key := range [][]byte{oldKey, oldKey[:len(oldKey)/2]} {
		if err := os.WriteFile(filepath.Join(stage, "server.key"), key, 0600); err != nil {
			return err
		}
		if i == 0 {
			if err := publishTLS(dir, filepath.Base(stage)); err != nil {
				return err
			}
		}
		label := impl + " " + []string{"mismatched key", "truncated key"}[i]
		// Start after publication and require two failures so an in-flight
		// refresh from the preceding generation cannot satisfy the check.
		before, err := os.Stat(log)
		if err != nil {
			return err
		}
		wait, cancel := context.WithTimeout(ctx, 15*time.Second)
		err = awaitRestore(wait, label+" reload rejected twice", func(context.Context) error {
			data, err := os.ReadFile(log)
			if err != nil {
				return err
			}
			if int64(len(data)) < before.Size() || bytes.Count(data[before.Size():], []byte("failed to load certificates")) < 2 {
				return fmt.Errorf("waiting for reload errors")
			}
			return nil
		})
		cancel()
		if err != nil {
			return err
		}
		if err := freshListener(ctx, initial, dir, label, id); err != nil {
			return err
		}
		if err := rejectClient(ctx, initial, &replacement.Certificates[0], "h2", publicGRPC, "tls: unknown certificate authority"); err != nil {
			return err
		}
	}
	return publishTLS(dir, "replacement")
}
