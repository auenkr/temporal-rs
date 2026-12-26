package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func bootstrapProof(c *restoreCluster, phase string) error {
	dir := os.Getenv("BOOTSTRAP_TRACE_DIR")
	if dir == "" {
		return nil
	}
	cmd := exec.Command("python3", "scripts/bootstrap-proof.py", dir, fmt.Sprint(c.frontend.Process.Pid), c.config, c.address, phase)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

// Record completed calls on the two public connections only. The discovery
// responder and the TLS gateways never count as Frontend listeners.
func bootstrapTrace(address string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		dir := os.Getenv("BOOTSTRAP_TRACE_DIR")
		if dir == "" || (!strings.HasPrefix(method, "/temporal.api.operatorservice.v1.OperatorService/") && !strings.HasPrefix(method, "/temporal.server.api.adminservice.v1.AdminService/")) {
			return invoke(ctx, method, req, reply, cc, opts...)
		}
		var p peer.Peer
		err := invoke(ctx, method, req, reply, cc, append(opts, grpc.Peer(&p))...)
		if p.Addr == nil || p.Addr.String() != address {
			return fmt.Errorf("unexpected bootstrap peer %v for %s", p.Addr, method)
		}
		file, openErr := os.OpenFile(filepath.Join(dir, strings.TrimPrefix(address, "127.0.0.1:"), "calls.tsv"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if openErr != nil {
			return openErr
		}
		_, writeErr := fmt.Fprintf(file, "frontend_bootstrap\t%s\t%s\n", method, status.Code(err))
		if closeErr := file.Close(); closeErr != nil {
			return closeErr
		}
		if writeErr != nil {
			return writeErr
		}
		return err
	}
}
