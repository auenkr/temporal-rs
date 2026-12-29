package cluster

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// NexusHTTPS replaces only the public Frontend for the callback window.
// The embedded profile covers both the HTTP listener and public gRPC.
func (c *Cluster) NexusHTTPS(ctx context.Context) (string, error) {
	dir := os.Getenv("RUNNER_TEMP")
	db := os.Getenv("DBNAME")
	scenario := os.Getenv("EVALS_SCENARIO")
	if os.Getenv("GITHUB_ACTIONS") != "true" || (scenario != "nexus_inbound" && scenario != "nexus_tls_successor") ||
		os.Getenv("SQL_HOST") != "127.0.0.1" || !filepath.IsAbs(dir) ||
		(db != "temporal_baseline" && db != "temporal_rust_history") {
		return "", fmt.Errorf("requires disposable Actions Nexus databases")
	}
	dir = filepath.Join(dir, "nexus-history-tls")
	creds, err := credentials.NewClientTLSFromFile(filepath.Join(dir, "local.pem"), "127.0.0.1")
	if err != nil {
		return "", err
	}
	if err := c.StopService("frontend"); err != nil {
		return "", err
	}
	previous := c.cfg.Env
	c.cfg.Env = append(append([]string{}, previous...), "TEMPORAL_TLS_FRONTEND_CERT="+dir+"/frontend.pem", "TEMPORAL_TLS_FRONTEND_KEY="+dir+"/frontend.key")
	err = c.launch("frontend")
	c.cfg.Env = previous
	if err != nil {
		return "", err
	}
	return dir, c.waitFor(ctx, func(ctx context.Context) error {
		conn, err := grpc.NewClient(FrontendAddress, grpc.WithTransportCredentials(creds))
		if err != nil {
			return err
		}
		defer conn.Close()
		resp, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{Service: health["frontend"].name})
		if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			return fmt.Errorf("TLS Frontend health %v: %v", resp.GetStatus(), err)
		}
		return nil
	})
}
