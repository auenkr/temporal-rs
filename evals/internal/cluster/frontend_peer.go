package cluster

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
)

const FrontendPeer = "127.0.0.1:7333"

func (c *Cluster) StartFrontendPeer(ctx context.Context) (*Cluster, error) {
	scenario := os.Getenv("EVALS_SCENARIO")
	if os.Getenv("GITHUB_ACTIONS") != "true" || (scenario != "frontend_quota" && scenario != "frontend_rejoin") || os.Getenv("FRONTEND_TRACE_DIR") == "" {
		return nil, fmt.Errorf("frontend quota requires disposable Actions trace")
	}
	cfg := c.cfg
	impl := c.cfg.Impl["frontend"]
	if scenario == "frontend_rejoin" {
		impl = os.Getenv("FRONTEND_PEER_IMPL")
		if impl != Go && impl != Rust {
			return nil, fmt.Errorf("unknown Frontend peer %q", impl)
		}
	}
	cfg.Impl = map[string]string{"frontend": impl}
	cfg.LogDir = filepath.Join(cfg.LogDir, "peer")
	cfg.Env = append(append([]string{}, cfg.Env...), "FRONTEND_GRPC_PORT=7333", "FRONTEND_HTTP_PORT=7343", "FRONTEND_MEMBERSHIP_PORT=7033")
	if err := os.MkdirAll(cfg.LogDir, 0o755); err != nil {
		return nil, err
	}
	peer := &Cluster{cfg: cfg, processes: map[string]*process{}}
	if err := peer.launch("frontend"); err != nil {
		return nil, err
	}
	if err := peer.waitFor(ctx, peer.CheckFrontendPair); err != nil {
		peer.Kill()
		return nil, err
	}
	return peer, nil
}

func (c *Cluster) CheckFrontendPair(ctx context.Context) error {
	for _, addr := range []string{FrontendAddress, FrontendPeer} {
		if err := withConn(addr, func(conn *grpc.ClientConn) error {
			response, err := adminservice.NewAdminServiceClient(conn).DescribeCluster(ctx, &adminservice.DescribeClusterRequest{})
			if err != nil {
				return err
			}
			for _, ring := range response.GetMembershipInfo().GetRings() {
				if ring.GetRole() == "frontend" && ring.GetMemberCount() == 2 {
					return nil
				}
			}
			return fmt.Errorf("%s membership: %v", addr, response.GetMembershipInfo())
		}); err != nil {
			return err
		}
	}
	cmd := exec.CommandContext(ctx, "python3", "scripts/frontend-proof.py", os.Getenv("FRONTEND_TRACE_DIR"), "frontend_quota_peer", fmt.Sprint(c.PIDs()["frontend"]))
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

// ExitFrontendPeer waits for a clean process exit and the primary's one-member ring.
func (c *Cluster) ExitFrontendPeer(ctx context.Context, peer *Cluster) error {
	if err := peer.StopService("frontend"); err != nil {
		return err
	}
	return c.waitFor(ctx, c.probe)
}

func (c *Cluster) RejoinFrontendPeer(ctx context.Context) error {
	if len(c.processes) != 0 || len(c.cfg.Impl) != 1 || c.cfg.Impl["frontend"] == "" {
		return fmt.Errorf("expected stopped Frontend peer")
	}
	if err := c.launch("frontend"); err != nil {
		return err
	}
	return c.waitFor(ctx, c.CheckFrontendPair)
}
