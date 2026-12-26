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
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("EVALS_SCENARIO") != "frontend_quota" || os.Getenv("FRONTEND_TRACE_DIR") == "" {
		return nil, fmt.Errorf("frontend quota requires disposable Actions trace")
	}
	cfg := c.cfg
	cfg.Impl = map[string]string{"frontend": c.cfg.Impl["frontend"]}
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
