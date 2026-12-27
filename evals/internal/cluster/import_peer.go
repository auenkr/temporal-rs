package cluster

import (
	"os"
	"path/filepath"
)

// StartImportPeer joins the existing ring without restarting the first History.
func (c *Cluster) StartImportPeer(impl string) (*Cluster, error) {
	cfg := c.cfg
	cfg.Impl = map[string]string{"history": impl}
	cfg.LogDir = filepath.Join(cfg.LogDir, "history-peer")
	cfg.Env = append(append([]string{}, cfg.Env...), "HISTORY_GRPC_PORT=7334", "HISTORY_MEMBERSHIP_PORT=7034")
	if err := os.MkdirAll(cfg.LogDir, 0o755); err != nil {
		return nil, err
	}
	peer := &Cluster{cfg: cfg, processes: map[string]*process{}}
	if err := peer.launch("history"); err != nil {
		return nil, err
	}
	return peer, nil
}
