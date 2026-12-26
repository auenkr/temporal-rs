package cluster

import (
	"os"
	"path/filepath"
)

// StartMatchingPeer shares storage and membership with c, with its own ports
// and process lifetime. The caller waits for both resolvers to converge.
func (c *Cluster) StartMatchingPeer(impl string) (*Cluster, error) {
	cfg := c.cfg
	cfg.Impl = map[string]string{"matching": impl}
	cfg.LogDir = filepath.Join(cfg.LogDir, "peer")
	cfg.Env = append(append([]string{}, cfg.Env...), "MATCHING_GRPC_PORT=7335", "MATCHING_MEMBERSHIP_PORT=7035")
	if err := os.MkdirAll(cfg.LogDir, 0o755); err != nil {
		return nil, err
	}
	peer := &Cluster{cfg: cfg, processes: map[string]*process{}}
	if err := peer.launch("matching"); err != nil {
		return nil, err
	}
	return peer, nil
}
