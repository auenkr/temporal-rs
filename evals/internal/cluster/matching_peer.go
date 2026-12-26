package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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

// Frontend membership cannot establish that Go History has also refreshed
// its Matching resolver. History sends AddWorkflowTask independently.
func (c *Cluster) WaitHistoryMatching(ctx context.Context, count int) error {
	return c.waitFor(ctx, func(context.Context) error {
		data, err := os.ReadFile(c.processes["history"].logPath)
		if err != nil {
			return err
		}
		var addresses []string
		for _, line := range bytes.Split(data, []byte("\n")) {
			var entry struct {
				Msg, Service string
				Addresses    []string
			}
			if json.Unmarshal(line, &entry) == nil && entry.Msg == "Current reachable members" && entry.Service == "matching" {
				addresses = entry.Addresses
			}
		}
		if len(addresses) != count || addresses[0] != "127.0.0.1:7235" || count == 2 && addresses[1] != "127.0.0.1:7335" {
			return fmt.Errorf("History sees Matching %v, want %d hosts", addresses, count)
		}
		fmt.Println("History Matching resolver", addresses)
		return nil
	})
}
