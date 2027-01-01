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

// RejoinMatchingPeer retains the peer ports and allocates a new process log.
// The normal StartService probe expects a single member on the primary port.
func (c *Cluster) RejoinMatchingPeer() error {
	if len(c.processes) != 0 || len(c.cfg.Impl) != 1 || c.cfg.Impl["matching"] == "" {
		return fmt.Errorf("expected a stopped Matching peer")
	}
	return c.launch("matching")
}

// ReplaceMatchingPeer retains the departed peer's addresses. The primary
// cluster readiness probe assumes a single Matching process on port 7235.
func (c *Cluster) ReplaceMatchingPeer(impl string, previous int) error {
	if len(c.processes) != 0 || len(c.cfg.Impl) != 1 || c.cfg.Impl["matching"] == "" || (impl != Go && impl != Rust) {
		return fmt.Errorf("invalid Matching peer replacement %q", impl)
	}
	c.cfg.Impl["matching"] = impl
	if err := c.RejoinMatchingPeer(); err != nil {
		return err
	}
	return c.verifyMatchingReplacement(impl, previous)
}
