package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// Only the promoted cell's History process changes. Keep the same config,
// database, Frontend, Matching, Worker and direct History client.
func swapPickupHistory(ctx context.Context, cell *restoreCluster) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || cell.name != "standby" || len(cell.peers) != 2 {
		return fmt.Errorf("expected isolated standby History and Go peers")
	}
	from, to := "go", "rust"
	switch os.Getenv("RESTORE_RUST_PEERS") {
	case "receiver":
		from, to = to, from
	case "go":
	default:
		return fmt.Errorf("unexpected pickup swap topology")
	}
	if os.Getenv("VALIDITY_RESTART") == "true" {
		to = from
	}
	listener := func(ctx context.Context, impl string, pid int) error {
		path, err := verifiedExecutable(pid, impl)
		if err != nil {
			return err
		}
		out, err := exec.CommandContext(ctx, "ss", "-H", "-ltnp", "sport = :8234").CombinedOutput()
		if err != nil || bytes.Count(out, []byte("pid=")) != 1 || !bytes.Contains(out, []byte(fmt.Sprintf("pid=%d,", pid))) {
			return fmt.Errorf("expected sole History listener pid=%d: %s %v", pid, out, err)
		}
		fmt.Printf("pickup History impl=%s pid=%d listener=8234 exe=%s\n", impl, pid, path)
		return nil
	}
	old := cell.peers[0]
	if err := listener(ctx, from, old.Process.Pid); err != nil {
		return err
	}
	if err := stopRestoreServer(old); err != nil {
		return fmt.Errorf("stop %s History: %w", from, err)
	}
	cell.peers[0] = nil
	peer, err := cell.launch(ctx, os.Getenv(strings.ToUpper(to)+"_SERVER"), "pickup-replay-"+to, "history")
	if err != nil {
		return err
	}
	cell.peers[0] = peer
	return awaitRestore(ctx, "pickup History replaced "+from+" to "+to, func(ctx context.Context) error {
		return listener(ctx, to, peer.Process.Pid)
	})
}
