package main

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Only the provider owns the ledger. Workers know its loopback endpoint.
type launchProvider struct {
	root, endpoint, scratch string
	env                     map[string][]string
}

func startLaunchProvider(t *testing.T, env map[string][]string) *launchProvider {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	p := &launchProvider{root: filepath.Join(t.TempDir(), "ledger"), endpoint: l.Addr().String(), env: env}
	require.NoError(t, os.Mkdir(p.root, 0700))
	p.fresh(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			if err = p.serve(conn); err != nil {
				t.Errorf("fake provider: %v", err)
			}
		}
	}()
	t.Cleanup(func() { l.Close(); <-done })
	return p
}

func (p *launchProvider) fresh(t *testing.T) {
	if p.scratch != "" {
		require.NoError(t, os.RemoveAll(p.scratch))
		require.NoDirExists(t, p.scratch)
	}
	p.scratch = t.TempDir()
	entries, err := os.ReadDir(p.scratch)
	require.NoError(t, err)
	require.Empty(t, entries)
	p.env["worker"] = []string{"LAUNCH_ENDPOINT=" + p.endpoint, "TMPDIR=" + p.scratch, "HOME=" + p.scratch}
	t.Logf("fresh launch worker storage %s", p.scratch)
}

func (p *launchProvider) serve(c net.Conn) error {
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	in := bufio.NewReader(c)
	var owner, key string
	if _, err := fmt.Fscanln(in, &owner, &key); err != nil {
		return err
	}
	switch owner {
	case "go-external", "rust-external":
		return p.externalResize(c, owner, key)
	case "revision-status", "go-revision", "rust-revision":
		return p.revisionResize(c, owner, key)
	case "go-guard", "rust-guard", "guard-status", "guard-newer":
		return p.guardResize(c, owner, key)
	}
	if owner == "go-set" || owner == "rust-set" || owner == "status" || owner == "newer" {
		return p.resize(c, owner, key)
	}
	raw, err := hex.DecodeString(key)
	var fields []string
	if err != nil || json.Unmarshal(raw, &fields) != nil || len(fields) != 4 || fields[1] != "eval-launch" || (owner != "go" && owner != "rust") {
		return fmt.Errorf("bad launch request")
	}
	result := "duplicate"
	f, err := os.OpenFile(filepath.Join(p.root, key), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err == nil {
		defer f.Close()
		if err = f.Sync(); err != nil {
			return err
		}
		dir, err := os.Open(p.root)
		if err != nil {
			return err
		}
		defer dir.Close()
		if err = dir.Sync(); err != nil {
			return err
		}
		result = "created"
		if _, err = os.Stat(p.root + ".crash"); err == nil {
			result = "committed"
		}
	} else if !os.IsExist(err) {
		return err
	}
	trace, err := os.OpenFile(filepath.Join(os.Getenv("RESULTS"), "provider-effects.tsv"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer trace.Close()
	if _, err = fmt.Fprintf(trace, "%s\t%s\t%s\t%s\n", fields[2], fields[3], owner, result); err != nil {
		return err
	}
	if _, err = fmt.Fprintln(c, result); err != nil {
		return err
	}
	if result == "committed" {
		receipt, err := in.ReadString('\n')
		if err != nil {
			return err
		}
		if receipt != "received\n" {
			return fmt.Errorf("missing receipt")
		}
		return os.WriteFile(p.root+"."+owner+"-ready", []byte(key), 0600)
	}
	return nil
}
