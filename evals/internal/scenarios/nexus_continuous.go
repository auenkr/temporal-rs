package scenarios

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// Sample an established session and a new handshake independently. The
// namespace endpoint reads Frontend state even while History is stopped.
func continuousSwap(ctx context.Context, env *Env, to string) error {
	cfg, err := cluster.NexusClientTLS()
	if err != nil {
		return err
	}
	pid := env.Cluster.PIDs()["frontend"]
	held := &http.Transport{TLSClientConfig: cfg.Clone()}
	defer held.CloseIdleConnections()
	var original net.Conn
	var leaf []byte
	check := func(stage string, fresh bool) error {
		transport := held
		if fresh {
			transport = &http.Transport{TLSClientConfig: cfg.Clone(), DisableKeepAlives: true}
			defer transport.CloseIdleConnections()
		}
		var seen httptrace.GotConnInfo
		trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { seen = info }}
		probe, cancel := context.WithTimeout(httptrace.WithClientTrace(ctx, trace), 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(probe, http.MethodGet, callbackFrontend()+"/api/v1/namespaces/temporal-system", nil)
		if err != nil {
			return err
		}
		resp, err := transport.RoundTrip(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		var data struct{ NamespaceInfo struct{ ID, Name string } }
		if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
			return err
		}
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			return err
		}
		if resp.StatusCode != 200 || data.NamespaceInfo.Name != "temporal-system" || data.NamespaceInfo.ID == "" ||
			resp.TLS == nil || len(resp.TLS.VerifiedChains) == 0 || env.Cluster.PIDs()["frontend"] != pid {
			return fmt.Errorf("unexpected namespace or TLS identity, status %d", resp.StatusCode)
		}
		if original == nil {
			original, leaf = seen.Conn, resp.TLS.PeerCertificates[0].Raw
		}
		if seen.Conn == nil || !bytes.Equal(leaf, resp.TLS.PeerCertificates[0].Raw) ||
			(fresh && (seen.Conn == original || seen.Reused || resp.TLS.DidResume)) ||
			(!fresh && (seen.Conn != original || seen.Reused != (stage != "before"))) {
			return fmt.Errorf("unexpected connection reuse or certificate change")
		}
		return nil
	}
	for _, stage := range []string{"before", "stopped", "after"} {
		switch stage {
		case "stopped":
			if err := env.Cluster.StopService("history"); err != nil {
				return err
			}
			if env.Cluster.PIDs()["history"] != 0 {
				return fmt.Errorf("History still running")
			}
		case "after":
			if err := env.Cluster.StartStoppedHistory(ctx, to); err != nil {
				return err
			}
		}
		for _, fresh := range []bool{false, true} {
			if err := check(stage, fresh); err != nil {
				return fmt.Errorf("HTTPS %s fresh=%t: %w", stage, fresh, err)
			}
		}
	}
	return nil
}
