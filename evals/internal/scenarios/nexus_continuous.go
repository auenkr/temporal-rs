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
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// Sample an established session and a new handshake independently. The
// namespace endpoint reads Frontend state even while History is stopped.
func continuousSwap(ctx context.Context, env *Env, from, to string, originalOp *inboundOperation, automatic *automaticCallback) error {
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
			if os.Getenv("NEXUS_STOPPED_CALLBACK") == "true" {
				if err := originalOp.submitStopped(ctx, env, from, to); err != nil {
					return err
				}
			}
			if automatic != nil {
				if err := automatic.start(ctx, env); err != nil {
					return fmt.Errorf("native callback during outage: %w", err)
				}
			}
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
	if automatic != nil {
		return automatic.recovered(ctx, env)
	}
	return nil
}

// The normal delivery loop reconstructs this same request after recovery.
// Never start the successor while this attempt is outstanding on the client.
func (op *inboundOperation) submitStopped(ctx context.Context, env *Env, from, to string) error {
	cfg, err := cluster.NexusClientTLS()
	if err != nil {
		return err
	}
	if env.Cluster.PIDs()["history"] != 0 || op.wire != "succeeded" || op.token == "" || op.receiver.callback != callbackFrontend()+"/namespaces/"+env.Namespace+"/nexus/callback" {
		return fmt.Errorf("invalid stopped callback precondition")
	}
	if err := op.unchanged(ctx); err != nil {
		return err
	}
	attempt, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := op.callbackRequest(attempt, op.receiver.callback, op.token)
	if err != nil {
		return err
	}
	transport := &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return fmt.Errorf("stopped callback transport: %w", err)
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, io.LimitReader(resp.Body, 65536)); err != nil {
		return err
	}
	if resp.TLS == nil || len(resp.TLS.VerifiedChains) == 0 || env.Cluster.PIDs()["history"] != 0 {
		return fmt.Errorf("missing verified stopped callback response")
	}
	if err := op.unchanged(ctx); err != nil {
		return err
	}
	retry := resp.Header.Get("Nexus-Request-Retryable")
	if retry == "" {
		retry = "absent"
	}
	fmt.Printf("Stopped callback %s->%s http=%d retryable=%s sql=unchanged\n", from, to, resp.StatusCode, retry)
	return nil
}
