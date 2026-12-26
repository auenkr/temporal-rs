package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Publish a complete generation without rewriting key material in place.
func publishTLS(dir, generation string) error {
	base := filepath.Dir(dir)
	tmp := filepath.Join(base, "next")
	if err := os.Symlink(generation, tmp); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(base, "live"))
}

func rotateListener(ctx context.Context, impl string, initial *tls.Config, dir string, clusterID *string) (err error) {
	next := filepath.Join(filepath.Dir(dir), "replacement")
	pem, err := os.ReadFile(filepath.Join(next, "ca.pem"))
	if err != nil {
		return err
	}
	cfg := initial.Clone()
	cfg.RootCAs = x509.NewCertPool()
	if !cfg.RootCAs.AppendCertsFromPEM(pem) {
		return fmt.Errorf("invalid rotated CA")
	}
	pair, err := tls.LoadX509KeyPair(next+"/client.pem", next+"/client.key")
	if err != nil {
		return err
	}
	cfg.Certificates = []tls.Certificate{pair}
	client := func(config *tls.Config, proto string) *http.Client {
		config = config.Clone()
		config.NextProtos = rotationALPN(proto)
		return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: config, ForceAttemptHTTP2: proto == "h2"}}
	}
	fetch := func(ctx context.Context, c *http.Client, proto string) (*x509.Certificate, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://127.0.0.1:7243/api/v1/namespaces/temporal-system", nil)
		if err != nil {
			return nil, err
		}
		resp, err := c.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			return nil, err
		}
		if resp.StatusCode != 200 || !matchesRotationProtocol(proto, resp.TLS.NegotiatedProtocol) || (proto == "http/1.1" && resp.Proto != "HTTP/1.1") || (proto == "h2" && resp.ProtoMajor != 2) {
			return nil, fmt.Errorf("rotation probe: %s %s ALPN %q, want %s", resp.Status, resp.Proto, resp.TLS.NegotiatedProtocol, proto)
		}
		return resp.TLS.PeerCertificates[0], nil
	}
	protocols := []string{"http/1.1", "h2"}
	old := make(map[string]*http.Client)
	before := make(map[string]*x509.Certificate)
	for _, proto := range protocols {
		old[proto] = client(initial, proto)
		defer old[proto].CloseIdleConnections()
		before[proto], err = fetch(ctx, old[proto], proto)
		if err != nil {
			return err
		}
	}
	persistent, err := listenerConnection(initial)
	if err != nil {
		return err
	}
	defer persistent.Close()
	if err := listenerIdentity(ctx, persistent, dir, impl+" initial", clusterID); err != nil {
		return err
	}
	if err := rejectListenerTrust(ctx, initial, true); err != nil {
		return err
	}
	if err := rejectClient(ctx, initial, &tls.Certificate{}, "h2", publicGRPC, "tls: certificate required"); err != nil {
		return err
	}
	finish, cancel, err := watchRotation(ctx, persistent, impl)
	if err != nil {
		return err
	}
	defer cancel()
	defer func() { err = errors.Join(err, publishTLS(dir, "initial")) }()
	if err := stageListener(ctx, impl, dir, initial, cfg, clusterID); err != nil {
		return err
	}
	if err := awaitRestore(ctx, impl+" refreshed gRPC listener", func(ctx context.Context) error {
		return freshListener(ctx, cfg, next, impl+" rotated", clusterID)
	}); err != nil {
		return err
	}
	if err := listenerIdentity(ctx, persistent, dir, impl+" persistent", clusterID); err != nil {
		return err
	}
	if err := rejectListenerTrust(ctx, initial, false); err != nil {
		return err
	}
	if err := rejectClient(ctx, cfg, &initial.Certificates[0], "h2", publicGRPC, "tls: unknown certificate authority"); err != nil {
		return err
	}
	if err := freshListener(ctx, cfg, next, impl+" reconnect", clusterID); err != nil {
		return err
	}
	for _, proto := range protocols {
		fresh := client(cfg, proto)
		defer fresh.CloseIdleConnections()
		if err := awaitRestore(ctx, impl+" "+proto+" accepted rotated server and client", func(ctx context.Context) error {
			after, err := fetch(ctx, fresh, proto)
			if err != nil {
				return err
			}
			if after.Equal(before[proto]) {
				return fmt.Errorf("server certificate unchanged")
			}
			return nil
		}); err != nil {
			return err
		}
		if cert, err := fetch(ctx, old[proto], proto); err != nil || !before[proto].Equal(cert) {
			return fmt.Errorf("%s lost original %s session: %v", impl, proto, err)
		}
		old[proto].CloseIdleConnections()
		_, staleErr := fetch(ctx, old[proto], proto)
		var unknown x509.UnknownAuthorityError
		if !errors.As(staleErr, &unknown) {
			return fmt.Errorf("%s expected rejection by old server trust roots, got %v", impl, staleErr)
		}
		if err := rejectClient(ctx, cfg, &initial.Certificates[0], proto, "127.0.0.1:7243", "tls: unknown certificate authority"); err != nil {
			return fmt.Errorf("%s %s old client certificate: %w", impl, proto, err)
		}
		fresh.CloseIdleConnections()
		if _, err := fetch(ctx, fresh, proto); err != nil {
			return fmt.Errorf("%s %s replacement reconnect: %w", impl, proto, err)
		}
		fmt.Printf("%s %s kept established session, rejected stale roots and client, and reconnected with replacement\n", impl, proto)
	}
	return finish()
}

// Go advertises only h2. Exercise HTTP/1.1 without requiring an ALPN
// selection and check the actual HTTP response version on both sides.
func rotationALPN(proto string) []string {
	if proto == "h2" {
		return []string{"h2"}
	}
	return nil
}

func matchesRotationProtocol(proto, negotiated string) bool {
	return negotiated == proto || (proto == "http/1.1" && negotiated == "")
}

// TLS 1.3 can report handshake success to the client before the server
// verifies its certificate. Read the alert before sending HTTP data, since
// writing a request to a closing socket can hide the alert behind a reset.
func rejectClient(ctx context.Context, cfg *tls.Config, old *tls.Certificate, proto, address, alert string) error {
	stale := cfg.Clone()
	stale.NextProtos = rotationALPN(proto)
	presented := false
	stale.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		presented = true
		return old, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
	if err != nil {
		return err
	}
	defer raw.Close()
	deadline, _ := ctx.Deadline()
	if err := raw.SetDeadline(deadline); err != nil {
		return err
	}
	conn := tls.Client(raw, stale)
	err = conn.HandshakeContext(ctx)
	if err == nil {
		var b [1]byte
		_, err = conn.Read(b[:])
	}
	state := conn.ConnectionState()
	var remote *net.OpError
	if !presented || !matchesRotationProtocol(proto, state.NegotiatedProtocol) || !errors.As(err, &remote) || remote.Op != "remote error" || remote.Err.Error() != alert {
		return fmt.Errorf("expected %s on %s, presented=%t ALPN=%q, got %v", alert, address, presented, state.NegotiatedProtocol, err)
	}
	fmt.Printf("%s client %s rejected by %s: %v\n", proto, raw.LocalAddr(), address, err)
	return nil
}

// Leave the gateway running with both client roots trusted. Only the
// forwarding client can retire this connection after the idle interval.
func rotateForwarding(ctx context.Context, port int, ns string) (err error) {
	dir := os.Getenv("NEXUS_TLS_DIR")
	endpoint := fmt.Sprintf("http://127.0.0.1:%d/namespaces/%s/task-queues/probe/nexus-services/svc/rotation", port, url.PathEscape(ns))
	probe := func(folder string) (string, error) {
		pair, err := tls.LoadX509KeyPair(folder+"/client.pem", folder+"/client.key")
		if err != nil {
			return "", err
		}
		cert, err := x509.ParseCertificate(pair.Certificate[0])
		if err != nil {
			return "", err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewBufferString("null"))
		if err != nil {
			return "", err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		peer, serial, ok := strings.Cut(string(data), " ")
		if err != nil || resp.StatusCode != 200 || !ok || serial != fmt.Sprintf("%x", cert.SerialNumber) {
			return "", fmt.Errorf("expected client %x, got %s %q (%v)", cert.SerialNumber, resp.Status, data, err)
		}
		return peer, nil
	}
	original, err := probe(dir)
	if err != nil {
		return err
	}
	if err := publishTLS(dir, "replacement"); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, publishTLS(dir, "initial")) }()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(3 * time.Second):
	}
	if peer, err := probe(dir); err != nil || peer != original {
		return fmt.Errorf("lost pooled connection after rotation: %s %s %v", original, peer, err)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(96 * time.Second):
	}
	peer, err := probe(filepath.Join(filepath.Dir(dir), "replacement"))
	if err != nil {
		return err
	}
	if peer == original {
		return fmt.Errorf("idle connection still active: %s", peer)
	}
	fmt.Printf("kept original client on %s, reconnected after 96s idle with replacement client on %s\n", original, peer)
	return nil
}
