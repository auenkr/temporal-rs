package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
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

func rotateListener(ctx context.Context, impl string, initial *tls.Config, dir string) (err error) {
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
	client := func(config *tls.Config) *http.Client {
		return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: config, ForceAttemptHTTP2: true}}
	}
	fetch := func(ctx context.Context, c *http.Client) (*x509.Certificate, error) {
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
		if resp.StatusCode != 200 {
			return nil, fmt.Errorf("rotation probe: %s", resp.Status)
		}
		return resp.TLS.PeerCertificates[0], nil
	}
	old := client(initial.Clone())
	defer old.CloseIdleConnections()
	before, err := fetch(ctx, old)
	if err != nil {
		return err
	}
	if err := publishTLS(dir, "replacement"); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, publishTLS(dir, "initial")) }()
	fresh := client(cfg)
	defer fresh.CloseIdleConnections()
	if err := awaitRestore(ctx, impl+" accepted rotated server and client", func(ctx context.Context) error {
		after, err := fetch(ctx, fresh)
		if err != nil {
			return err
		}
		if after.Equal(before) {
			return fmt.Errorf("server certificate unchanged")
		}
		return nil
	}); err != nil {
		return err
	}
	if cert, err := fetch(ctx, old); err != nil || !before.Equal(cert) {
		return fmt.Errorf("%s lost original live TLS session: %v", impl, err)
	}
	old.CloseIdleConnections()
	_, err = fetch(ctx, old)
	var unknown x509.UnknownAuthorityError
	if !errors.As(err, &unknown) {
		return fmt.Errorf("%s expected rejection by old server trust roots, got %v", impl, err)
	}
	stale := cfg.Clone()
	// Force presentation even when the new CA list does not match.
	stale.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &initial.Certificates[0], nil }
	rejected := client(stale)
	defer rejected.CloseIdleConnections()
	if _, err := fetch(ctx, rejected); err == nil || !strings.Contains(err.Error(), "remote error: tls:") {
		return fmt.Errorf("%s old client certificate rejection: %v", impl, err)
	}
	fmt.Printf("%s kept established session and rejected old trust and identity on reconnect\n", impl)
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
