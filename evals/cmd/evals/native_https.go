package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Reuse the database populated by the plaintext namespace swap.
func nativeHTTPS(ctx context.Context, env []string) error {
	dir := os.Getenv("NEXUS_TLS_DIR")
	template, err := os.ReadFile("../rust/crates/temporal-config/src/config_template_embedded.yaml")
	if err != nil {
		return err
	}
	config := strings.Replace(string(template), `requireClientAuth: {{ default "false" (env "TEMPORAL_TLS_REQUIRE_CLIENT_AUTH") }}`, "requireClientAuth: false", 1)
	c := restoreCluster{name: "native-https", config: filepath.Join(os.Getenv("RESULTS"), "native-https.yaml")}
	if err := os.WriteFile(c.config, []byte(config), 0600); err != nil {
		return err
	}
	live := filepath.Join(dir, "..", "live")
	c.env = append(env, "TEMPORAL_TLS_REFRESH_INTERVAL=500ms", "FRONTEND_HTTP_PORT=7243", "TEMPORAL_TLS_FRONTEND_CERT="+live+"/server.pem", "TEMPORAL_TLS_FRONTEND_KEY="+live+"/server.key", "TEMPORAL_TLS_REQUIRE_CLIENT_AUTH=true", "TEMPORAL_TLS_CLIENT1_CA_CERT="+live+"/ca.pem", "TEMPORAL_TLS_CLIENT2_CA_CERT="+live+"/ca.pem")
	ca, err := os.ReadFile(dir + "/ca.pem")
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return fmt.Errorf("invalid native HTTPS CA")
	}
	pair, err := tls.LoadX509KeyPair(dir+"/client.pem", dir+"/client.key")
	if err != nil {
		return err
	}
	bad, err := tls.LoadX509KeyPair(dir+"/wrong.pem", dir+"/wrong.key")
	if err != nil {
		return err
	}
	cfg := &tls.Config{RootCAs: roots, ServerName: "server.nexus.test", Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	var id, clusterID string
	for _, impl := range []string{"GO_SERVER", "NAMESPACE_FRONTEND"} {
		cmd, err := c.launch(ctx, os.Getenv(impl), impl, "frontend")
		if err != nil {
			return err
		}
		err = probeNativeHTTPS(ctx, impl, cfg, bad, &id)
		if err == nil {
			err = rotateListener(ctx, impl, cfg, dir, &clusterID)
		}
		if err = errors.Join(err, stopRestoreServer(cmd)); err != nil {
			return err
		}
	}
	return nil
}

func probeNativeHTTPS(ctx context.Context, impl string, cfg *tls.Config, bad tls.Certificate, id *string) error {
	const endpoint = "https://127.0.0.1:7243/api/v1/namespaces/temporal-system"
	clientFor := func(config *tls.Config, h2 bool) *http.Client {
		return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: config, ForceAttemptHTTP2: h2}}
	}
	for _, h2 := range []bool{false, true} {
		client := clientFor(cfg.Clone(), h2)
		defer client.CloseIdleConnections()
		check := func(ctx context.Context, reuse bool) error {
			reused := false
			trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused }}
			req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodGet, endpoint, nil)
			if err != nil {
				return err
			}
			resp, err := client.Do(req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			data, err := io.ReadAll(resp.Body)
			var result struct{ NamespaceInfo struct{ ID, Name string } }
			if err != nil || resp.StatusCode != 200 || json.Unmarshal(data, &result) != nil || result.NamespaceInfo.Name != "temporal-system" || result.NamespaceInfo.ID == "" {
				return fmt.Errorf("%s HTTPS %s %q (%v)", impl, resp.Status, data, err)
			}
			if *id == "" {
				*id = result.NamespaceInfo.ID
			}
			if *id != result.NamespaceInfo.ID || reuse && !reused {
				return fmt.Errorf("%s namespace ID %q reused=%t", impl, result.NamespaceInfo.ID, reused)
			}
			fmt.Printf("%s %s namespace %s reused=%t\n", impl, resp.Proto, *id, reused)
			return nil
		}
		if err := awaitRestore(ctx, impl+" native HTTPS ready", func(ctx context.Context) error { return check(ctx, false) }); err != nil {
			return err
		}
		if err := check(ctx, true); err != nil {
			return err
		}
	}
	for _, kind := range []string{"wrong hostname", "no identity", "server-only identity"} {
		invalid := cfg.Clone()
		switch kind {
		case "wrong hostname":
			invalid.ServerName = "wrong.nexus.test"
		case "no identity":
			invalid.Certificates = nil
		default:
			invalid.Certificates = []tls.Certificate{bad}
		}
		client := clientFor(invalid, false)
		defer client.CloseIdleConnections()
		resp, err := client.Get(endpoint)
		if err == nil {
			resp.Body.Close()
			return fmt.Errorf("%s accepted %s", impl, kind)
		}
		var mismatch x509.HostnameError
		if kind == "wrong hostname" && !errors.As(err, &mismatch) {
			return err
		}
		if kind != "wrong hostname" && !strings.Contains(err.Error(), "remote error: tls:") {
			return err
		}
		fmt.Printf("%s rejected %s: %v\n", impl, kind, err)
	}
	return nil
}
