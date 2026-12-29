package scenarios

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func callbackFrontend() string {
	if os.Getenv("NEXUS_NATIVE_HTTPS") == "true" {
		return "https://127.0.0.1:7243"
	}
	return "http://127.0.0.1:7243"
}

func trustedCallback(ctx context.Context, env *Env, transport *http.Transport) (*Env, error) {
	dir, err := env.Cluster.NexusHTTPS(ctx)
	if err != nil {
		return nil, err
	}
	pem, err := os.ReadFile(filepath.Join(dir, "local.pem"))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("invalid callback root")
	}
	cfg := &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
	for _, wrongIP := range []bool{false, true} {
		bad := cfg.Clone()
		if wrongIP {
			bad.ServerName = "127.0.0.2"
		} else {
			bad.RootCAs = x509.NewCertPool()
		}
		probe, cancel := context.WithTimeout(ctx, 5*time.Second)
		conn, err := (&tls.Dialer{Config: bad}).DialContext(probe, "tcp", "127.0.0.1:7243")
		cancel()
		if conn != nil {
			conn.Close()
		}
		var host x509.HostnameError
		var issuer x509.UnknownAuthorityError
		if (wrongIP && !errors.As(err, &host)) || (!wrongIP && !errors.As(err, &issuer)) {
			return nil, fmt.Errorf("unexpected TLS control wrongIP=%t: %v", wrongIP, err)
		}
	}
	transport.TLSClientConfig = cfg.Clone()
	options := client.Options{HostPort: cluster.FrontendAddress, Namespace: env.Namespace}
	options.ConnectionOptions.TLS = cfg.Clone()
	sdk, err := client.DialContext(ctx, options)
	if err != nil {
		return nil, err
	}
	return &Env{Cluster: env.Cluster, Namespace: env.Namespace, Client: sdk}, nil
}
