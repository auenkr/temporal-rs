package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
)

var nexusGatewayCredential = "Bearer " + uuid.NewString()

// Advertise the TLS proxy only in remote cluster metadata. The operator,
// worker and local HTTP clients continue using the normal service addresses.
type nexusTLSGateway struct {
	*httptest.Server
	settings, address string
	calls             atomic.Int64
	requests          atomic.Int64
	connections       sync.Map
	wrongName         atomic.Bool
	rejections        atomic.Int64
}

func startNexusTLS(dir string, port int) (*nexusTLSGateway, error) {
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"))
	if err != nil {
		return nil, err
	}
	wrong, err := tls.LoadX509KeyPair(filepath.Join(dir, "wrong.pem"), filepath.Join(dir, "wrong.key"))
	if err != nil {
		return nil, err
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("bad Nexus test CA")
	}
	other, err := os.ReadFile(filepath.Join(dir, "..", "replacement", "ca.pem"))
	if err != nil {
		return nil, err
	}
	if !roots.AppendCertsFromPEM(other) {
		return nil, fmt.Errorf("bad replacement CA")
	}
	g := &nexusTLSGateway{}
	proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: fmt.Sprintf("127.0.0.1:%d", port)})
	g.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.requests.Add(1)
		if r.ProtoMajor != 1 && !g.EnableHTTP2 || r.ProtoMajor != 2 && g.EnableHTTP2 {
			http.Error(w, "unexpected HTTP protocol", http.StatusBadGateway)
			return
		}
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || r.TLS.ServerName != "server.nexus.test" || r.TLS.PeerCertificates[0].VerifyHostname("client.nexus.test") != nil {
			http.Error(w, "unexpected gateway identity", http.StatusForbidden)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/nexus-services/svc/rotation") {
			fmt.Fprintf(w, "%s %x", r.RemoteAddr, r.TLS.PeerCertificates[0].SerialNumber)
			return
		}
		if strings.Contains(r.URL.Path, "/nexus-services/") {
			if r.Header.Get("Authorization") != nexusGatewayCredential {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				io.WriteString(w, `{"message":"gateway denied"}`)
				return
			}
			g.connections.Store(r.RemoteAddr, true)
			g.calls.Add(1)
		}
		proxy.ServeHTTP(w, r)
	}))
	g.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12}
	g.TLS.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		if g.wrongName.Load() {
			g.rejections.Add(1)
			return &wrong, nil
		}
		return &pair, nil
	}
	// Exercise both protocols in each failover cycle.
	g.EnableHTTP2 = port == 7243
	g.StartTLS()
	g.address = fmt.Sprintf("localhost:%d", g.Listener.Addr().(*net.TCPAddr).Port)
	g.settings = fmt.Sprintf(`        remoteClusters:
            localhost:
                client:
                    serverName: server.nexus.test
                    rootCaFiles: ["%[1]s/ca.pem"]
                server:
                    requireClientAuth: true
                    certFile: "%[2]s/client.pem"
                    keyFile: "%[2]s/client.key"
                    clientCaFiles: ["%[1]s/ca.pem"]
`, dir, filepath.Join(dir, "..", "live"))
	return g, nil
}

// Present a trusted server certificate for another name. A secure Frontend
// must fail the handshake before sending the callback data to this peer.
func (g *nexusTLSGateway) rejectWrongName(ctx context.Context, port int, ns string) (nexusHTTPResult, error) {
	g.wrongName.Store(true)
	defer g.wrongName.Store(false)
	before, handshakes := g.requests.Load(), g.rejections.Load()
	path := fmt.Sprintf("http://127.0.0.1:%d/namespaces/%s/task-queues/probe/nexus-services/svc/echo", port, url.PathEscape(ns))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader("null"))
	if err != nil {
		return nexusHTTPResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nexusHTTPResult{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusInternalServerError || string(body) != `{"message":"internal server error"}` || g.requests.Load() != before || g.rejections.Load() == handshakes {
		return nexusHTTPResult{}, fmt.Errorf("wrong server identity: HTTP %d %q, %v, invalid certificates presented %d, requests received %d", resp.StatusCode, body, err, g.rejections.Load()-handshakes, g.requests.Load()-before)
	}
	fmt.Printf("rejected wrong Nexus server name: HTTP %d %q, invalid certificates presented %d, requests received %d\n", resp.StatusCode, body, g.rejections.Load()-handshakes, g.requests.Load()-before)
	return recordNexusHTTP(resp, body), nil
}

func checkNexusTLS(impl string, clusters ...*restoreCluster) error {
	for _, c := range clusters {
		if c.gateway == nil {
			continue
		}
		if n := c.gateway.calls.Load(); n != 10 {
			return fmt.Errorf("%s forwarded %d authenticated requests to %s, want 10", impl, n, c.name)
		}
		count := 0
		c.gateway.connections.Range(func(_, _ any) bool { count++; return true })
		c.gateway.connections.Clear()
		if count != 1 {
			return fmt.Errorf("%s used %d connections for 10 dispatches to %s", impl, count, c.name)
		}
		fmt.Printf("%s forwarded 10 dispatches to %s over one mutual TLS connection\n", impl, c.name)
	}
	return nil
}
