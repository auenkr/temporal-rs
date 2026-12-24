package main

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
)

// Advertise the TLS proxy only in remote cluster metadata. The operator,
// worker and local HTTP clients continue using the normal service addresses.
type nexusTLSGateway struct {
	*httptest.Server
	settings, address string
	calls             atomic.Int64
}

func startNexusTLS(dir string, port int) (*nexusTLSGateway, error) {
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"))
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
	g := &nexusTLSGateway{}
	proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: fmt.Sprintf("127.0.0.1:%d", port)})
	g.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 1 && !g.EnableHTTP2 || r.ProtoMajor != 2 && g.EnableHTTP2 {
			http.Error(w, "unexpected HTTP protocol", http.StatusBadGateway)
			return
		}
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || r.TLS.ServerName != "server.nexus.test" || r.TLS.PeerCertificates[0].VerifyHostname("client.nexus.test") != nil {
			http.Error(w, "unexpected gateway identity", http.StatusForbidden)
			return
		}
		if strings.Contains(r.URL.Path, "/nexus-services/") {
			g.calls.Add(1)
		}
		proxy.ServeHTTP(w, r)
	}))
	g.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12}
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
                    certFile: "%[1]s/client.pem"
                    keyFile: "%[1]s/client.key"
                    clientCaFiles: ["%[1]s/ca.pem"]
`, dir)
	return g, nil
}

func checkNexusTLS(impl string, clusters ...*restoreCluster) error {
	for _, c := range clusters {
		if c.gateway == nil {
			continue
		}
		if n := c.gateway.calls.Load(); n != 10 {
			return fmt.Errorf("%s forwarded %d authenticated requests to %s, want 10", impl, n, c.name)
		}
		fmt.Printf("%s forwarded 10 dispatches to %s with mutual TLS\n", impl, c.name)
	}
	return nil
}
