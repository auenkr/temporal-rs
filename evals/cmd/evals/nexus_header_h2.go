package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	wf "go.temporal.io/api/workflowservice/v1"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func checkNexusH2(ctx context.Context, c *cluster.Cluster, ns string) error {
	for _, impl := range []string{cluster.Go, cluster.Rust} {
		dir, err := c.HeaderTLSFrontend(ctx, impl)
		if err != nil {
			return err
		}
		pem, err := os.ReadFile(dir + "/local.pem")
		if err != nil {
			return err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return fmt.Errorf("invalid header fixture CA")
		}
		cfg := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12, NextProtos: []string{"h2"}}
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(credentials.NewTLS(cfg.Clone())))
		if err != nil {
			return err
		}
		err = probeHeaderH2(ctx, wf.NewWorkflowServiceClient(conn), cfg, ns, impl)
		conn.Close()
		if err != nil {
			return fmt.Errorf("%s Nexus HTTP/2: %w", impl, err)
		}
	}
	return nil
}

func probeHeaderH2(ctx context.Context, api wf.WorkflowServiceClient, cfg *tls.Config, ns, impl string) error {
	queue := "header-h2-" + uuid.NewString()
	path := "/namespaces/" + ns + "/task-queues/" + queue + "/nexus-services/svc/echo"
	for _, name := range []string{"X-Case", "x-İ", "x bad"} {
		if err := invalidH2Name(ctx, cfg, path, name); err != nil {
			return fmt.Errorf("literal field %q: %w", name, err)
		}
	}
	tr := &http2.Transport{TLSClientConfig: cfg}
	defer tr.CloseIdleConnections()
	// The HTTP client lowercases names. Use one slice to preserve value order.
	for _, first := range []string{"", "first", "second", strings.Repeat("v", 8192-6), strings.Repeat("w", 8193-6)} {
		call, cancel := context.WithTimeout(ctx, 20*time.Second)
		req, err := http.NewRequestWithContext(call, "POST", "https://127.0.0.1:7243"+path, strings.NewReader("42"))
		if err != nil {
			cancel()
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("I-Probe", "forward")
		var done <-chan error
		if first == "" {
			req.Header.Set("Request-Timeout", "1h")
		} else {
			req.Header.Add("X-Case", first)
			req.Header.Add("x-case", "other")
			done = headerWorker(call, api, ns, queue, first, "forward")
		}
		resp, err := tr.RoundTrip(req)
		if err != nil {
			cancel()
			return err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		ok := resp.ProtoMajor == 2 && resp.TLS.NegotiatedProtocol == "h2" && err == nil
		if done == nil {
			ok = ok && resp.StatusCode == 400 && bytes.Contains(body, []byte("invalid request timeout header"))
		} else {
			ok = ok && resp.StatusCode == 200 && string(body) == "42"
			if !ok {
				cancel()
			}
			if workerErr := <-done; workerErr != nil {
				cancel()
				return fmt.Errorf("bytes=%d status=%d worker: %w", len(first)+6, resp.StatusCode, workerErr)
			}
		}
		cancel()
		if !ok {
			return fmt.Errorf("%s status=%d body=%q err=%v", resp.Proto, resp.StatusCode, body, err)
		}
	}
	fmt.Printf("Nexus h2 writer=%s protocol-errors=3 timeout-marker=400 repeated=4 prefix=forwarded bytes=8192,8193\n", impl)
	return nil
}

// Bypass client validation and HPACK the literal name on a fresh TLS stream.
// Only an explicit protocol error counts. EOF or a timeout is inconclusive.
func invalidH2Name(ctx context.Context, cfg *tls.Config, path, name string) error {
	conn, err := (&tls.Dialer{Config: cfg}).DialContext(ctx, "tcp", "127.0.0.1:7243")
	if err != nil {
		return err
	}
	defer conn.Close()
	if conn.(*tls.Conn).ConnectionState().NegotiatedProtocol != "h2" {
		return fmt.Errorf("missing h2 ALPN")
	}
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	var block bytes.Buffer
	enc := hpack.NewEncoder(&block)
	for _, field := range [][2]string{{":method", "POST"}, {":scheme", "https"}, {":authority", "127.0.0.1:7243"}, {":path", path}, {name, "v"}, {"request-timeout", "1h"}} {
		if err := enc.WriteField(hpack.HeaderField{Name: field[0], Value: field[1]}); err != nil {
			return err
		}
	}
	fr := http2.NewFramer(conn, conn)
	if _, err := io.WriteString(conn, http2.ClientPreface); err != nil {
		return err
	}
	if err := fr.WriteSettings(); err != nil {
		return err
	}
	if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: block.Bytes(), EndHeaders: true, EndStream: true}); err != nil {
		return err
	}
	for {
		frame, err := fr.ReadFrame()
		if err != nil {
			return err
		}
		switch f := frame.(type) {
		case *http2.RSTStreamFrame:
			if f.StreamID == 1 && f.ErrCode == http2.ErrCodeProtocol {
				return nil
			}
		case *http2.GoAwayFrame:
			if f.ErrCode == http2.ErrCodeProtocol {
				return nil
			}
		case *http2.SettingsFrame, *http2.WindowUpdateFrame:
			continue
		}
		return fmt.Errorf("unexpected frame %v", frame)
	}
}
