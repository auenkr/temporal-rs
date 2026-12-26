package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"go.temporal.io/api/temporalproto/openapi"
)

// Check each live server against the pinned API bytes, including mux prefix
// matching and query options that should not invoke the JSON transcoder.
func checkOpenAPI(ctx context.Context, impl string) error {
	for _, spec := range []struct {
		path       string
		compressed []byte
	}{{"/swagger.json", openapi.OpenAPIV2JSONSpec}, {"/openapi.yaml", openapi.OpenAPIV3YAMLSpec}} {
		r, err := gzip.NewReader(bytes.NewReader(spec.compressed))
		if err != nil {
			return err
		}
		expected, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			return err
		}
		for _, suffix := range []string{"", "?pretty&noPayloadShorthand", "/prefix"} {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:7243"+spec.path+suffix, nil)
			if err != nil {
				return err
			}
			req.Header.Set("Accept-Encoding", "identity")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return err
			}
			body, err := io.ReadAll(io.LimitReader(resp.Body, int64(len(expected)+1)))
			resp.Body.Close()
			if err != nil {
				return err
			}
			if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/plain; charset=utf-8" || resp.Header.Get("Content-Encoding") != "" || !bytes.Equal(body, expected) {
				return fmt.Errorf("%s %s: %s type=%q encoding=%q bytes=%d want %d", impl, req.URL, resp.Status, resp.Header.Get("Content-Type"), resp.Header.Get("Content-Encoding"), len(body), len(expected))
			}
		}
		if err := openAPIMethods(ctx, impl, spec.path); err != nil {
			return err
		}
		fmt.Printf("%s %s verified %d bytes with plain, query and prefix requests\n", impl, spec.path, len(expected))
	}
	return nil
}

func openAPIRequest(ctx context.Context, method, path string) (*http.Response, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://127.0.0.1:7243"+path, nil)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	return resp, body, err
}

func openAPIMethods(ctx context.Context, impl, path string) error {
	for _, method := range []string{http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions} {
		resp, body, err := openAPIRequest(ctx, method, path)
		if err != nil {
			return err
		}
		var s struct {
			Code    int
			Message string
		}
		good := len(body) == 0
		if method != http.MethodHead {
			good = json.Unmarshal(body, &s) == nil && s.Code == 5 && s.Message == "Not Found"
		}
		if resp.StatusCode != http.StatusNotFound || resp.Header.Get("Content-Type") != "*" || !good {
			return fmt.Errorf("%s %s %s: %s type=%q body=%.200q", impl, method, path, resp.Status, resp.Header.Get("Content-Type"), body)
		}
	}
	fmt.Printf("%s %s six alternate methods returned gateway NotFound\n", impl, path)
	return nil
}

// At one request per second, the incoming burst admits two requests.
// Alternating documents checks both consume the same host bucket.
func openAPIQuota(ctx context.Context, c *cluster.Cluster) error {
	// System Worker polls also consume host tokens, including during shutdown.
	if err := c.StopService("worker"); err != nil {
		return err
	}
	for _, impl := range []string{cluster.Go, cluster.Rust} {
		if err := c.SwapQuotaFrontend(ctx, impl); err != nil {
			return err
		}
		time.Sleep(2200 * time.Millisecond)
		for j, want := range []int{200, 200, 429, 429, 200} {
			if j == 4 {
				time.Sleep(1200 * time.Millisecond)
			}
			path := []string{"/swagger.json", "/openapi.yaml"}[j%2]
			resp, body, err := openAPIRequest(ctx, http.MethodGet, path)
			if err != nil {
				return err
			}
			fmt.Printf("%s quota %d %s status=%d bytes=%d type=%q\n", impl, j, path, resp.StatusCode, len(body), resp.Header.Get("Content-Type"))
			if resp.StatusCode != want || (want == 429 && (len(body) != 0 || resp.Header.Get("Content-Type") != "")) || (want == 200 && len(body) == 0) {
				return fmt.Errorf("%s %s quota step %d expected %d got %s", impl, path, j, want, resp.Status)
			}
		}
	}
	return nil
}
