package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"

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
		fmt.Printf("%s %s verified %d bytes with plain, query and prefix requests\n", impl, spec.path, len(expected))
	}
	return nil
}
