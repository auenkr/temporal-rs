package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type nexusHTTPResult struct {
	Status int
	Type, Retry, State, Body string
}

func nexusHTTP(ctx context.Context, ns string) ([]nexusHTTPResult, error) {
	q := "/namespaces/" + ns + "/task-queues/echo%2Fqueue/nexus-services/"
	cb := "/namespaces/" + ns + "/nexus/callback"
	var results []nexusHTTPResult
	for _, tc := range []struct{ method, path, state, content string }{
		{"POST", "/nexus/endpoints/d2595cb3-3b21-4026-a3e8-17bc32fb2a2b/services/svc/op", "", ""},
		{"POST", "/namespaces/missing/task-queues/q/nexus-services/svc/op", "", ""},
		{"POST", q+"svc", "", ""},
		{"GET", q+"svc/op", "", ""},
		{"POST", q+"svc/op", "", "application/x-temporal-payload"},
		{"POST", cb, "", ""},
		{"POST", cb, "running", ""},
		{"POST", cb, "succeeded", ""},
		{"POST", "/nexus/callback", "succeeded", ""},
		{"POST", "/nexus/callback", "failed", ""},
		{"GET", "/nexus/callback", "", ""},
	} {
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		req, err := http.NewRequestWithContext(call, tc.method, "http://127.0.0.1:7243"+tc.path, strings.NewReader("bad"))
		if err != nil {
			cancel()
			return nil, err
		}
		if tc.state != "" {
			req.Header.Set("Nexus-Operation-State", tc.state)
		}
		if tc.content != "" {
			req.Header.Set("Content-Type", tc.content)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			cancel()
			return nil, err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		cancel()
		if err != nil {
			return nil, err
		}
		fmt.Printf("Nexus HTTP %s %s %s %d %v %q\n", tc.method, tc.path, tc.state, resp.StatusCode, resp.Header, body)
		results = append(results, nexusHTTPResult{resp.StatusCode, resp.Header.Get("Content-Type"), resp.Header.Get("Nexus-Request-Retryable"), resp.Header.Get("Nexus-Operation-State"), string(body)})
	}
	return results, nil
}
