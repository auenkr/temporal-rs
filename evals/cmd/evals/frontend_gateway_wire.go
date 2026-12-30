package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"time"

	common "go.temporal.io/api/common/v1"
	query "go.temporal.io/api/query/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"golang.org/x/net/http2"
	"google.golang.org/protobuf/proto"
)

// Keep the observer alive past grpc-timeout. A normal client deadline
// cancels the stream before the server's own status can be inspected.
func gatewayWireDeadline(ctx context.Context, sdk client.Client, id, run string) error {
	ns, err := sdk.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: gatewayHistoryNamespace})
	if err != nil {
		return err
	}
	data, err := proto.Marshal(&history.QueryWorkflowRequest{
		NamespaceId: ns.GetNamespaceInfo().GetId(),
		Request: &wf.QueryWorkflowRequest{
			Namespace: gatewayHistoryNamespace,
			Execution: &common.WorkflowExecution{WorkflowId: id, RunId: run},
			Query:     &query.WorkflowQuery{QueryType: "state"},
		},
	})
	if err != nil {
		return err
	}
	frame := make([]byte, 5, 5+len(data))
	binary.BigEndian.PutUint32(frame[1:], uint32(len(data)))
	frame = append(frame, data...)
	transport := &http2.Transport{AllowHTTP: true, DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", "127.0.0.1:7234")
	}}
	defer transport.CloseIdleConnections()
	observer := &http.Client{Transport: transport, Timeout: 4 * time.Second}
	var mismatch error
	for _, ms := range []int{250, 750, 250, 750} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1:7234"+history.HistoryService_QueryWorkflow_FullMethodName, bytes.NewReader(frame))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/grpc")
		req.Header.Set("Te", "trailers")
		req.Header.Set("Grpc-Timeout", fmt.Sprintf("%dm", ms))
		start := time.Now()
		resp, err := observer.Do(req)
		if err != nil {
			// grpc-go's server timeout also closes the stream with CANCEL.
			// This is distinct from a peer sending grpc-status: 1.
			var reset http2.StreamError
			elapsed := time.Since(start)
			if os.Getenv("HISTORY_IMPL") == "go" && errors.As(err, &reset) && reset.Code == http2.ErrCodeCancel &&
				elapsed >= time.Duration(ms-50)*time.Millisecond && elapsed <= time.Duration(ms+500)*time.Millisecond {
				fmt.Printf("gateway-wire history=go timeout=%dm reset=CANCEL elapsed-ms=%d\n", ms, elapsed.Milliseconds())
				continue
			}
			return err
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		elapsed := time.Since(start)
		if err != nil {
			return err
		}
		headers := resp.Trailer
		if headers.Get("Grpc-Status") == "" {
			headers = resp.Header
		}
		code := headers.Get("Grpc-Status")
		message, err := url.PathUnescape(headers.Get("Grpc-Message"))
		fmt.Printf("gateway-wire history=%s timeout=%dm HTTP=%d code=%s message=%q elapsed-ms=%d bytes=%d\n", os.Getenv("HISTORY_IMPL"), ms, resp.StatusCode, code, message, elapsed.Milliseconds(), len(body))
		if err != nil || resp.StatusCode != 200 || len(body) != 0 || code != "4" || message != "context deadline exceeded" || elapsed < time.Duration(ms-50)*time.Millisecond || elapsed > time.Duration(ms+500)*time.Millisecond {
			mismatch = errors.Join(mismatch, fmt.Errorf("History QueryWorkflow %dm returned %s %q", ms, code, message))
		}
	}
	return mismatch
}
