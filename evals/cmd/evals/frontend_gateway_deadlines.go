package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/protobuf/proto"
)

type deadlineCursor struct {
	label     string
	closeOnly bool
	token     []byte
}

// Observe the SDK transport sending the specific request before canceling it.
type deadlineWatch struct{}

func (deadlineWatch) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (deadlineWatch) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (deadlineWatch) HandleConn(context.Context, stats.ConnStats) {}
func (deadlineWatch) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if _, ok := event.(*stats.OutPayload); ok {
		if sent, ok := ctx.Value(deadlineWatch{}).(chan struct{}); ok {
			select {
			case sent <- struct{}{}:
			default:
			}
		}
	}
}

func cancelSDKRead(ctx context.Context, service wf.WorkflowServiceClient, req *wf.GetWorkflowExecutionHistoryRequest) error {
	sent := make(chan struct{}, 1)
	wait, cancel := context.WithTimeout(context.WithValue(ctx, deadlineWatch{}, sent), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := service.GetWorkflowExecutionHistory(wait, req)
		done <- err
	}()
	select {
	case <-sent:
	case err := <-done:
		return fmt.Errorf("SDK read finished before send observation: %v", err)
	case <-wait.Done():
		return wait.Err()
	}
	select {
	case err := <-done:
		return fmt.Errorf("SDK read finished before cancellation: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	cancel()
	err := <-done
	if serviceerror.ToStatus(err).Code() != codes.Canceled {
		return fmt.Errorf("expected SDK cancellation, got %T %v", err, err)
	}
	fmt.Printf("gateway-sdk-cancel type=%T code=%s\n", err, serviceerror.ToStatus(err).Code())
	return nil
}

func (r *gatewayHistoryRun) interruptHTTP(ctx context.Context, c deadlineCursor, mode string, explicit bool) error {
	wait, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	start := time.Now()
	poll, err := r.beginPoll(wait, c.token, c.closeOnly, mode)
	if err != nil {
		return err
	}
	want := context.DeadlineExceeded
	if explicit {
		select {
		case result := <-poll:
			return fmt.Errorf("%s HTTP completed before cancel: %v", c.label, result.err)
		case <-time.After(200 * time.Millisecond):
		}
		cancel()
		want = context.Canceled
	}
	result := <-poll
	if !errors.Is(result.err, want) || result.page != nil {
		return fmt.Errorf("%s HTTP expected %v, got %v", c.label, want, result.err)
	}
	fmt.Printf("gateway-interrupt %s HTTP=%v elapsed-ms=%d\n", c.label, want, time.Since(start).Milliseconds())
	return nil
}

func checkGatewayTimeoutHeader(ctx context.Context, raw, host string, want int) error {
	req, err := http.NewRequestWithContext(ctx, "GET", "http://127.0.0.1:7243/api/v1/namespaces/temporal-system", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Grpc-Timeout", raw)
	if host != "" {
		req.Host = host
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var body struct {
		Code          int
		Message       string
		NamespaceInfo struct{ Name string }
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&body); err != nil {
		return err
	}
	if resp.StatusCode != want || (want == 400 && (body.Code != 3 || body.Message != "invalid grpc-timeout: "+raw)) ||
		(want == 200 && body.NamespaceInfo.Name != "temporal-system") || (want == 403 && body.Code != 7) {
		return fmt.Errorf("Grpc-Timeout %q host %q: HTTP %d body %+v", raw, host, resp.StatusCode, body)
	}
	return nil
}

func (r *gatewayHistoryRun) deadlineChecks(ctx context.Context, options client.Options, frontend string, prefix []*historypb.HistoryEvent, full, closeToken []byte) ([]deadlineCursor, error) {
	for _, value := range []string{"1", "m", "1s", "2ms", "1.5S", "9223372036854775808n"} {
		if err := checkGatewayTimeoutHeader(ctx, value, "", 400); err != nil {
			return nil, err
		}
	}
	for _, value := range []string{"", "0S", "1H", "1M", "+3S", "2500m", "2500000u", "2500000000n"} {
		if err := checkGatewayTimeoutHeader(ctx, value, "", 200); err != nil {
			return nil, err
		}
	}
	if err := checkGatewayTimeoutHeader(ctx, "bad", "outside.test", 403); err != nil {
		return nil, err
	}
	for _, header := range []string{"", "0S"} {
		start := time.Now()
		page, err := r.fetchTimed(ctx, nil, true, "", header)
		if err != nil {
			return nil, err
		}
		elapsed := time.Since(start)
		if len(page.GetHistory().GetEvents()) != 0 || len(page.NextPageToken) != 0 || elapsed < 3*time.Second || elapsed > 7*time.Second {
			return nil, fmt.Errorf("unexpected close-only timeout for header %q after %v", header, elapsed)
		}
		fmt.Printf("gateway-timeout frontend=%s header=%q elapsed-ms=%d empty=true token=false\n", frontend, header, elapsed.Milliseconds())
	}
	fmt.Printf("gateway-timeout frontend=%s malformed=6 valid=8 host-denied=1\n", frontend)
	options.ConnectionOptions.DialOptions = []grpc.DialOption{grpc.WithStatsHandler(deadlineWatch{})}
	sdk, err := client.DialContext(ctx, options)
	if err != nil {
		return nil, err
	}
	defer sdk.Close()
	service := sdk.WorkflowService()
	var saved []deadlineCursor
	for _, c := range []deadlineCursor{
		{"saved-full", false, full},
		{"saved-close", true, closeToken},
		{"fresh-close", true, nil},
		{"fresh-full", false, nil},
	} {
		mode := ""
		if len(c.token) != 0 {
			mode = "true"
		}
		filter := enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT
		if c.closeOnly {
			filter = enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT
		}
		req := &wf.GetWorkflowExecutionHistoryRequest{
			Namespace: gatewayHistoryNamespace, Execution: &commonpb.WorkflowExecution{WorkflowId: r.id, RunId: r.run},
			MaximumPageSize: 100, NextPageToken: c.token, HistoryEventFilterType: filter, WaitNewEvent: mode == "true",
		}
		blocking := c.closeOnly || len(c.token) != 0
		if blocking {
			if err := r.interruptHTTP(ctx, c, mode, false); err != nil {
				return nil, err
			}
			if err := r.interruptHTTP(ctx, c, mode, true); err != nil {
				return nil, err
			}
			if err := cancelSDKRead(ctx, service, req); err != nil {
				return nil, fmt.Errorf("%s: %w", c.label, err)
			}
			fmt.Printf("gateway-interrupt %s SDK=canceled after-send=true\n", c.label)
		}
		for _, transport := range []string{"sdk", "http-header"} {
			start := time.Now()
			var page *wf.GetWorkflowExecutionHistoryResponse
			if transport == "sdk" {
				short, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
				page, err = service.GetWorkflowExecutionHistory(short, req)
				cancel()
			} else {
				// Allow the client to observe a server that ignores Grpc-Timeout.
				outer, cancel := context.WithTimeout(ctx, 7*time.Second)
				page, err = r.fetchTimed(outer, c.token, c.closeOnly, mode, "2500m")
				cancel()
			}
			elapsed := time.Since(start)
			if err != nil {
				return nil, fmt.Errorf("%s %s after %v: %w", transport, c.label, elapsed, err)
			}
			got := page.GetHistory().GetEvents()
			fmt.Printf("gateway-deadline frontend=%s transport=%s read=%s elapsed-ms=%d events=%d cursor=%t\n", frontend, transport, c.label, elapsed.Milliseconds(), len(got), len(page.NextPageToken) > 0)
			if len(page.NextPageToken) > 0 != (len(c.token) > 0) {
				return nil, fmt.Errorf("%s %s unexpected continuation", transport, c.label)
			}
			if blocking {
				if len(got) != 0 || elapsed < time.Second || elapsed >= 2250*time.Millisecond {
					return nil, fmt.Errorf("%s %s expected buffered timeout around 1500ms, got %v", transport, c.label, elapsed)
				}
			} else if elapsed >= 2500*time.Millisecond || !proto.Equal(page.History, &historypb.History{Events: prefix}) {
				return nil, fmt.Errorf("%s fresh full history differs from SDK prefix", transport)
			}
			if len(page.NextPageToken) != 0 {
				saved = append(saved, deadlineCursor{transport + "-" + c.label, c.closeOnly, page.NextPageToken})
			}
		}
	}
	return saved, nil
}

func (r *gatewayHistoryRun) verifyDeadlineCursor(ctx context.Context, saved deadlineCursor, offset int) error {
	page, err := r.fetch(ctx, saved.token, saved.closeOnly, "true")
	if err != nil {
		return err
	}
	if saved.closeOnly {
		offset = len(r.events) - 1
	}
	want := r.events[offset:]
	if len(page.NextPageToken) != 0 || !proto.Equal(page.History, &historypb.History{Events: want}) {
		return fmt.Errorf("%s post-closure replay differs from SDK", saved.label)
	}
	fmt.Printf("gateway-deadline replay=%s events=%d terminal=true\n", saved.label, len(want))
	return nil
}
