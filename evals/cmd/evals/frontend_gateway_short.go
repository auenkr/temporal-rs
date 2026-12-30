package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"
	historypb "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func (r *gatewayHistoryRun) shortHistory(ctx context.Context, prefix []*historypb.HistoryEvent, full, closeToken []byte) ([]deadlineCursor, error) {
	var saved []deadlineCursor
	for _, timeout := range []string{"250m", "750m"} {
		for _, c := range []deadlineCursor{
			{"saved-full", false, full},
			{"saved-close", true, closeToken},
			{"fresh-close", true, nil},
			{"fresh-full", false, nil},
		} {
			wait := ""
			if len(c.token) > 0 {
				wait = "true"
			}
			start := time.Now()
			page, err := r.fetchTimed(ctx, c.token, c.closeOnly, wait, timeout)
			if err != nil {
				return nil, fmt.Errorf("short %s %s: %w", timeout, c.label, err)
			}
			elapsed := time.Since(start)
			var want []*historypb.HistoryEvent
			if c.label == "fresh-full" {
				want = prefix
			}
			events := page.GetHistory().GetEvents()
			fmt.Printf("gateway-short timeout=%s read=%s HTTP=200 elapsed-ms=%d events=%d cursor=%t\n", timeout, c.label, elapsed.Milliseconds(), len(events), len(page.NextPageToken) > 0)
			if elapsed >= 200*time.Millisecond || !proto.Equal(&historypb.History{Events: events}, &historypb.History{Events: want}) || (len(c.token) > 0) != (len(page.NextPageToken) > 0) {
				return nil, fmt.Errorf("unexpected short history response %s %s", timeout, c.label)
			}
			if len(page.NextPageToken) > 0 {
				saved = append(saved, deadlineCursor{"short-" + timeout + "-" + c.label, c.closeOnly, page.NextPageToken})
			}
		}
	}
	return saved, nil
}

func gatewayQueryTarget(ctx workflow.Context) (string, error) {
	if err := workflow.SetQueryHandler(ctx, "state", func() (string, error) { return "ready", nil }); err != nil {
		return "", err
	}
	var value string
	workflow.GetSignalChannel(ctx, "finish").Receive(ctx, &value)
	return value, nil
}

func queryThroughGateway(ctx context.Context, id, run, timeout string) (int, []byte, error) {
	path := "http://127.0.0.1:7243/api/v1/namespaces/" + gatewayHistoryNamespace + "/workflows/" + id + "/query/state?noPayloadShorthand"
	body, err := json.Marshal(map[string]any{"execution": map[string]string{"runId": run}})
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if timeout != "" {
		req.Header.Set("Grpc-Timeout", timeout)
	}
	resp, err := (&http.Client{Timeout: 8 * time.Second}).Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	return resp.StatusCode, data, err
}

func gatewayQueryExpiry(ctx context.Context, sdk client.Client, frontend string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	id := uuid.NewString()
	options := client.StartWorkflowOptions{ID: id, TaskQueue: "query-" + id, WorkflowExecutionTimeout: time.Minute}
	run, err := sdk.ExecuteWorkflow(ctx, options, gatewayQueryTarget)
	if err != nil {
		return err
	}
	// The task queue has no poller until all HTTP calls have expired.
	const expectedBody = `{"code":4,"message":"query timed out before a worker could process it"}`
	mismatch := gatewayWireDeadline(ctx, sdk, id, run.GetRunID())
	for attempt := 0; attempt < 8; attempt++ {
		timeout := []time.Duration{250 * time.Millisecond, 750 * time.Millisecond}[attempt%2]
		header := fmt.Sprintf("%dm", timeout.Milliseconds())
		start := time.Now()
		code, body, err := queryThroughGateway(ctx, id, run.GetRunID(), header)
		elapsed := time.Since(start)
		if err != nil {
			return err
		}
		var result struct {
			Code    int
			Message string
		}
		if err := json.Unmarshal(body, &result); err != nil {
			return fmt.Errorf("query timeout HTTP %d: %w", code, err)
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, body); err != nil {
			return err
		}
		fmt.Printf("gateway-query frontend=%s timeout=%s attempt=%d HTTP=%d code=%d body=%s elapsed-ms=%d\n", frontend, header, attempt/2+1, code, result.Code, compact.String(), elapsed.Milliseconds())
		if compact.String() != expectedBody && mismatch == nil {
			mismatch = fmt.Errorf("query %s returned %s, want %s", header, compact.String(), expectedBody)
		}
		if code != 504 || result.Code != 4 || result.Message == "" || elapsed < timeout-100*time.Millisecond || elapsed > timeout+time.Second {
			mismatch = errors.Join(mismatch, fmt.Errorf("unexpected query timeout HTTP %d: %s", code, body))
		}
	}
	w := worker.New(sdk, options.TaskQueue, worker.Options{})
	w.RegisterWorkflow(gatewayQueryTarget)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	value, err := sdk.QueryWorkflow(ctx, id, run.GetRunID(), "state")
	if err != nil {
		return err
	}
	var expected string
	if err := value.Get(&expected); err != nil || expected != "ready" {
		return fmt.Errorf("SDK query returned %q: %v", expected, err)
	}
	for _, header := range []string{"", "2500m"} {
		code, body, err := queryThroughGateway(ctx, id, run.GetRunID(), header)
		if err != nil {
			return err
		}
		response := new(wf.QueryWorkflowResponse)
		if err := protojson.Unmarshal(body, response); err != nil || code != 200 {
			return fmt.Errorf("query recovery HTTP %d: %.256s (%v)", code, body, err)
		}
		var got string
		if err := converter.GetDefaultDataConverter().FromPayloads(response.QueryResult, &got); err != nil || got != expected {
			return fmt.Errorf("HTTP query returned %q: %v", got, err)
		}
	}
	if err := sdk.SignalWorkflow(ctx, id, run.GetRunID(), "finish", "done"); err != nil {
		return err
	}
	var result string
	if err := run.Get(ctx, &result); err != nil || result != "done" {
		return fmt.Errorf("query target result %q: %v", result, err)
	}
	fmt.Printf("gateway-query recovery frontend=%s run=%s SDK=ready HTTP=ready,ready result=done\n", frontend, run.GetRunID())
	return mismatch
}
