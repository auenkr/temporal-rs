package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
)

const sdkStartPath = "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution"
const sdkSWSPath = "/temporal.api.workflowservice.v1.WorkflowService/SignalWithStartWorkflowExecution"
const sdkSignalPath = "/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution"

// The SDK owns request construction, IDs, retries and backoff. The proxy
// observes only this one application method and never initiates a retry.
type sdkLoss struct {
	path, mode string
	mu         sync.Mutex
	sides      []int
	id, run    string
	createID   string
	err        error
	beforeLoss func() error
}

func sdkFrame(data []byte, encoding string, dst proto.Message) error {
	if len(data) < 5 || int(binary.BigEndian.Uint32(data[1:5])) != len(data)-5 {
		return fmt.Errorf("invalid unary frame length %d", len(data))
	}
	payload := data[5:]
	if data[0] != 0 {
		if data[0] != 1 || encoding != "gzip" {
			return fmt.Errorf("unsupported frame compression %d %q", data[0], encoding)
		}
		reader, err := gzip.NewReader(bytes.NewReader(payload))
		if err != nil {
			return err
		}
		defer reader.Close()
		payload, err = io.ReadAll(io.LimitReader(reader, 1<<20))
		if err != nil {
			return err
		}
	}
	return proto.Unmarshal(payload, dst)
}

func (f *sdkLoss) forward(w http.ResponseWriter, r *http.Request, side int, proxy http.Handler) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var req, reply proto.Message
	switch f.path {
	case sdkStartPath:
		req, reply = &wf.StartWorkflowExecutionRequest{}, &wf.StartWorkflowExecutionResponse{}
	case sdkSWSPath:
		req, reply = &wf.SignalWithStartWorkflowExecutionRequest{}, &wf.SignalWithStartWorkflowExecutionResponse{}
	case sdkSignalPath:
		req, reply = &wf.SignalWorkflowExecutionRequest{}, &wf.SignalWorkflowExecutionResponse{}
	case sdkUpdatePath:
		req, reply = &wf.UpdateWorkflowExecutionRequest{}, &wf.UpdateWorkflowExecutionResponse{}
	case sdkMultiPath:
		req, reply = &wf.ExecuteMultiOperationRequest{}, &wf.ExecuteMultiOperationResponse{}
	case sdkPollPath:
		req, reply = &wf.PollWorkflowExecutionUpdateRequest{}, &wf.PollWorkflowExecutionUpdateResponse{}
	}
	data, err := io.ReadAll(r.Body)
	if err == nil {
		err = sdkFrame(data, r.Header.Get("Grpc-Encoding"), req)
	}
	if err != nil {
		f.err = err
		http.Error(w, "invalid fixture request", 400)
		return
	}
	var id string
	switch v := req.(type) {
	case *wf.UpdateWorkflowExecutionRequest:
		id = v.GetRequest().GetMeta().GetUpdateId()
	case *wf.ExecuteMultiOperationRequest:
		if len(v.Operations) == 2 {
			id = v.Operations[1].GetUpdateWorkflow().GetRequest().GetMeta().GetUpdateId()
			key := v.Operations[0].GetStartWorkflow().GetRequestId()
			if key == "" || len(f.sides) > 0 && f.createID != key {
				f.err = fmt.Errorf("multi-operation start ID changed %q -> %q", f.createID, key)
			}
			f.createID = key
		}
	case *wf.PollWorkflowExecutionUpdateRequest:
		id = v.GetUpdateRef().GetUpdateId()
	default:
		id = req.(interface{ GetRequestId() string }).GetRequestId()
	}
	if id == "" || len(f.sides) > 0 && id != f.id {
		f.err = fmt.Errorf("request ID changed %q -> %q", f.id, id)
	}
	f.id = id
	f.sides = append(f.sides, side)
	r.Body = io.NopCloser(bytes.NewReader(data))
	if len(f.sides) > 1 && f.mode != "deadline" {
		proxy.ServeHTTP(w, r)
		return
	}
	capture := httptest.NewRecorder()
	proxy.ServeHTTP(capture, r)
	res := capture.Result()
	defer res.Body.Close()
	frame := capture.Body.Bytes()
	encoding := res.Header.Get("Grpc-Encoding")
	if err := sdkFrame(frame, encoding, reply); res.StatusCode != 200 || res.Trailer.Get("Grpc-Status") != "0" || err != nil {
		f.err = fmt.Errorf("expected backend success, HTTP %d trailers %v: %v", res.StatusCode, res.Trailer, err)
		http.Error(w, "fixture capture failed", 400)
		return
	}
	run := ""
	switch s := reply.(type) {
	case *wf.SignalWorkflowExecutionResponse:
		run = s.GetLink().GetWorkflowEvent().GetRunId()
	case *wf.UpdateWorkflowExecutionResponse:
		run = f.acceptedRun(s)
	case *wf.ExecuteMultiOperationResponse:
		if len(s.Responses) == 2 {
			run = f.acceptedRun(s.Responses[1].GetUpdateWorkflow())
			if s.Responses[0].GetStartWorkflow().GetRunId() != run {
				f.err = fmt.Errorf("inconsistent start/update run")
			}
		}
	case *wf.PollWorkflowExecutionUpdateResponse:
		run = s.GetUpdateRef().GetWorkflowExecution().GetRunId()
		if s.GetStage() != enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED || s.GetUpdateRef().GetUpdateId() != id || s.GetOutcome().GetSuccess() == nil {
			f.err = fmt.Errorf("missing completed update %v", s)
		}
	default:
		run = reply.(interface{ GetRunId() string }).GetRunId()
	}
	if run == "" || f.run != "" && f.run != run {
		f.err = fmt.Errorf("unexpected committed run %q -> %q", f.run, run)
	}
	f.run = run
	if f.beforeLoss != nil && f.err == nil {
		f.err = f.beforeLoss()
	}
	w.Header().Set("Content-Type", "application/grpc")
	if f.mode == "partial" || f.mode == "trailers" {
		if encoding != "" {
			w.Header().Set("Grpc-Encoding", encoding)
		}
		if f.mode == "trailers" {
			w.WriteHeader(http.StatusOK)
			if _, err := w.Write(frame); err != nil {
				f.err = err
			}
			w.(http.Flusher).Flush()
			return
		}
		// Deliver the complete frame header but only part of its protobuf,
		// then reset this HTTP/2 stream without sending final gRPC status.
		w.Header().Set("Trailer", "Grpc-Status")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write(frame[:5+(len(frame)-5)/2])
		if err != nil {
			f.err = err
		}
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
	w.Header().Set("Grpc-Status", "14")
	w.Header().Set("Grpc-Message", "fixture withheld SDK reply")
	w.WriteHeader(http.StatusOK)
}

func (b *memberBalancer) sdkCall(ctx context.Context, side int, path, mode string, call func(context.Context) (string, error)) (string, string, string, error) {
	timeout := 12 * time.Second
	if mode == "deadline" {
		timeout = 2 * time.Second
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	f := &sdkLoss{path: path, mode: mode}
	b.next.Store(uint64(side))
	b.sdk.Store(f)
	start := time.Now()
	visible, err := call(callCtx)
	elapsed := time.Since(start)
	b.sdk.Store(nil)
	f.mu.Lock()
	defer f.mu.Unlock()
	outcome := fmt.Sprintf("%T", err)
	fmt.Printf("SDK loss path=%s mode=%s routes=%v id=%s run=%s visible=%s elapsed=%s result=%s err=%v\n", path, mode, f.sides, f.id, f.run, visible, elapsed, outcome, err)
	if f.err != nil || f.id == "" || f.run == "" || len(f.sides) == 0 {
		return "", "", "", fmt.Errorf("SDK observation: %v", f.err)
	}
	for i, actual := range f.sides {
		if actual != (side+i)%2 {
			return "", "", "", fmt.Errorf("unexpected routes %v", f.sides)
		}
	}
	switch mode {
	case "deadline":
		if _, ok := err.(*serviceerror.DeadlineExceeded); !ok || len(f.sides) < 2 || elapsed < timeout-time.Millisecond || elapsed > timeout+time.Second {
			return "", "", "", fmt.Errorf("unexpected bounded SDK retry: %v", err)
		}
	case "partial":
		if _, ok := err.(*serviceerror.Internal); !ok || len(f.sides) != 1 {
			return "", "", "", fmt.Errorf("unexpected truncated SDK response: %v", err)
		}
	case "lost":
		if err != nil || len(f.sides) != 2 || path != sdkSignalPath && visible != f.run {
			return "", "", "", fmt.Errorf("unexpected SDK result %q after %v: %v", visible, f.sides, err)
		}
	}
	return f.id, f.run, outcome, nil
}

func (b *memberBalancer) verifySDKLoss(ctx context.Context, ns string) error {
	sdk, err := client.DialContext(ctx, client.Options{HostPort: b.addr, Namespace: ns})
	if err != nil {
		return err
	}
	defer sdk.Close()
	api := wf.NewWorkflowServiceClient(b.conn)
	desc, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	if err != nil {
		return err
	}
	db, err := memberFixtureDB()
	if err != nil {
		return err
	}
	defer db.Close()
	nsID := uuid.MustParse(desc.GetNamespaceInfo().GetId())
	for _, mode := range []string{"lost", "partial", "deadline"} {
		for _, sws := range []bool{false, true} {
			var baseline [2]string
			for side := range 2 {
				start := smokeStartRequest(ns)
				options := client.StartWorkflowOptions{ID: start.WorkflowId, TaskQueue: start.TaskQueue.Name, WorkflowExecutionTimeout: 2 * time.Minute}
				path, initial := sdkStartPath, 2
				if sws {
					path, initial = sdkSWSPath, 3
				}
				id, runID, outcome, err := b.sdkCall(ctx, side, path, mode, func(call context.Context) (string, error) {
					var run client.WorkflowRun
					var err error
					if sws {
						run, err = sdk.SignalWithStartWorkflow(call, options.ID, "create", "first", options, start.WorkflowType.Name)
					} else {
						run, err = sdk.ExecuteWorkflow(call, options, start.WorkflowType.Name)
					}
					if err != nil {
						return "", err
					}
					return run.GetRunID(), nil
				})
				if err != nil {
					return err
				}
				start.RequestId = id
				check := interruptionRows(ctx, db, nsID, start)
				if err := check(runID, initial, false); err != nil {
					return err
				}
				signalID, target, signalOutcome, err := b.sdkCall(ctx, side, sdkSignalPath, mode, func(call context.Context) (string, error) {
					return "", sdk.SignalWorkflow(call, options.ID, "", "followup", "second")
				})
				if err != nil || target != runID || signalID == id {
					return fmt.Errorf("SDK signal target %q: %v", target, err)
				}
				outcomes := [2]string{outcome, signalOutcome}
				if side == 0 {
					baseline = outcomes
				} else if baseline != outcomes {
					return fmt.Errorf("Go-first %v Rust-first %v", baseline, outcomes)
				}
				run := &common.WorkflowExecution{WorkflowId: options.ID, RunId: runID}
				signal := &wf.SignalWorkflowExecutionRequest{WorkflowExecution: &common.WorkflowExecution{WorkflowId: options.ID}, SignalName: "followup", RequestId: signalID}
				if err := finishInterruption(ctx, api, start, signal, run, initial, sws, check); err != nil {
					return err
				}
				fmt.Printf("SDK persisted mode=%s sws=%t side=%d events=%d rows=1\n", mode, sws, side, initial+4)
			}
		}
	}
	return nil
}
