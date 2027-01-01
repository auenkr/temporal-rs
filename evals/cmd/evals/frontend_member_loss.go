package main

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type memberLoss struct {
	path  string
	side  int
	after bool
	reply proto.Message
	done  chan error
}

// Buffer a successful unary reply entirely inside the proxy. Only the
// observer decodes it. The application receives no upstream headers or body.
func (f *memberLoss) interrupt(w http.ResponseWriter, r *http.Request, side int, proxy http.Handler, routed *atomic.Int64) {
	var err error
	if side != f.side || r.URL.Path != f.path {
		err = fmt.Errorf("unexpected route %d %s", side, r.URL.Path)
	} else if f.after {
		routed.Add(1)
		capture := httptest.NewRecorder()
		proxy.ServeHTTP(capture, r)
		res := capture.Result()
		defer res.Body.Close()
		frame := capture.Body.Bytes()
		if res.StatusCode != 200 || res.Trailer.Get("Grpc-Status") != "0" || len(frame) < 5 || frame[0] != 0 || int(binary.BigEndian.Uint32(frame[1:5])) != len(frame)-5 {
			err = fmt.Errorf("expected unary success, HTTP %d trailers %v bytes %d", res.StatusCode, res.Trailer, len(frame))
		} else {
			err = proto.Unmarshal(frame[5:], f.reply)
		}
	}
	f.done <- err
	w.Header().Set("Content-Type", "application/grpc")
	w.Header().Set("Grpc-Status", "14")
	w.Header().Set("Grpc-Message", "fixture interruption")
	w.WriteHeader(http.StatusOK)
}

func (b *memberBalancer) interruptedCall(ctx context.Context, side int, after bool, method string, req, reply proto.Message, observe func(proto.Message) error) error {
	path := "/temporal.api.workflowservice.v1.WorkflowService/" + method
	fault := &memberLoss{path: path, side: side, after: after, reply: proto.Clone(reply), done: make(chan error, 1)}
	before := b.counts()
	b.next.Store(uint64(side))
	b.loss.Store(fault)
	err := b.conn.Invoke(ctx, path, req, reply)
	if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "fixture interruption" || proto.Size(reply) != 0 {
		return fmt.Errorf("%s expected withheld result: %v %v", method, reply, err)
	}
	if err := <-fault.done; err != nil {
		return err
	}
	if after {
		before[side]++
	}
	if b.counts() != before {
		return fmt.Errorf("unexpected dispatch count for %s", method)
	}
	if err := observe(fault.reply); err != nil {
		return fmt.Errorf("before %s retry: %w", method, err)
	}
	// The retry carries the identical caller message, including its original
	// request ID. No observer-only run ID is supplied to the client.
	if err := b.conn.Invoke(ctx, path, req, reply); err != nil {
		return err
	}
	before[1-side]++
	if b.counts() != before || after && !proto.Equal(reply, fault.reply) {
		return fmt.Errorf("%s retry routes %v want %v response %v withheld %v", method, b.counts(), before, reply, fault.reply)
	}
	again := reply.ProtoReflect().New().Interface()
	if err := b.conn.Invoke(ctx, path, req, again); err != nil || !proto.Equal(again, reply) {
		return fmt.Errorf("%s replay %v vs %v: %v", method, again, reply, err)
	}
	return nil
}

func (b *memberBalancer) verifyInterruptions(ctx context.Context, ns string) error {
	db, err := memberFixtureDB()
	if err != nil {
		return err
	}
	defer db.Close()
	api := wf.NewWorkflowServiceClient(b.conn)
	desc, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	if err != nil {
		return err
	}
	nsID := uuid.MustParse(desc.GetNamespaceInfo().GetId())
	for side := range 2 {
		for _, after := range []bool{false, true} {
			for _, sws := range []bool{false, true} {
				if err := b.interruptionCase(ctx, db, nsID, ns, side, after, sws); err != nil {
					return fmt.Errorf("side=%d after=%t sws=%t: %w", side, after, sws, err)
				}
			}
		}
	}
	return nil
}

func (b *memberBalancer) interruptionCase(ctx context.Context, db *sql.DB, nsID uuid.UUID, ns string, side int, after, sws bool) error {
	api := wf.NewWorkflowServiceClient(b.conn)
	start := smokeStartRequest(ns)
	method := "StartWorkflowExecution"
	var req, reply proto.Message = start, &wf.StartWorkflowExecutionResponse{}
	initial := 2
	if sws {
		method = "SignalWithStartWorkflowExecution"
		req = &wf.SignalWithStartWorkflowExecutionRequest{
			Namespace: ns, WorkflowId: start.WorkflowId, RequestId: start.RequestId, WorkflowType: start.WorkflowType,
			TaskQueue: start.TaskQueue, Identity: start.Identity, SignalName: "create", WorkflowExecutionTimeout: start.WorkflowExecutionTimeout,
		}
		reply = &wf.SignalWithStartWorkflowExecutionResponse{}
		initial++
	}
	check := interruptionRows(ctx, db, nsID, start)
	return b.manualInterruption(ctx, api, start, method, req, reply, initial, side, after, sws, check)
}

type checkInterruption func(string, int, bool) error

func interruptionRows(ctx context.Context, db *sql.DB, nsID uuid.UUID, start *wf.StartWorkflowExecutionRequest) checkInterruption {
	return func(runID string, events int, closed bool) error {
		query := memberSQL(`SELECT e.run_id,c.run_id,e.next_event_id,c.create_request_id,c.status FROM executions e
			LEFT JOIN current_executions c USING (shard_id,namespace_id,workflow_id)
			WHERE e.namespace_id=? AND e.workflow_id=?`)
		rows, err := db.QueryContext(ctx, query, nsID[:], start.WorkflowId)
		if err != nil {
			return err
		}
		defer rows.Close()
		count := 0
		for rows.Next() {
			var raw, current []byte
			var next, state int
			var key string
			if err := rows.Scan(&raw, &current, &next, &key, &state); err != nil {
				return err
			}
			id, err := uuid.FromBytes(raw)
			if err != nil || string(raw) != string(current) || id.String() != runID || key != start.RequestId || next != events+1 || closed != (state == int(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED)) {
				return fmt.Errorf("unexpected stored run=%s request=%s next=%d state=%d", id, key, next, state)
			}
			count++
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if events == 0 && count != 0 || events > 0 && count != 1 {
			return fmt.Errorf("expected run %q got %d rows", runID, count)
		}
		return nil
	}
}

func (b *memberBalancer) manualInterruption(ctx context.Context, api wf.WorkflowServiceClient, start *wf.StartWorkflowExecutionRequest, method string, req, reply proto.Message, initial, side int, after, sws bool, check checkInterruption) error {
	ns := start.Namespace
	type startResult interface {
		GetRunId() string
		GetFirstExecutionRunId() string
		GetStarted() bool
	}
	if err := b.interruptedCall(ctx, side, after, method, req, reply, func(hidden proto.Message) error {
		if !after {
			return check("", 0, false)
		}
		return check(hidden.(startResult).GetRunId(), initial, false)
	}); err != nil {
		return err
	}
	result := reply.(startResult)
	run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: result.GetRunId()}
	if run.RunId == "" || run.RunId != result.GetFirstExecutionRunId() || !result.GetStarted() {
		return fmt.Errorf("unexpected start result %v", reply)
	}
	if err := check(run.RunId, initial, false); err != nil {
		return err
	}
	signal := &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: &common.WorkflowExecution{WorkflowId: start.WorkflowId}, RequestId: uuid.NewString(), SignalName: "followup", Identity: start.Identity}
	resp := &wf.SignalWorkflowExecutionResponse{}
	if err := b.interruptedCall(ctx, side, after, "SignalWorkflowExecution", signal, resp, func(hidden proto.Message) error {
		if after {
			return check(run.RunId, initial+1, false)
		}
		return check(run.RunId, initial, false)
	}); err != nil {
		return err
	}
	link := resp.GetLink().GetWorkflowEvent()
	if link.GetRunId() != run.RunId || link.GetRequestIdRef().GetRequestId() != signal.RequestId {
		return fmt.Errorf("unexpected signal link %v", link)
	}
	if err := finishInterruption(ctx, api, start, signal, run, initial, sws, check); err != nil {
		return err
	}
	fmt.Printf("Interrupted %s first=%d after=%t run=%s events=%d rows=1\n", method, side, after, run.RunId, initial+4)
	return nil
}

func finishInterruption(ctx context.Context, api wf.WorkflowServiceClient, start *wf.StartWorkflowExecutionRequest, signal *wf.SignalWorkflowExecutionRequest, run *common.WorkflowExecution, initial int, sws bool, check checkInterruption) error {
	ns := start.Namespace
	if err := gapWorkflowTask(ctx, api, ns, start.TaskQueue, run, nil, int64(initial+2), false); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, api, ns, run)
	if err != nil || len(h.GetEvents()) != initial+4 {
		return fmt.Errorf("unexpected history size %d: %v", len(h.GetEvents()), err)
	}
	want := []enums.EventType{enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED}
	if sws {
		want = append(want, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
	}
	want = append(want, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
	for i, e := range h.Events {
		if e.EventId != int64(i+1) || e.EventType != want[i] {
			return fmt.Errorf("unexpected event %v", e)
		}
		if s := e.GetWorkflowExecutionSignaledEventAttributes(); s != nil {
			name, key := signal.SignalName, signal.RequestId
			if i == 1 {
				name, key = "create", start.RequestId
			}
			if s.SignalName != name || s.RequestId != key {
				return fmt.Errorf("unexpected signal %v", s)
			}
		}
	}
	other, err := fullLocalHistory(ctx, api, ns, signal.WorkflowExecution)
	if err != nil || !proto.Equal(h, other) {
		return fmt.Errorf("current history differs from explicit run: %v", err)
	}
	if err := check(run.RunId, len(want), true); err != nil {
		return err
	}
	return nil
}
