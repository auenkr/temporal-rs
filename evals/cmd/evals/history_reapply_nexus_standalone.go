package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	nexus "go.temporal.io/api/nexus/v1"
	operator "go.temporal.io/api/operatorservice/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Standalone operations have a current CHASM pointer and no workflow history.
// Compare the persisted execution and every node across each ownership change.
func standaloneCancelRow(ctx context.Context, db *workerCluster, run string) (int64, string, error) {
	key := uuid.MustParse(run)
	raw, err := db.sql(ctx, fmt.Sprintf(`SELECT s.range_id,e.db_record_version,e.next_event_id,encode(e.data,'hex'),encode(e.state,'hex'),to_jsonb(c),
 (SELECT json_agg(to_jsonb(n) ORDER BY n.chasm_path) FROM chasm_node_maps n WHERE n.run_id=e.run_id)
 FROM current_chasm_executions c JOIN executions e ON (e.shard_id,e.namespace_id,e.workflow_id,e.run_id)=(c.shard_id,c.namespace_id,c.business_id,c.run_id)
 JOIN shards s ON s.shard_id=e.shard_id WHERE e.run_id=decode('%x','hex')`, key[:]))
	if err != nil {
		return 0, "", err
	}
	epoch, row, ok := strings.Cut(raw, "|")
	var n int64
	if _, err := fmt.Sscan(epoch, &n); err != nil || !ok || strings.HasSuffix(row, "|") {
		return 0, "", fmt.Errorf("missing standalone execution or nodes run=%s", run)
	}
	return n, row, nil
}

func standaloneCancelCase(suite context.Context, active *restoreCluster, db *workerCluster, ns, target, phase string) error {
	ctx, stop := context.WithTimeout(suite, time.Minute)
	defer stop()
	api := active.workflow
	worker := smokeStartRequest(ns)
	endpoint, id := worker.TaskQueue.Name, uuid.NewString()
	_, err := operator.NewOperatorServiceClient(active.conn).CreateNexusEndpoint(ctx, &operator.CreateNexusEndpointRequest{
		Spec: &nexus.EndpointSpec{Name: endpoint, Target: &nexus.EndpointTarget{Variant: &nexus.EndpointTarget_Worker_{
			Worker: &nexus.EndpointTarget_Worker{Namespace: ns, TaskQueue: endpoint},
		}}},
	})
	if err != nil {
		return err
	}
	started, err := api.StartNexusOperationExecution(ctx, &wf.StartNexusOperationExecutionRequest{
		Namespace: ns, OperationId: id, RequestId: uuid.NewString(), Endpoint: endpoint,
		Service: "Eval", Operation: "Standalone", ScheduleToCloseTimeout: durationpb.New(2 * time.Minute),
	})
	if err != nil || !started.GetStarted() || started.GetRunId() == "" {
		return fmt.Errorf("start standalone: %v %v", started, err)
	}
	run := started.RunId
	poll := func(call context.Context) (*wf.PollNexusTaskQueueResponse, error) {
		return api.PollNexusTaskQueue(call, &wf.PollNexusTaskQueueRequest{Namespace: ns, TaskQueue: worker.TaskQueue, Identity: worker.Identity})
	}
	ack := func(job *wf.PollNexusTaskQueueResponse, response *nexus.Response) error {
		_, err := api.RespondNexusTaskCompleted(ctx, &wf.RespondNexusTaskCompletedRequest{
			Namespace: ns, Identity: worker.Identity, TaskToken: job.TaskToken, PollerGroupId: job.PollerGroupId, Response: response,
		})
		return err
	}
	job, err := poll(ctx)
	start := job.GetRequest().GetStartOperation()
	if err != nil || start.GetService() != "Eval" || start.GetOperation() != "Standalone" || len(job.GetTaskToken()) == 0 {
		return fmt.Errorf("expected standalone start: %v", err)
	}
	var callback string
	for key, value := range start.CallbackHeader {
		if strings.EqualFold(key, "Temporal-Callback-Token") {
			callback = value
		}
	}
	if callback == "" {
		return fmt.Errorf("missing callback token")
	}
	const token = "standalone-token"
	const reason = "cancel original request"
	requestID := uuid.NewString()
	cancel := func(rid, reqID, why, want string) error {
		_, err := api.RequestCancelNexusOperationExecution(ctx, &wf.RequestCancelNexusOperationExecutionRequest{
			Namespace: ns, OperationId: id, RunId: rid, Identity: worker.Identity, RequestId: reqID, Reason: why,
		})
		if want == "" {
			return err
		}
		if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != want {
			return fmt.Errorf("expected FailedPrecondition %q, got %v", want, err)
		}
		return nil
	}
	if phase == "before" {
		// The worker has the start request but has not returned its operation token.
		if err := cancel(run, requestID, reason, ""); err != nil {
			return fmt.Errorf("before acceptance: %w", err)
		}
		if err := cancel("", requestID, "ignored", ""); err != nil {
			return fmt.Errorf("repeat before acceptance: %w", err)
		}
	}
	if err := ack(job, &nexus.Response{Variant: &nexus.Response_StartOperation{StartOperation: &nexus.StartOperationResponse{
		Variant: &nexus.StartOperationResponse_AsyncSuccess{AsyncSuccess: &nexus.StartOperationResponse_Async{OperationToken: token}},
	}}}); err != nil {
		return err
	}
	describe := func(call context.Context, rid string, closed, accepted bool) error {
		desc, err := api.DescribeNexusOperationExecution(call, &wf.DescribeNexusOperationExecutionRequest{
			Namespace: ns, OperationId: id, RunId: rid, IncludeOutcome: true,
		})
		info := desc.GetInfo()
		if err != nil || desc.GetRunId() != run || info.GetOperationId() != id || info.GetOperationToken() != token {
			return fmt.Errorf("standalone identity run=%s tokenPresent=%t: %v", desc.GetRunId(), info.GetOperationToken() != "", err)
		}
		if closed {
			if info.GetStatus() != enums.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED || string(desc.GetResult().GetData()) != "done" {
				return fmt.Errorf("terminal status=%s result=%v", info.GetStatus(), desc.GetResult())
			}
		} else if info.GetStatus() != enums.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("unexpected status %s", info.GetStatus())
		}
		ci := info.GetCancellationInfo()
		if accepted && (ci.GetAttempt() != 1 || ci.GetState() != enums.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED || ci.GetReason() != reason || ci.GetLastAttemptCompleteTime() == nil) {
			return fmt.Errorf("unexpected cancellation info %v", ci)
		}
		if phase == "late" && ci != nil {
			return fmt.Errorf("unexpected cancellation on late control")
		}
		return nil
	}
	if err := awaitRestoreFor(ctx, 10*time.Second, "Standalone token accepted", func(call context.Context) error {
		return describe(call, run, false, false)
	}); err != nil {
		return err
	}
	accepted := phase != "late"
	if accepted {
		if phase != "before" {
			if err := cancel(run, requestID, reason, ""); err != nil {
				return fmt.Errorf("after acceptance: %w", err)
			}
		}
		job, err := poll(ctx)
		c := job.GetRequest().GetCancelOperation()
		if err != nil || c.GetOperationToken() != token || c.GetService() != "Eval" || c.GetOperation() != "Standalone" || len(job.GetTaskToken()) == 0 {
			return fmt.Errorf("expected cancellation task: %v", err)
		}
		if err := ack(job, &nexus.Response{Variant: &nexus.Response_CancelOperation{CancelOperation: &nexus.CancelOperationResponse{}}}); err != nil {
			return err
		}
		if err := awaitRestoreFor(ctx, 10*time.Second, "Standalone cancellation acknowledged", func(call context.Context) error {
			return describe(call, run, false, true)
		}); err != nil {
			return err
		}
	}
	replay := func(closed bool) error {
		for _, rid := range []string{run, ""} {
			if accepted {
				if err := cancel(rid, requestID, "ignored", ""); err != nil {
					return fmt.Errorf("same-ID replay closed=%t: %w", closed, err)
				}
			}
			want := "cancellation already requested with request ID " + requestID
			if closed {
				want = "operation already completed"
			}
			_, before, err := standaloneCancelRow(ctx, db, run)
			if err != nil {
				return err
			}
			if err := cancel(rid, uuid.NewString(), "different", want); err != nil {
				return err
			}
			_, after, err := standaloneCancelRow(ctx, db, run)
			if err != nil || before != after {
				return fmt.Errorf("rejected cancellation changed SQL state: %v", err)
			}
			if err := describe(ctx, rid, closed, accepted); err != nil {
				return err
			}
		}
		return nil
	}
	swap := func(closed bool) error {
		epoch, before, err := standaloneCancelRow(ctx, db, run)
		if err != nil {
			return err
		}
		from := "GO_SERVER"
		if target == from {
			from = "RUST_SERVER"
		}
		old := active.peers[0]
		if _, err := verifyBinary(old.Process.Pid, os.Getenv(from)); err != nil {
			return err
		}
		if err := stopRestoreServer(old); err != nil {
			return err
		}
		active.peers[0] = nil
		next, err := active.launch(suite, os.Getenv(target), "standalone-"+phase+target, "history")
		if err != nil {
			return err
		}
		active.peers[0] = next
		if err := awaitRestoreFor(ctx, 20*time.Second, "Standalone takeover "+target, func(call context.Context) error {
			return describe(call, run, closed, accepted)
		}); err != nil {
			return err
		}
		if _, err := verifyBinary(next.Process.Pid, os.Getenv(target)); err != nil {
			return err
		}
		current, after, err := standaloneCancelRow(ctx, db, run)
		if err != nil || current <= epoch || next.Process.Pid == old.Process.Pid || before != after {
			return fmt.Errorf("standalone swap epoch=%d->%d unchanged=%t: %v", epoch, current, before == after, err)
		}
		return nil
	}
	if accepted {
		if err := replay(false); err != nil {
			return err
		}
	}
	if phase == "before" || phase == "after" {
		if err := swap(false); err != nil {
			return err
		}
		if err := replay(false); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/namespaces/%s/nexus/callback", active.httpPort, url.PathEscape(ns)), strings.NewReader("done"))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Nexus-Operation-State", "succeeded")
	req.Header.Set("Nexus-Operation-Token", token)
	req.Header.Set("Temporal-Callback-Token", callback)
	local := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := local.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("terminal callback HTTP %d", resp.StatusCode)
	}
	if err := replay(true); err != nil {
		return err
	}
	if phase == "closed" || phase == "late" {
		if err := swap(true); err != nil {
			return err
		}
		if err := replay(true); err != nil {
			return err
		}
	}
	idle, cancelPoll := context.WithTimeout(ctx, 20*time.Second)
	window := time.AfterFunc(2*time.Second, cancelPoll)
	extra, err := poll(idle)
	early := window.Stop()
	cancelPoll()
	if early || ctx.Err() != nil || status.Code(err) != codes.Canceled || extra.GetRequest() != nil || len(extra.GetTaskToken()) != 0 {
		return fmt.Errorf("expected idle private Nexus queue: %v", err)
	}
	return nil
}
