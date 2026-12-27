package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Seed before opening the trace window. The target process never shares a
// cache with the producer, even in the all-Go control.
func SeedHistoryTime(ctx context.Context, c *cluster.Cluster, impl string) (Scenario, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	const name = "frontend-pause-enabled"
	e, err := SetupNamespace(ctx, c, name)
	if err != nil {
		return Scenario{}, err
	}
	defer e.Close()
	svc := e.Client.WorkflowService()
	ns, err := svc.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return Scenario{}, err
	}
	nsid := ns.GetNamespaceInfo().GetId()
	var probes []timeProbe
	for _, id := range []string{"completed", "ended", "pending"} {
		queue := "no-poller"
		if id == "completed" {
			queue = taskQueue
		}
		started, err := svc.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
			Namespace: name, WorkflowId: id, RequestId: uuid.NewString(), WorkflowType: &common.WorkflowType{Name: "waitWorkflow"},
			TaskQueue: &tq.TaskQueue{Name: queue}, WorkflowRunTimeout: durationpb.New(24 * time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second),
			TimeSkippingConfig: &common.TimeSkippingConfig{Enabled: true, FastForwardConfig: &common.FastForwardConfig{Id: "forward", Duration: durationpb.New(30 * time.Minute)}},
		})
		if err != nil {
			return Scenario{}, err
		}
		run := e.Client.GetWorkflow(ctx, id, started.RunId)
		req := &wf.PollWorkflowExecutionTimeSkippingRequest{Namespace: name, WorkflowExecution: &common.WorkflowExecution{WorkflowId: id}, FastForwardId: "forward"}
		if id == "completed" {
			if err := eventually(ctx, 30*time.Second, func() error {
				r, err := svc.PollWorkflowExecutionTimeSkipping(ctx, req)
				if err != nil || !r.GetFastForwardInfo().GetHasCompleted() {
					return fmt.Errorf("waiting for completion %v %v", r, err)
				}
				return nil
			}); err != nil {
				return Scenario{}, err
			}
			if err := e.Client.SignalWorkflow(ctx, id, started.RunId, finishSignal, "done"); err != nil {
				return Scenario{}, err
			}
			var result string
			if err := run.Get(ctx, &result); err != nil || result != "done" {
				return Scenario{}, fmt.Errorf("completion %q %v", result, err)
			}
		} else if id == "ended" {
			if err := e.Client.TerminateWorkflow(ctx, id, started.RunId, "end pending forward"); err != nil {
				return Scenario{}, err
			}
		}
		r, err := svc.PollWorkflowExecutionTimeSkipping(ctx, req)
		info := r.GetFastForwardInfo()
		if err != nil || info.GetTargetTime() == nil || info.GetFastForwardId() != "forward" || info.GetFastForwardDuration().AsDuration() != 30*time.Minute || info.GetHasCompleted() != (id == "completed") {
			return Scenario{}, fmt.Errorf("seed %s %v %v", id, r, err)
		}
		want := enums.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED
		reason := ""
		switch id {
		case "ended":
			want = enums.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED
			reason = "the execution ended before the fast-forward completed"
		case "pending":
			want = enums.FAST_FORWARD_POLLING_RESULT_POLL_TIMEOUT
		}
		if r.GetFastForwardPollingResult() != want || r.GetFailedReason() != reason {
			return Scenario{}, fmt.Errorf("seed outcome %s %v", id, r)
		}
		stored, err := inspectRun(ctx, nsid, run)
		if err != nil {
			return Scenario{}, err
		}
		data, err := timeRow(ctx, id, info)
		if err != nil {
			return Scenario{}, err
		}
		probes = append(probes, timeProbe{req, r, started.RunId, stored, data})
	}
	ordinary, err := e.start(ctx, completeWorkflow, "ready")
	if err != nil {
		return Scenario{}, err
	}
	var result string
	if err := ordinary.Get(ctx, &result); err != nil || result != "completed:ready" {
		return Scenario{}, fmt.Errorf("ordinary run %q %v", result, err)
	}
	if err := c.SwapHistory(ctx, impl); err != nil {
		return Scenario{}, err
	}
	// Ring membership can precede reconnection by the existing Go client.
	if err := eventually(ctx, 15*time.Second, func() error {
		_, err := e.Client.DescribeWorkflowExecution(ctx, ordinary.GetID(), ordinary.GetRunID())
		return err
	}); err != nil {
		return Scenario{}, err
	}
	return Scenario{Name: "history_time", Once: true, Run: func(ctx context.Context, env *Env) error {
		return pollHistoryTime(ctx, env, nsid, probes, &common.WorkflowExecution{WorkflowId: ordinary.GetID(), RunId: ordinary.GetRunID()})
	}}, nil
}

func timeRow(ctx context.Context, id string, want *common.TimeSkippingFastForwardInfo) (string, error) {
	row, err := chainSQL(ctx, id, `SELECT encode(data,'hex') FROM executions WHERE workflow_id=:'wid';`)
	if err != nil {
		return "", err
	}
	data, err := hex.DecodeString(row)
	if err != nil {
		return "", err
	}
	var execution persistence.WorkflowExecutionInfo
	if err := proto.Unmarshal(data, &execution); err != nil {
		return "", err
	}
	ts := execution.GetTimeSkippingInfo()
	config := ts.GetConfig().GetFastForwardConfig()
	ff := ts.GetFastForwardInfo()
	if ff == nil || !proto.Equal(ff.GetTargetTime(), want.TargetTime) || ff.GetHasReached() != want.HasCompleted || config.GetId() != want.FastForwardId || !proto.Equal(config.GetDuration(), want.FastForwardDuration) {
		return "", fmt.Errorf("persisted fast-forward %s %v want %v", id, ts, want)
	}
	return row, nil
}

type timeProbe struct {
	request *wf.PollWorkflowExecutionTimeSkippingRequest
	want    *wf.PollWorkflowExecutionTimeSkippingResponse
	run     string
	stored  storedRun
	data    string
}

func pollHistoryTime(ctx context.Context, env *Env, ns string, probes []timeProbe, ordinary *common.WorkflowExecution) error {
	f, err := os.Create(filepath.Join(os.Getenv("HISTORY_PEERS"), "direct.jsonl"))
	if err != nil {
		return err
	}
	defer f.Close()
	conn, err := historyConn(context.WithValue(ctx, historyWindow{}, json.NewEncoder(f)))
	if err != nil {
		return err
	}
	defer conn.Close()
	h := history.NewHistoryServiceClient(conn)
	svc := env.Client.WorkflowService()
	if err := pollWithoutForward(ctx, h, ns, ordinary); err != nil {
		return err
	}
	for _, p := range probes {
		id := p.request.WorkflowExecution.WorkflowId
		for _, token := range []string{"forward", "different"} {
			req := proto.Clone(p.request).(*wf.PollWorkflowExecutionTimeSkippingRequest)
			req.FastForwardId = token
			want := proto.Clone(p.want).(*wf.PollWorkflowExecutionTimeSkippingResponse)
			if token == "different" {
				want.FastForwardPollingResult = enums.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED
				want.FailedReason = "the requested fast_forward_id does not match the execution's current fast-forward"
			}
			start := time.Now()
			r, err := h.PollWorkflowExecutionTimeSkipping(ctx, &history.PollWorkflowExecutionTimeSkippingRequest{NamespaceId: ns, Request: req})
			if err != nil || !proto.Equal(r.GetResponse(), want) {
				return fmt.Errorf("direct %s %s got %v %v want %v", id, token, r, err, want)
			}
			if want.FastForwardPollingResult == enums.FAST_FORWARD_POLLING_RESULT_POLL_TIMEOUT && time.Since(start) < 900*time.Millisecond {
				return fmt.Errorf("early timeout")
			}
			public, err := svc.PollWorkflowExecutionTimeSkipping(ctx, req)
			if err != nil || !proto.Equal(public, want) {
				return fmt.Errorf("frontend %s %s got %v %v want %v", id, token, public, err, want)
			}
			fmt.Printf("HISTORY_TIME %s %s %s %q\n", id, token, want.FastForwardPollingResult, want.FailedReason)
		}
		data, err := timeRow(ctx, id, p.want.FastForwardInfo)
		if err != nil || data != p.data {
			return fmt.Errorf("execution data changed %s %v", id, err)
		}
		after, err := inspectRun(ctx, ns, env.Client.GetWorkflow(ctx, id, p.run))
		if err != nil || after.epoch <= p.stored.epoch || after.next != p.stored.next || after.nodeBytes != p.stored.nodeBytes {
			return fmt.Errorf("persisted state %s %v", id, err)
		}
	}
	for _, test := range []struct{ ns, id, run, message string }{
		{"", "completed", "", "Missing namespace UUID."},
		{"invalid", "completed", "", "Invalid namespace UUID."},
		{ns, "", "", "Can't load workflow execution.  WorkflowId not set."},
		{ns, "completed", "bad", "RunId is not valid UUID."},
	} {
		req := proto.Clone(probes[0].request).(*wf.PollWorkflowExecutionTimeSkippingRequest)
		req.WorkflowExecution = &common.WorkflowExecution{WorkflowId: test.id, RunId: test.run}
		_, err := h.PollWorkflowExecutionTimeSkipping(ctx, &history.PollWorkflowExecutionTimeSkippingRequest{NamespaceId: test.ns, Request: req})
		if !proto.Equal(status.Convert(err).Proto(), serviceerror.ToStatus(serviceerror.NewInvalidArgument(test.message)).Proto()) {
			return fmt.Errorf("expected %q got %v", test.message, err)
		}
	}
	req := proto.Clone(probes[0].request).(*wf.PollWorkflowExecutionTimeSkippingRequest)
	req.Namespace = env.Namespace
	_, err = svc.PollWorkflowExecutionTimeSkipping(ctx, req)
	if !proto.Equal(serviceerror.ToStatus(err).Proto(), serviceerror.ToStatus(serviceerror.NewPermissionDenied("workflow time skipping is not enabled for the namespace", "")).Proto()) {
		return fmt.Errorf("disabled %v", err)
	}
	fmt.Println("HISTORY_TIME disabled PermissionDenied")
	return nil
}

func pollWithoutForward(ctx context.Context, h history.HistoryServiceClient, ns string, execution *common.WorkflowExecution) error {
	r, err := h.PollWorkflowExecutionTimeSkipping(ctx, &history.PollWorkflowExecutionTimeSkippingRequest{
		NamespaceId: ns, Request: &wf.PollWorkflowExecutionTimeSkippingRequest{WorkflowExecution: execution, FastForwardId: "absent"},
	})
	want := &wf.PollWorkflowExecutionTimeSkippingResponse{
		FastForwardPollingResult: enums.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED,
		FailedReason:             "the requested fast_forward_id does not match the execution's current fast-forward",
	}
	if err != nil || !proto.Equal(r.GetResponse(), want) {
		return fmt.Errorf("ordinary run poll %v %v", r, err)
	}
	return nil
}
