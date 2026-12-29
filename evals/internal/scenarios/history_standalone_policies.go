package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	details "go.temporal.io/api/errordetails/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

var HistoryStandalonePolicies = Scenario{Name: "history_standalone_policies", Once: true, Run: func(ctx context.Context, env *Env) error {
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	api := wf.NewWorkflowServiceClient(conn)
	id := "policies-" + uuid.NewString()
	req := &wf.StartActivityExecutionRequest{
		Namespace: env.Namespace, ActivityId: id, RequestId: uuid.NewString(), Identity: "policy-worker", RequestEagerExecution: true,
		TaskQueue: &tq.TaskQueue{Name: id}, ActivityType: &common.ActivityType{Name: "policy"}, StartToCloseTimeout: durationpb.New(time.Minute),
		RetryPolicy: &common.RetryPolicy{MaximumAttempts: 1},
	}
	link := func(run string) *common.Link {
		return &common.Link{Variant: &common.Link_Activity_{Activity: &common.Link_Activity{Namespace: env.Namespace, ActivityId: id, RunId: run}}}
	}
	first, err := api.StartActivityExecution(ctx, req)
	run := first.GetRunId()
	if err != nil || !first.GetStarted() || run == "" || first.GetEagerActivityTask().GetActivityRunId() != run || !proto.Equal(first.GetLink(), link(run)) {
		return fmt.Errorf("initial start run=%s link=%v: %v", run, first.GetLink(), err)
	}
	before, err := reuseSnapshot(ctx, id, run, 1)
	if err != nil {
		return err
	}
	verify := func(r *wf.StartActivityExecutionRequest, reject bool) error {
		got, err := api.StartActivityExecution(ctx, r)
		if reject {
			s := status.Convert(err)
			if got != nil || s.Code() != codes.AlreadyExists || s.Message() != "activity execution already started" || len(s.Details()) != 1 {
				return fmt.Errorf("expected typed rejection, got %v: %v", got, err)
			}
			d, ok := s.Details()[0].(*details.ActivityExecutionAlreadyStartedFailure)
			if !ok || d.GetRunId() != run || d.GetStartRequestId() != req.RequestId {
				return fmt.Errorf("wrong conflict identity %v", s.Details())
			}
		} else if err != nil || !proto.Equal(got, &wf.StartActivityExecutionResponse{RunId: run, Link: link(run)}) {
			return fmt.Errorf("expected existing run without eager dispatch, got %v: %v", got, err)
		}
		if after, err := reuseSnapshot(ctx, id, run, 1); err != nil || after != before {
			return fmt.Errorf("start changed pointer, execution or CHASM nodes: %v", err)
		}
		return nil
	}
	other := proto.Clone(req).(*wf.StartActivityExecutionRequest)
	other.RequestId = uuid.NewString()
	other.TaskQueue.Name += "-different"
	if err := verify(other, true); err != nil {
		return fmt.Errorf("default fail: %w", err)
	}
	other.IdConflictPolicy = enums.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING
	other.IdReusePolicy = enums.ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE
	for _, r := range []*wf.StartActivityExecutionRequest{other, other, req} {
		if err := verify(r, false); err != nil {
			return fmt.Errorf("running replay: %w", err)
		}
	}
	fmt.Println("running default fail and use existing verified, link and durable state unchanged")
	result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("original")}}}
	if _, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace, Identity: req.Identity, TaskToken: first.EagerActivityTask.TaskToken, Result: result,
	}); err != nil {
		return err
	}
	before, err = reuseSnapshot(ctx, id, run, 1)
	if err != nil {
		return err
	}
	other.RequestId = uuid.NewString()
	if err := verify(other, true); err != nil {
		return fmt.Errorf("closed reject duplicate: %w", err)
	}
	other.RequestId = req.RequestId
	if err := verify(other, false); err != nil {
		return fmt.Errorf("original request replay: %w", err)
	}
	fmt.Println("closed reject duplicate and original request replay preserved durable state")
	next := proto.Clone(req).(*wf.StartActivityExecutionRequest)
	next.RequestId = uuid.NewString()
	second, err := api.StartActivityExecution(ctx, next)
	newRun := second.GetRunId()
	if err != nil || !second.GetStarted() || newRun == "" || newRun == run || second.GetEagerActivityTask().GetActivityRunId() != newRun || !proto.Equal(second.GetLink(), link(newRun)) {
		return fmt.Errorf("default reuse run=%s link=%v: %v", newRun, second.GetLink(), err)
	}
	if _, err := reuseSnapshot(ctx, id, newRun, 2); err != nil {
		return err
	}
	old, err := api.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: env.Namespace, ActivityId: id, RunId: run, IncludeOutcome: true})
	if err != nil || !proto.Equal(old.GetOutcome().GetResult(), result) {
		return fmt.Errorf("original result changed: %v", err)
	}
	fmt.Println("default allow duplicate created second run, original result preserved")
	_, err = api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, Identity: req.Identity, TaskToken: second.EagerActivityTask.TaskToken, Result: result})
	return err
}}
