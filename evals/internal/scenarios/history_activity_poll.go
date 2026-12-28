package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	nexus "go.temporal.io/api/nexus/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryActivityPoll = Scenario{Name: "history_activity_poll", Once: true, Run: func(ctx context.Context, env *Env) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	history := activity.NewActivityServiceClient(conn)
	api := env.Client.WorkflowService()
	id := "poll-" + uuid.NewString()
	serialization := &nexus.PropagatedSerializationContext{Endpoint: "endpoint", Service: "service", Operation: "operation"}
	start := func() (*wf.PollActivityTaskQueueResponse, error) {
		reply, err := api.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
			Namespace: env.Namespace, ActivityId: id, RequestId: uuid.NewString(), Identity: "poll-worker", RequestEagerExecution: true,
			TaskQueue: &tq.TaskQueue{Name: id}, ActivityType: &common.ActivityType{Name: "poll"}, StartToCloseTimeout: durationpb.New(time.Minute),
			IdReusePolicy: enums.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE, RetryPolicy: &common.RetryPolicy{MaximumAttempts: 1},
			PropagatedNexusSerializationContext: serialization,
		})
		task := reply.GetEagerActivityTask()
		if err != nil || !reply.GetStarted() || reply.GetRunId() == "" || task.GetActivityRunId() != reply.GetRunId() {
			return nil, fmt.Errorf("eager start: %v %v", reply, err)
		}
		return task, nil
	}
	first, err := start()
	if err != nil {
		return err
	}
	var token tokenpb.Task
	if err := proto.Unmarshal(first.TaskToken, &token); err != nil || token.NamespaceId == "" {
		return fmt.Errorf("namespace token: %v", err)
	}
	poll := func(activityID, run string, budget time.Duration) (*wf.PollActivityExecutionResponse, error) {
		call, cancel := context.WithTimeout(ctx, budget)
		defer cancel()
		response, err := history.PollActivityExecution(call, &activity.PollActivityExecutionRequest{
			NamespaceId: token.NamespaceId, FrontendRequest: &wf.PollActivityExecutionRequest{Namespace: env.Namespace, ActivityId: activityID, RunId: run},
		})
		return response.GetFrontendResponse(), err
	}
	for _, missing := range [][2]string{{uuid.NewString(), ""}, {id, uuid.NewString()}} {
		if _, err := poll(missing[0], missing[1], 5*time.Second); status.Code(err) != codes.NotFound {
			return fmt.Errorf("missing execution: %v", err)
		}
	}
	begin := time.Now()
	empty, err := poll(id, "", 4*time.Second)
	elapsed := time.Since(begin)
	if err != nil || !proto.Equal(empty, &wf.PollActivityExecutionResponse{}) || elapsed < 2500*time.Millisecond || elapsed >= 4*time.Second {
		return fmt.Errorf("buffered expiry %v after %s: %v", empty, elapsed, err)
	}
	fmt.Printf("PollActivityExecution missing=NotFound wrong-run=NotFound empty expiry=%s\n", elapsed)
	result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("poll-result")}}}
	verify := func(run string) error {
		response, err := poll(id, run, 12*time.Second)
		if err != nil || response.GetRunId() != first.ActivityRunId || !proto.Equal(response.GetOutcome().GetResult(), result) ||
			!proto.Equal(response.GetPropagatedNexusSerializationContext(), serialization) {
			return fmt.Errorf("first outcome %v: %v", response, err)
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- verify(first.ActivityRunId) }()
	select {
	case err := <-done:
		return fmt.Errorf("premature poll: %v", err)
	case <-time.After(time.Second):
	}
	if _, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace, Identity: "poll-worker", TaskToken: first.TaskToken, Result: result,
	}); err != nil {
		return err
	}
	select {
	case err := <-done:
		if err != nil {
			return err
		}
	case <-time.After(4 * time.Second):
		return fmt.Errorf("completion did not wake poll")
	}
	if err := verify(""); err != nil {
		return err
	}
	second, err := start()
	if err != nil || second.GetActivityRunId() == first.ActivityRunId {
		return fmt.Errorf("reuse: %v", err)
	}
	if err := verify(first.ActivityRunId); err != nil {
		return err
	}
	failed := &failure.Failure{Message: "terminal", FailureInfo: &failure.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "PollFailure", NonRetryable: true},
	}}
	if _, err := api.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{
		Namespace: env.Namespace, Identity: "poll-worker", TaskToken: second.TaskToken, Failure: failed,
	}); err != nil {
		return err
	}
	current, err := poll(id, "", 5*time.Second)
	if err != nil || current.GetRunId() != second.ActivityRunId || !proto.Equal(current.GetOutcome().GetFailure(), failed) ||
		current.GetOutcome().GetRetryState() != enums.RETRY_STATE_NON_RETRYABLE_FAILURE || !proto.Equal(current.GetPropagatedNexusSerializationContext(), serialization) {
		return fmt.Errorf("current failure %v: %v", current, err)
	}
	fmt.Println("PollActivityExecution wake=result latest=result reused-explicit=result reused-current=nonretryable nexus=preserved")
	return nil
}}
