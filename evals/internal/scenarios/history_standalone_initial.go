package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	details "go.temporal.io/server/api/errordetails/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryStandaloneInitial = Scenario{Name: "history_standalone_initial", Once: true, Run: func(ctx context.Context, env *Env) error {
	api := env.Client.WorkflowService()
	id := uuid.NewString()
	queue := &taskqueuepb.TaskQueue{Name: "initial-" + id}
	input := &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("initial-input")}}}
	header := &commonpb.Header{Fields: map[string]*commonpb.Payload{"trace": {Data: []byte(id)}}}
	start, err := api.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
		Namespace: env.Namespace, ActivityId: id, Identity: "submitter", RequestId: uuid.NewString(),
		TaskQueue: queue, ActivityType: &commonpb.ActivityType{Name: "initial"}, Input: input, Header: header,
		StartToCloseTimeout: durationpb.New(time.Minute), RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 1},
	})
	if err != nil || !start.GetStarted() || start.GetRunId() == "" || start.GetEagerActivityTask() != nil {
		return fmt.Errorf("non-eager start %v: %v", start, err)
	}
	query := &wf.DescribeActivityExecutionRequest{Namespace: env.Namespace, ActivityId: id, RunId: start.GetRunId(), IncludeOutcome: true}
	saved, err := api.DescribeActivityExecution(ctx, query)
	info := saved.GetInfo()
	if err != nil || info.GetRunState() != enumspb.PENDING_ACTIVITY_STATE_SCHEDULED || info.GetAttempt() != 1 || info.GetLastStartedTime() != nil || info.GetEagerExecutionAccepted() {
		return fmt.Errorf("before poll %v: %v", saved, err)
	}
	fmt.Println("standalone initial scheduled attempt=1 eager=false")
	pollCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	task, err := api.PollActivityTaskQueue(pollCtx, &wf.PollActivityTaskQueueRequest{Namespace: env.Namespace, TaskQueue: queue, Identity: "initial-worker"})
	cancel()
	if err != nil || task.GetActivityId() != id || task.GetActivityRunId() != start.GetRunId() || task.GetAttempt() != 1 || task.GetActivityType().GetName() != "initial" ||
		!proto.Equal(task.GetInput(), input) || !proto.Equal(task.GetHeader(), header) || task.GetStartedTime() == nil || task.GetCurrentAttemptScheduledTime() == nil ||
		task.GetStartedTime().AsTime().Before(task.GetCurrentAttemptScheduledTime().AsTime()) || task.GetStartToCloseTimeout().AsDuration() != time.Minute {
		return fmt.Errorf("initial poll %v: %v", task, err)
	}
	var token tokenpb.Task
	if err := proto.Unmarshal(task.GetTaskToken(), &token); err != nil || len(token.GetComponentRef()) == 0 || token.GetActivityId() != id || token.GetActivityAttemptStamp() != 1 || token.GetAttempt() != 1 {
		return fmt.Errorf("invalid standalone poll token: %v", err)
	}
	var ref persistence.ChasmComponentRef
	if err := proto.Unmarshal(token.GetComponentRef(), &ref); err != nil || ref.GetBusinessId() != id || ref.GetRunId() != start.GetRunId() ||
		ref.GetNamespaceId() != token.GetNamespaceId() || len(ref.GetComponentPath()) != 0 || ref.GetComponentInitialVersionedTransition() != nil {
		return fmt.Errorf("invalid standalone root reference %v: %v", &ref, err)
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	valid, err := service.IsActivityTaskValid(ctx, &history.IsActivityTaskValidRequest{
		NamespaceId: token.GetNamespaceId(), ComponentRef: token.GetComponentRef(), Stamp: token.GetActivityAttemptStamp(),
	})
	if err != nil || valid.GetIsValid() {
		return fmt.Errorf("dispatch remains valid after pickup %v: %v", valid, err)
	}
	_, err = service.RecordActivityTaskStarted(ctx, &history.RecordActivityTaskStartedRequest{
		NamespaceId: token.GetNamespaceId(), ComponentRef: token.GetComponentRef(), Stamp: token.GetActivityAttemptStamp() + 1,
		RequestId: uuid.NewString(), PollRequest: &wf.PollActivityTaskQueueRequest{Namespace: env.Namespace, TaskQueue: queue, Identity: "stale-worker"},
	})
	rejection := status.Convert(err)
	if rejection.Code() != codes.FailedPrecondition || rejection.Message() != "activity attempt stamp mismatch" || len(rejection.Details()) != 1 {
		return fmt.Errorf("unexpected stale pickup status: %v", err)
	}
	if _, ok := rejection.Details()[0].(*details.ObsoleteMatchingTaskFailure); !ok {
		return fmt.Errorf("unexpected stale pickup detail: %T", rejection.Details()[0])
	}
	saved, err = api.DescribeActivityExecution(ctx, query)
	info = saved.GetInfo()
	if err != nil || info.GetRunState() != enumspb.PENDING_ACTIVITY_STATE_STARTED || info.GetAttempt() != 1 || info.GetLastWorkerIdentity() != "initial-worker" || !proto.Equal(info.GetLastStartedTime(), task.GetStartedTime()) {
		return fmt.Errorf("after poll %v: %v", saved, err)
	}
	fmt.Println("standalone initial started attempt=1 stamp=1 dispatch-valid=false")
	result := &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("initial-result")}}}
	if _, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, TaskToken: task.GetTaskToken(), Identity: "initial-worker", Result: result}); err != nil {
		return err
	}
	saved, err = api.DescribeActivityExecution(ctx, query)
	if err != nil || saved.GetInfo().GetStatus() != enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED || !proto.Equal(saved.GetOutcome().GetResult(), result) {
		return fmt.Errorf("after completion %v: %v", saved, err)
	}
	fmt.Println("standalone initial completed result=verified")
	return nil
}}
