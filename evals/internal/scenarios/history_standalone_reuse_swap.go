package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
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
)

type retiredActivity struct {
	query            *wf.DescribeActivityExecutionRequest
	queue            *tq.TaskQueue
	closed           *wf.DescribeActivityExecutionResponse
	oldTask, newTask *persistence.TaskInfo
}

func storedReuseTask(ctx context.Context, queue string, query *wf.DescribeActivityExecutionRequest) (*persistence.TaskInfo, error) {
	row, err := chainSQL(ctx, queue, `SELECT store || ':' || encode(task_queue_id,'hex') || ':' || task_id,encode(data,'hex') FROM (
 SELECT 'priority' AS store,task_queue_id,task_id,data FROM tasks UNION ALL SELECT 'fair',task_queue_id,task_id,data FROM tasks_v2
) q WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0;`)
	if err != nil {
		return nil, err
	}
	var found *persistence.TaskInfo
	entries := strings.Fields(row)
	for _, entry := range entries {
		key, encoded, ok := strings.Cut(entry, "|")
		data, err := hex.DecodeString(encoded)
		var task persistence.AllocatedTaskInfo
		var ref persistence.ChasmComponentRef
		if !ok || err != nil || proto.Unmarshal(data, &task) != nil || proto.Unmarshal(task.GetData().GetComponentRef(), &ref) != nil {
			return nil, fmt.Errorf("malformed durable row queue=%s run=%s key=%s", queue, query.RunId, key)
		}
		found = task.GetData()
		fmt.Printf("reuse queue=%s rows=%d key=%s want=%s ref=%v stamp=%d namespace=%s\n", queue, len(entries), key, query.RunId, &ref, found.GetStamp(), found.GetNamespaceId())
		if found.GetStamp() != 1 || ref.GetNamespaceId() == "" || ref.GetNamespaceId() != found.GetNamespaceId() ||
			ref.GetRunId() != query.RunId || ref.GetBusinessId() != query.ActivityId || len(ref.GetComponentPath()) != 0 {
			return nil, fmt.Errorf("wrong durable task queue=%s want=%s ref=%v stamp=%d namespace=%s", queue, query.RunId, &ref, found.GetStamp(), found.GetNamespaceId())
		}
	}
	if len(entries) != 1 {
		return nil, fmt.Errorf("queue=%s run=%s expected one durable task, got %d", queue, query.RunId, len(entries))
	}
	return found, nil
}

func retireActivity(ctx context.Context, api wf.WorkflowServiceClient, next *wf.StartActivityExecutionRequest) (*retiredActivity, error) {
	request := proto.Clone(next).(*wf.StartActivityExecutionRequest)
	request.RequestId = uuid.NewString()
	request.TaskQueue.Name = "retired-" + uuid.NewString()
	request.Input.Payloads[0].Data = []byte("old-run")
	start, err := api.StartActivityExecution(ctx, request)
	if err != nil || !start.GetStarted() || start.GetRunId() == "" || start.GetEagerActivityTask() != nil {
		return nil, fmt.Errorf("old start %v: %v", start, err)
	}
	query := &wf.DescribeActivityExecutionRequest{Namespace: request.Namespace, ActivityId: request.ActivityId, RunId: start.RunId, IncludeOutcome: true}
	if err := wantStoredTask(ctx, request.TaskQueue.Name); err != nil {
		return nil, err
	}
	task, err := storedReuseTask(ctx, request.TaskQueue.Name, query)
	if err != nil {
		return nil, err
	}
	_, err = api.RequestCancelActivityExecution(ctx, &wf.RequestCancelActivityExecutionRequest{Namespace: query.Namespace, ActivityId: query.ActivityId, RunId: query.RunId, RequestId: uuid.NewString(), Identity: "reuse", Reason: "retired"})
	if err != nil {
		return nil, err
	}
	closed, err := api.DescribeActivityExecution(ctx, query)
	if err != nil || closed.GetInfo().GetRunId() != query.RunId || closed.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_CANCELED || closed.GetInfo().GetLastStartedTime() != nil || closed.GetOutcome().GetFailure().GetCanceledFailureInfo().GetIdentity() != "reuse" {
		return nil, fmt.Errorf("old cancellation %v: %v", closed, err)
	}
	fmt.Printf("reuse old=%s canceled=true stored=true\n", query.RunId)
	return &retiredActivity{query: query, queue: request.TaskQueue, closed: closed, oldTask: task}, nil
}

func (old *retiredActivity) checkQueues(ctx context.Context, next *wf.DescribeActivityExecutionRequest) error {
	retired, err := storedReuseTask(ctx, old.queue.Name, old.query)
	if err != nil || !proto.Equal(old.oldTask, retired) || next.RunId == old.query.RunId {
		return fmt.Errorf("retired task changed or run reused: %v", err)
	}
	fresh, err := storedReuseTask(ctx, next.ActivityId, next)
	if err != nil || fresh.GetNamespaceId() != retired.GetNamespaceId() || (old.newTask != nil && !proto.Equal(old.newTask, fresh)) {
		return fmt.Errorf("new task mismatch: %v", err)
	}
	old.newTask = fresh
	fmt.Printf("reuse old=%s new=%s both-stored=true stamp=1\n", old.query.RunId, next.RunId)
	return nil
}

func (old *retiredActivity) rejectStale(ctx context.Context, api wf.WorkflowServiceClient, next *wf.DescribeActivityExecutionRequest) error {
	if err := old.checkQueues(ctx, next); err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	for _, task := range []*persistence.TaskInfo{old.oldTask, old.newTask} {
		valid, err := service.IsActivityTaskValid(ctx, &history.IsActivityTaskValidRequest{NamespaceId: task.GetNamespaceId(), ComponentRef: task.GetComponentRef(), Stamp: task.GetStamp()})
		if err != nil || valid.GetIsValid() != (task == old.newTask) {
			return fmt.Errorf("validity new=%t response=%v: %v", task == old.newTask, valid, err)
		}
	}
	_, err = service.RecordActivityTaskStarted(ctx, &history.RecordActivityTaskStartedRequest{
		NamespaceId: old.oldTask.GetNamespaceId(), ComponentRef: old.oldTask.GetComponentRef(), Stamp: old.oldTask.GetStamp(), RequestId: uuid.NewString(),
		PollRequest: &wf.PollActivityTaskQueueRequest{Namespace: next.Namespace, TaskQueue: old.queue, Identity: "stale-direct"},
	})
	rejection := status.Convert(err)
	if rejection.Code() != codes.FailedPrecondition || len(rejection.Details()) != 1 {
		return fmt.Errorf("unexpected retired pickup: %v", err)
	}
	if _, ok := rejection.Details()[0].(*details.ObsoleteMatchingTaskFailure); !ok {
		return fmt.Errorf("unexpected retired pickup detail: %T", rejection.Details()[0])
	}
	fmt.Printf("reuse old=%s new=%s stale=%v\n", old.query.RunId, next.RunId, err)
	pollCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	task, err := api.PollActivityTaskQueue(pollCtx, &wf.PollActivityTaskQueueRequest{Namespace: next.Namespace, TaskQueue: old.queue, Identity: "retired-worker"})
	cancel()
	if ctx.Err() != nil || proto.Size(task) != 0 || (err != nil && status.Code(err) != codes.DeadlineExceeded) {
		return fmt.Errorf("retired queue delivered %v: %v", task, err)
	}
	current, err := api.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: next.Namespace, ActivityId: next.ActivityId})
	if err != nil || !pendingScheduled(current, next) {
		return fmt.Errorf("wrong current run after stale poll %v: %v", current, err)
	}
	return nil
}

func (old *retiredActivity) checkCompletion(ctx context.Context, api wf.WorkflowServiceClient, next *wf.DescribeActivityExecutionRequest, token *tokenpb.Task, result *common.Payloads) error {
	var ref persistence.ChasmComponentRef
	if proto.Unmarshal(token.GetComponentRef(), &ref) != nil || ref.GetRunId() != next.RunId || ref.GetBusinessId() != next.ActivityId || ref.GetNamespaceId() != old.newTask.GetNamespaceId() {
		return fmt.Errorf("wrong pickup reference %v", &ref)
	}
	current, err := api.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: next.Namespace, ActivityId: next.ActivityId, IncludeOutcome: true})
	if err != nil || current.GetInfo().GetRunId() != next.RunId || !proto.Equal(current.GetOutcome().GetResult(), result) {
		return fmt.Errorf("wrong latest completion %v: %v", current, err)
	}
	closed, err := api.DescribeActivityExecution(ctx, old.query)
	if err != nil || closed.GetInfo() == nil {
		return fmt.Errorf("old run missing: %v", err)
	}
	closed.Info.StateSizeBytes = old.closed.Info.StateSizeBytes
	if !proto.Equal(closed, old.closed) {
		return fmt.Errorf("old run changed: %v", cancelFields(old.closed.Info, closed.Info, true))
	}
	count, err := executionRows(ctx, "", next.ActivityId, old.query.RunId, `SELECT count(*) FROM pending_attempt_audit WHERE activity=:'wid' AND run=uuid_send(:'rid'::uuid);`)
	if err != nil || count != "1" {
		return fmt.Errorf("old attempt changes=%s: %v", count, err)
	}
	return nil
}
