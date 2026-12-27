package scenarios

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	details "go.temporal.io/server/api/errordetails/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/tqid"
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
	retired, fresh   reuseDelivery
	partitions       map[string]bool
	storage          map[string]string
}

type reuseDelivery struct {
	key, encoded, partition string
	task                    *persistence.TaskInfo
}

func verifyReuseReference(ctx context.Context, namespace string, query *wf.DescribeActivityExecutionRequest, response *wf.DescribeActivityExecutionResponse) error {
	row, err := executionRows(ctx, namespace, query.ActivityId, query.RunId, `SELECT encode(data,'hex') FROM executions
 WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid);`)
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(row)
	var execution persistence.WorkflowExecutionInfo
	if err != nil || proto.Unmarshal(data, &execution) != nil || len(execution.GetTransitionHistory()) == 0 {
		return fmt.Errorf("missing persisted transition for %s", query.RunId)
	}
	history := execution.GetTransitionHistory()
	want := &persistence.ChasmComponentRef{NamespaceId: namespace, BusinessId: query.ActivityId, RunId: query.RunId,
		ArchetypeId: chasm.GenerateTypeID("activity.activity"), ExecutionVersionedTransition: history[len(history)-1]}
	var actual persistence.ChasmComponentRef
	if proto.Unmarshal(response.GetLongPollToken(), &actual) != nil || !proto.Equal(&actual, want) {
		return fmt.Errorf("Describe token got=%v want=%v", &actual, want)
	}
	fmt.Printf("reuse describe run=%s token-transition=%v\n", query.RunId, want.ExecutionVersionedTransition)
	return nil
}

func storedReuseTask(ctx context.Context, queue string, query *wf.DescribeActivityExecutionRequest) ([]reuseDelivery, error) {
	row, err := chainSQL(ctx, queue, `SELECT concat_ws(':',store,encode(task_queue_id,'hex'),range_hash,pass,task_id),encode(data,'hex') FROM (
 SELECT 'priority' AS store,task_queue_id,range_hash,0 AS pass,task_id,data FROM tasks UNION ALL SELECT 'fair',task_queue_id,range_hash,pass,task_id,data FROM tasks_v2
) q WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0;`)
	if err != nil {
		return nil, err
	}
	var deliveries []reuseDelivery
	entries := strings.Fields(row)
	for _, entry := range entries {
		key, encoded, ok := strings.Cut(entry, "|")
		data, err := hex.DecodeString(encoded)
		var task persistence.AllocatedTaskInfo
		var ref persistence.ChasmComponentRef
		if !ok || err != nil || proto.Unmarshal(data, &task) != nil || proto.Unmarshal(task.GetData().GetComponentRef(), &ref) != nil {
			return nil, fmt.Errorf("malformed durable row queue=%s run=%s key=%s", queue, query.RunId, key)
		}
		found := task.GetData()
		fmt.Printf("reuse queue=%s rows=%d key=%s want=%s ref=%v stamp=%d namespace=%s\n", queue, len(entries), key, query.RunId, &ref, found.GetStamp(), found.GetNamespaceId())
		if found.GetStamp() != 1 || ref.GetArchetypeId() != chasm.GenerateTypeID("activity.activity") || ref.GetNamespaceId() == "" || ref.GetNamespaceId() != found.GetNamespaceId() ||
			ref.GetRunId() != query.RunId || ref.GetBusinessId() != query.ActivityId || len(ref.GetComponentPath()) != 0 {
			return nil, fmt.Errorf("wrong durable task queue=%s want=%s ref=%v stamp=%d namespace=%s", queue, query.RunId, &ref, found.GetStamp(), found.GetNamespaceId())
		}
		parts := strings.Split(key, ":")
		if len(parts) != 5 || parts[4] != fmt.Sprint(task.GetTaskId()) {
			return nil, fmt.Errorf("invalid task key %s", key)
		}
		raw, err := hex.DecodeString(parts[1])
		if err != nil || len(raw) <= 17 || uuid.UUID(raw[:16]).String() != ref.GetNamespaceId() {
			return nil, fmt.Errorf("invalid namespace key %s", key)
		}
		end := bytes.IndexFunc(raw[16:], func(value rune) bool { return value < 32 || value > 127 })
		if end < 1 || raw[16+end]&0x7f != byte(enums.TASK_QUEUE_TYPE_ACTIVITY) {
			return nil, fmt.Errorf("invalid activity key %s", key)
		}
		name := string(raw[16 : 16+end])
		partition, err := tqid.NormalPartitionFromRpcName(name, ref.GetNamespaceId(), enums.TASK_QUEUE_TYPE_ACTIVITY)
		if err != nil || partition.TaskQueue().Name() != queue || partition.RpcName() != name {
			return nil, fmt.Errorf("wrong queue partition %q for %q", name, queue)
		}
		deliveries = append(deliveries, reuseDelivery{key, encoded, name, found})
	}
	return deliveries, nil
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
	rows, err := storedReuseTask(ctx, request.TaskQueue.Name, query)
	if err != nil || len(rows) != 1 {
		return nil, fmt.Errorf("expected one original task, got %d: %v", len(rows), err)
	}
	_, err = api.RequestCancelActivityExecution(ctx, &wf.RequestCancelActivityExecutionRequest{Namespace: query.Namespace, ActivityId: query.ActivityId, RunId: query.RunId, RequestId: uuid.NewString(), Identity: "reuse", Reason: "retired"})
	if err != nil {
		return nil, err
	}
	closed, err := api.DescribeActivityExecution(ctx, query)
	if err != nil || closed.GetRunId() != query.RunId || closed.GetInfo().GetRunId() != query.RunId || closed.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_CANCELED || closed.GetInfo().GetLastStartedTime() != nil || closed.GetOutcome().GetFailure().GetCanceledFailureInfo().GetIdentity() != "reuse" {
		return nil, fmt.Errorf("old cancellation %v: %v", closed, err)
	}
	info := closed.GetInfo()
	if info.GetScheduleTime() == nil || info.GetCloseTime() == nil || info.GetExecutionDuration() == nil ||
		info.GetExecutionDuration().AsDuration() != info.GetCloseTime().AsTime().Sub(info.GetScheduleTime().AsTime()) ||
		!proto.Equal(info.GetSearchAttributes(), &common.SearchAttributes{}) {
		return nil, fmt.Errorf("old cancellation projection: %v", info)
	}
	if err := verifyReuseReference(ctx, rows[0].task.GetNamespaceId(), query, closed); err != nil {
		return nil, err
	}
	storage, err := canceledRows(ctx, query)
	if err != nil {
		return nil, err
	}
	fmt.Printf("reuse old=%s canceled=true stored=true duration=%v version=%s\n", query.RunId, info.GetExecutionDuration(), storage["execution.db_record_version"])
	return &retiredActivity{query: query, queue: request.TaskQueue, closed: closed, oldTask: rows[0].task, retired: rows[0], storage: storage}, nil
}

func (old *retiredActivity) unchangedStorage(ctx context.Context, phase string) error {
	rows, err := canceledRows(ctx, old.query)
	if err != nil {
		return err
	}
	if !maps.Equal(old.storage, rows) {
		for key, value := range old.storage {
			if rows[key] != value {
				return fmt.Errorf("retired storage changed at %s: %s", phase, key)
			}
		}
		return fmt.Errorf("retired storage gained columns at %s", phase)
	}
	fmt.Printf("reuse old=%s phase=%s SQL=unchanged version=%s\n", old.query.RunId, phase, rows["execution.db_record_version"])
	return nil
}

func (old *retiredActivity) checkQueues(ctx context.Context, next *wf.DescribeActivityExecutionRequest) error {
	retired, err := storedReuseTask(ctx, old.queue.Name, old.query)
	if err != nil || len(retired) != 1 || old.retired.key != retired[0].key || old.retired.encoded != retired[0].encoded || next.RunId == old.query.RunId {
		return fmt.Errorf("retired task changed or run reused: %v", err)
	}
	fresh, err := storedReuseTask(ctx, next.ActivityId, next)
	afterSwap := old.newTask != nil
	if err != nil || len(fresh) == 0 || len(fresh) > 2 || (!afterSwap && len(fresh) != 1) {
		return fmt.Errorf("new task count=%d after-swap=%t: %v", len(fresh), afterSwap, err)
	}
	if !afterSwap {
		old.fresh, old.newTask = fresh[0], fresh[0].task
	}
	original := false
	old.partitions = make(map[string]bool)
	for _, row := range fresh {
		if row.key == old.fresh.key && row.encoded == old.fresh.encoded {
			original = true
		} else if row.key == old.fresh.key || !afterSwap {
			return fmt.Errorf("original delivery mutated: %s", row.key)
		}
		logical := proto.Clone(row.task).(*persistence.TaskInfo)
		if logical.CreateTime == nil || old.newTask.CreateTime == nil || logical.CreateTime.AsTime().Before(old.newTask.CreateTime.AsTime()) ||
			(logical.ExpiryTime == nil) != (old.newTask.ExpiryTime == nil) || (logical.ExpiryTime != nil &&
			logical.ExpiryTime.AsTime().Sub(logical.CreateTime.AsTime()) != old.newTask.ExpiryTime.AsTime().Sub(old.newTask.CreateTime.AsTime())) {
			return fmt.Errorf("unexpected replay timing %s", row.key)
		}
		logical.CreateTime = old.newTask.CreateTime
		logical.ExpiryTime = old.newTask.ExpiryTime
		if row.task.GetNamespaceId() != old.oldTask.GetNamespaceId() || !proto.Equal(logical, old.newTask) {
			return fmt.Errorf("non-equivalent replay %s: %v", row.key, row.task)
		}
		old.partitions[row.partition] = true
	}
	if !original {
		return fmt.Errorf("missing original delivery %s", old.fresh.key)
	}
	fmt.Printf("reuse old=%s new=%s after-swap=%t retired=1 physical=%d partitions=%d logical=1 stamp=1\n", old.query.RunId, next.RunId, afterSwap, len(fresh), len(old.partitions))
	return nil
}

func (old *retiredActivity) probeReusePartitions(ctx context.Context, phase string) error {
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	for name := range old.partitions {
		probe := pollProbe{service: matching.NewMatchingServiceClient(conn), ns: old.newTask.GetNamespaceId(), namespace: old.query.Namespace,
			queue: &tq.TaskQueue{Name: name, Kind: enums.TASK_QUEUE_KIND_NORMAL}, kind: enums.TASK_QUEUE_TYPE_ACTIVITY}
		pollCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := probe.poll(pollCtx, uuid.NewString(), "reuse-"+phase+uuid.NewString())
		cancel()
		if ctx.Err() != nil || (err != nil && status.Code(err) != codes.DeadlineExceeded) {
			return fmt.Errorf("duplicate poll %s %s: %v parent=%v", phase, name, err, ctx.Err())
		}
		fmt.Printf("reuse phase=%s partition=%s duplicate=false poll=%s\n", phase, name, status.Code(err))
	}
	return nil
}

func (old *retiredActivity) rejectStale(ctx context.Context, api wf.WorkflowServiceClient, next *wf.DescribeActivityExecutionRequest) error {
	if err := old.unchangedStorage(ctx, "takeover"); err != nil {
		return err
	}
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
	if err != nil || current.GetRunId() != next.RunId || !pendingScheduled(current, next) {
		return fmt.Errorf("wrong current run after stale poll %v: %v", current, err)
	}
	return verifyReuseReference(ctx, old.newTask.GetNamespaceId(), next, current)
}

func (old *retiredActivity) checkCompletion(ctx context.Context, api wf.WorkflowServiceClient, next *wf.DescribeActivityExecutionRequest, token *tokenpb.Task, result *common.Payloads) error {
	var ref persistence.ChasmComponentRef
	if proto.Unmarshal(token.GetComponentRef(), &ref) != nil || ref.GetRunId() != next.RunId || ref.GetBusinessId() != next.ActivityId || ref.GetNamespaceId() != old.newTask.GetNamespaceId() {
		return fmt.Errorf("wrong pickup reference %v", &ref)
	}
	current, err := api.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: next.Namespace, ActivityId: next.ActivityId, IncludeOutcome: true})
	if err != nil || current.GetRunId() != next.RunId || current.GetInfo().GetRunId() != next.RunId || !proto.Equal(current.GetOutcome().GetResult(), result) {
		return fmt.Errorf("wrong latest completion %v: %v", current, err)
	}
	if err := verifyReuseReference(ctx, old.newTask.GetNamespaceId(), next, current); err != nil {
		return err
	}
	closed, err := api.DescribeActivityExecution(ctx, old.query)
	if err != nil || closed.GetInfo() == nil {
		return fmt.Errorf("old run missing: %v", err)
	}
	if err := old.unchangedStorage(ctx, "successor-completed"); err != nil {
		return err
	}
	if err := verifyReuseReference(ctx, old.oldTask.GetNamespaceId(), old.query, closed); err != nil {
		return err
	}
	fmt.Printf("reuse old=%s estimated-bytes=%d->%d\n", old.query.RunId, old.closed.Info.StateSizeBytes, closed.Info.StateSizeBytes)
	closed.Info.StateSizeBytes = old.closed.Info.StateSizeBytes
	if !proto.Equal(closed, old.closed) {
		return fmt.Errorf("old run changed: SQL=unchanged response=%v info=%v outcome=%v run=%q->%q",
			cancelFields(old.closed, closed, false), cancelFields(old.closed.Info, closed.Info, true),
			cancelFields(old.closed.GetOutcome(), closed.GetOutcome(), true), old.closed.GetRunId(), closed.GetRunId())
	}
	count, err := executionRows(ctx, "", next.ActivityId, old.query.RunId, `SELECT count(*) FROM pending_attempt_audit WHERE activity=:'wid' AND run=uuid_send(:'rid'::uuid);`)
	if err != nil || count != "1" {
		return fmt.Errorf("old attempt changes=%s: %v", count, err)
	}
	return nil
}
