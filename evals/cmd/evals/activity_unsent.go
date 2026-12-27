package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	server "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	tokens "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func verifyPendingTransfer(ctx context.Context, ns, id string, run uuid.UUID, rows string, count int) error {
	want := fmt.Sprintf("matching=%d", count)
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "global_active", "-v", "id="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(data,'hex') FROM transfer_tasks WHERE position(convert_to(:'id','UTF8') IN data)>0;
SELECT 'matching='||count(*) FROM (SELECT task_queue_id FROM tasks UNION ALL SELECT task_queue_id FROM tasks_v2) t WHERE position(convert_to(:'id','UTF8') IN task_queue_id)>0;`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("inspect transfer: %w %s", err, out)
	}
	var root pb.ChasmNodeMetadata
	for _, row := range strings.Fields(rows) {
		if strings.HasPrefix(row, "|") {
			data, err := hex.DecodeString(strings.Split(row, "|")[1])
			if err != nil || proto.Unmarshal(data, &root) != nil {
				return fmt.Errorf("invalid root metadata")
			}
		}
	}
	found := 0
	for _, line := range strings.Fields(string(out)) {
		if line == want {
			continue
		}
		var task pb.TransferTaskInfo
		data, err := hex.DecodeString(line)
		if err != nil || proto.Unmarshal(data, &task) != nil {
			return fmt.Errorf("unexpected pending transfer row %.60s", line)
		}
		info := task.GetChasmTaskInfo()
		if task.TaskType != server.TASK_TYPE_CHASM || info.GetTypeId() != chasm.GenerateTypeID("activity.dispatch") {
			continue
		}
		var dispatch activity.ActivityDispatchTask
		if task.NamespaceId != ns || task.WorkflowId != id || task.RunId != run.String() || info.ArchetypeId != chasm.GenerateTypeID("activity.activity") || len(info.Path) != 0 ||
			!proto.Equal(info.ComponentInitialVersionedTransition, root.InitialVersionedTransition) || info.GetTaskVersionedTransition().GetTransitionCount() != 1 ||
			proto.Unmarshal(info.GetData().GetData(), &dispatch) != nil || dispatch.GetStamp() != 1 {
			return fmt.Errorf("invalid transfer %v", info)
		}
		for _, logical := range root.GetComponentAttributes().GetSideEffectTasks() {
			if logical.TypeId == info.TypeId && proto.Equal(logical.Data, info.Data) && proto.Equal(logical.VersionedTransition, info.TaskVersionedTransition) && logical.VersionedTransitionOffset == info.TaskVersionedTransitionOffset {
				found++
				fmt.Printf("pending transfer task=%d run=%s stamp=1 transition=%v\n", task.TaskId, run, info.TaskVersionedTransition)
			}
		}
	}
	if found != 1 || !strings.HasSuffix(strings.TrimSpace(string(out)), want) {
		return fmt.Errorf("expected one pending dispatch, got %d", found)
	}
	return nil
}

func matchingCrash() bool {
	return strings.HasPrefix(os.Getenv("PICKUP_DELIVERY"), "delivery-unsent-matching-")
}

func unsentTransfer(ctx context.Context, cell *restoreCluster, name, ns string) error {
	peers := 2
	if matchingCrash() {
		peers = 3
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || cell.name != "active" || len(cell.peers) != peers {
		return fmt.Errorf("expected isolated History in Actions")
	}
	selector := strings.TrimPrefix(os.Getenv("PICKUP_DELIVERY"), "delivery-unsent-")
	selector = strings.TrimPrefix(selector, "matching-")
	holdReply := strings.HasSuffix(selector, "-reply")
	from, to, ok := strings.Cut(strings.TrimSuffix(selector, "-reply"), "-")
	if !ok || (from != "go" && from != "rust") || (to != "go" && to != "rust") {
		return fmt.Errorf("invalid takeover selector")
	}
	id := "unsent-" + uuid.NewString()
	queue := &tq.TaskQueue{Name: id}
	start, err := cell.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: "unsent-client",
		ActivityType: &common.ActivityType{Name: "unsent"}, TaskQueue: queue,
		StartToCloseTimeout: durationpb.New(time.Minute), RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 1},
	})
	if err != nil || start.GetEagerActivityTask() != nil {
		return fmt.Errorf("non-eager start: %v", err)
	}
	run, err := uuid.Parse(start.GetRunId())
	if err != nil {
		return err
	}
	query := &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: run.String()}
	marker := func(label string) error {
		pid := cell.peers[0].Process.Pid
		if label == "accepted" || label == "disconnected" || label == "replayed" {
			pid = cell.peers[1].Process.Pid
		}
		want := fmt.Sprintf("%d %s 1", pid, id)
		return awaitRestoreFor(ctx, 30*time.Second, "transfer boundary "+label+" "+want, func(context.Context) error {
			data, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "transfer-"+label))
			if err != nil || string(data) != want {
				return fmt.Errorf("transfer marker %q expected %q: %v", data, want, err)
			}
			return nil
		})
	}
	history := from
	if matchingCrash() {
		history = "go"
	}
	if err := marker("history-" + history); err != nil {
		return err
	}
	var original *pb.TaskInfo
	count := 0
	if holdReply {
		if err := marker("accepted"); err != nil {
			return err
		}
		original, err = validityTask(ctx, id, 1)
		if err != nil {
			return err
		}
		count = 1
	}
	before, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	base, err := pickupVersion(before)
	if err != nil || base != 2 {
		return fmt.Errorf("initial version=%d: %v", base, err)
	}
	if err := verifyPendingTransfer(ctx, ns, id, run, before, count); err != nil {
		return err
	}
	if holdReply {
		if _, err := os.Stat(filepath.Join(os.Getenv("RESULTS"), "transfer-disconnected")); !os.IsNotExist(err) {
			return fmt.Errorf("first send disconnected before owner loss")
		}
	}
	if matchingCrash() {
		if err := replaceDeliveryPeer(ctx, cell, from, to, "replayed", 1, "matching", "7235"); err != nil {
			return err
		}
		if err := marker("replayed"); err != nil {
			return err
		}
		if _, err := os.Stat(filepath.Join(os.Getenv("RESULTS"), "transfer-disconnected")); !os.IsNotExist(err) {
			return fmt.Errorf("original response canceled before Matching crash")
		}
		for _, i := range []int{0, 2} {
			if _, err := verifiedExecutable(cell.peers[i].Process.Pid, "go"); err != nil {
				return err
			}
		}
		fmt.Printf("fixed History pid=%d Worker pid=%d\n", cell.peers[0].Process.Pid, cell.peers[2].Process.Pid)
	} else {
		if err := deliveryOwner(ctx, cell, from, to, "replacement"); err != nil {
			return err
		}
		if err := marker("replacement"); err != nil {
			return err
		}
		if holdReply {
			for _, label := range []string{"disconnected", "replayed"} {
				if err := marker(label); err != nil {
					return err
				}
			}
			if _, err := os.Stat(filepath.Join(os.Getenv("RESULTS"), "transfer-early")); !os.IsNotExist(err) {
				return fmt.Errorf("original History retried before replacement")
			}
		}
	}
	var queued *pb.TaskInfo
	if err := awaitRestore(ctx, "replacement queued stamp 1", func(ctx context.Context) error {
		queued, err = inspectQueuedTasks(ctx, id, 1, original, count+1)
		return err
	}); err != nil {
		return err
	}
	var ref pb.ChasmComponentRef
	if proto.Unmarshal(queued.ComponentRef, &ref) != nil || ref.GetNamespaceId() != ns || ref.GetBusinessId() != id || ref.GetRunId() != run.String() || ref.GetExecutionVersionedTransition().GetTransitionCount() != 1 {
		return fmt.Errorf("unexpected replacement reference %v", &ref)
	}
	if err := awaitRestore(ctx, "replacement scheduled", func(ctx context.Context) error {
		d, err := cell.workflow.DescribeActivityExecution(ctx, query)
		i := d.GetInfo()
		if err != nil || i.GetAttempt() != 1 || i.GetRunId() != run.String() || i.GetRunState() != enums.PENDING_ACTIVITY_STATE_SCHEDULED {
			return fmt.Errorf("scheduled describe %v: %v", i, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if rows, err := standaloneRows(ctx, "global_active", run); err != nil || rows != before {
		return fmt.Errorf("replacement changed scheduled execution: %v", err)
	}
	poll := func(worker string, timeout time.Duration) (*wf.PollActivityTaskQueueResponse, error) {
		p, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return cell.workflow.PollActivityTaskQueue(p, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: queue, Identity: worker})
	}
	const worker = "unsent-worker"
	task, err := poll(worker, 25*time.Second)
	var token tokens.Task
	if err != nil || task.GetActivityId() != id || task.GetActivityRunId() != run.String() || task.GetAttempt() != 1 || proto.Unmarshal(task.GetTaskToken(), &token) != nil || token.Attempt != 1 || token.ActivityAttemptStamp != 1 || !bytes.Equal(token.ComponentRef, queued.ComponentRef) {
		return fmt.Errorf("initial delivery attempt=%d: %v", task.GetAttempt(), err)
	}
	started, err := standaloneRows(ctx, "global_active", run)
	if err != nil {
		return err
	}
	var a activity.ActivityAttemptState
	for _, row := range strings.Fields(started) {
		cols := strings.Split(row, "|")
		if len(cols) == 3 && cols[0] == hex.EncodeToString([]byte("LastAttempt")) {
			data, err := hex.DecodeString(cols[2])
			if err != nil || proto.Unmarshal(data, &a) != nil {
				return fmt.Errorf("invalid attempt")
			}
		}
	}
	v, err := pickupVersion(started)
	if err != nil || v != base+1 || a.Count != 1 || a.StartedStamp != 1 || a.LastWorkerIdentity != worker || a.StartRequestId == "" || !proto.Equal(task.StartedTime, a.StartedTime) || !bytes.Equal(token.ComponentRef, a.ComponentRef) {
		return fmt.Errorf("invalid durable start version=%d: %v", v, err)
	}
	second, err := poll("unsent-other", 5*time.Second)
	if err != nil || second == nil || proto.Size(second) != 0 {
		return fmt.Errorf("second poll attempt=%d: %v", second.GetAttempt(), err)
	}
	if rows, err := standaloneRows(ctx, "global_active", run); err != nil || rows != started {
		return fmt.Errorf("second poll changed execution: %v", err)
	}
	fmt.Printf("initial pickup version=%d to %d second poll empty\n", base, v)
	return completeDelivered(ctx, cell, query, run, task.TaskToken, worker, a.StartRequestId, 1, 1)
}
