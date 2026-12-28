package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Read actual CHASM rows independently of the History cache.
func standaloneRows(ctx context.Context, db string, run uuid.UUID) (string, error) {
	return readStandaloneRows(ctx, db, run, false)
}

func readStandaloneRows(ctx context.Context, db string, run uuid.UUID, allowEmpty bool) (string, error) {
	query := fmt.Sprintf(`SELECT encode(chasm_path,'hex'), encode(metadata,'hex'), encode(data,'hex')
FROM chasm_node_maps WHERE run_id=decode('%x','hex') ORDER BY chasm_path`, run[:])
	if os.Getenv("FAILBACK_INCREMENTAL") == "true" || os.Getenv("FAILBACK_RECONNECT") == "true" || os.Getenv("FAILBACK_DIVERGENCE") == "true" || os.Getenv("FAILBACK_OVERDUE") == "true" || os.Getenv("FAILBACK_REPEATED_HEARTBEAT") == "true" {
		query += fmt.Sprintf(`; SELECT db_record_version FROM executions WHERE run_id=decode('%x','hex')`, run[:])
	}
	cmd := exec.CommandContext(ctx, "psql", "-X", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", db, "-Atc", query)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	out, err := cmd.CombinedOutput()
	if err != nil || (!allowEmpty && len(out) == 0) {
		return "", fmt.Errorf("standalone rows for %s: %v (%d bytes)", run, err, len(out))
	}
	return string(out), nil
}

func prepareStandaloneHeartbeat(ctx context.Context, cell, returning *restoreCluster, name string, held *failoverActivity, rejected func(error, int) bool) (func() error, error) {
	id := uuid.NewString()
	client := cell.workflow
	start, err := client.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: held.poll.Identity,
		ActivityType: &common.ActivityType{Name: "ownership"}, TaskQueue: held.poll.TaskQueue,
		StartToCloseTimeout: durationpb.New(4 * time.Minute), RequestEagerExecution: true,
	})
	if err != nil {
		fmt.Printf("standalone start code=%v message=%q details=%v\n", status.Code(err), status.Convert(err).Message(), status.Convert(err).Details())
		return nil, err
	}
	run, err := uuid.Parse(start.RunId)
	if err != nil {
		return nil, err
	}
	task := start.GetEagerActivityTask()
	if task == nil {
		task, err = client.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: held.poll.TaskQueue, Identity: held.poll.Identity})
	}
	if err != nil || task.GetActivityId() != id || task.GetActivityRunId() != start.RunId || task.GetAttempt() != 1 || len(task.GetTaskToken()) == 0 {
		return nil, fmt.Errorf("standalone dispatch mismatch: %v", err)
	}
	beat := &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: task.TaskToken, Identity: held.poll.Identity, Details: held.beat}
	if _, err := client.RecordActivityTaskHeartbeat(ctx, beat); err != nil {
		return nil, err
	}
	desc, err := client.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: start.RunId, IncludeHeartbeatDetails: true})
	if err != nil || !proto.Equal(desc.GetInfo().GetHeartbeatDetails(), held.beat) || desc.GetInfo().GetLastHeartbeatTime() == nil {
		return nil, fmt.Errorf("standalone checkpoint mismatch: %v", err)
	}
	fmt.Printf("standalone checkpoint run=%s attempt=%d eager=%t count=%d\n", start.RunId, task.GetAttempt(), start.GetEagerActivityTask() != nil, desc.GetInfo().GetTotalHeartbeatCount())
	if err := awaitRestore(ctx, "standalone checkpoint replicated", func(ctx context.Context) error {
		copy, err := returning.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: start.RunId, IncludeHeartbeatDetails: true})
		i := copy.GetInfo()
		if err != nil || i.GetRunId() != start.RunId || i.GetActivityId() != id || i.GetAttempt() != 1 || i.GetTotalHeartbeatCount() != 1 || !proto.Equal(i.GetHeartbeatDetails(), held.beat) || !proto.Equal(i.GetLastHeartbeatTime(), desc.GetInfo().GetLastHeartbeatTime()) {
			return fmt.Errorf("returning Go checkpoint mismatch: %v %v", i, err)
		}
		_, err = standaloneRows(ctx, "global_active", run)
		return err
	}); err != nil {
		return nil, err
	}
	return func() error {
		before := map[string]string{}
		for _, db := range []string{"global_active", "global_standby"} {
			rows, err := standaloneRows(ctx, db, run)
			if err != nil {
				return err
			}
			before[db] = rows
		}
		for _, route := range []string{"token", "id", "id-current"} {
			identity := "standalone-stale-" + route
			details := &common.Payloads{Payloads: []*common.Payload{{Data: []byte(identity)}}}
			var writeErr error
			if route == "token" {
				_, writeErr = client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: task.TaskToken, Identity: identity, Details: details})
			} else {
				byID := &wf.RecordActivityTaskHeartbeatByIdRequest{Namespace: name, ActivityId: id, Identity: identity, Details: details}
				if route == "id" {
					byID.RunId = start.RunId
				}
				_, writeErr = client.RecordActivityTaskHeartbeatById(ctx, byID)
			}
			for db, original := range before {
				after, err := standaloneRows(ctx, db, run)
				fmt.Printf("standalone heartbeat route=%s db=%s code=%v typed=%t unchanged=%t details=%v\n", route, db, status.Code(writeErr), rejected(writeErr, 0), after == original, status.Convert(writeErr).Details())
				if err != nil || original != after || !rejected(writeErr, 0) {
					return fmt.Errorf("standalone %s: write=%v read=%v", route, writeErr, err)
				}
			}
		}
		result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("completed-" + start.RunId)}}}
		_, err := returning.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
			Namespace: name, TaskToken: task.TaskToken, Identity: held.poll.Identity, Result: result,
		})
		if err != nil {
			return fmt.Errorf("returning Go standalone completion: %w", err)
		}
		closed, err := returning.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: start.RunId, IncludeOutcome: true})
		if err != nil || closed.GetInfo().GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || !proto.Equal(closed.GetOutcome().GetResult(), result) {
			return fmt.Errorf("returning Go standalone outcome mismatch: %v %v", closed, err)
		}
		fmt.Printf("returning Go completed standalone run=%s with original token and exact result\n", start.RunId)
		return nil
	}, nil
}
