package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Read actual CHASM rows independently of the History cache.
func standaloneRows(ctx context.Context, db string, run uuid.UUID) (string, error) {
	query := fmt.Sprintf(`SELECT encode(chasm_path,'hex'), encode(metadata,'hex'), encode(data,'hex')
FROM chasm_node_maps WHERE run_id=decode('%x','hex') ORDER BY chasm_path`, run[:])
	cmd := exec.CommandContext(ctx, "psql", "-X", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", db, "-Atc", query)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	out, err := cmd.CombinedOutput()
	if err != nil || len(out) == 0 {
		return "", fmt.Errorf("standalone rows for %s: %v (%d bytes)", run, err, len(out))
	}
	return string(out), nil
}

func prepareStandaloneHeartbeat(ctx context.Context, cell *restoreCluster, name string, held *failoverActivity, rejected func(error, int) bool) (func() error, error) {
	id := uuid.NewString()
	client := cell.workflow
	start, err := client.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
		Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: held.poll.Identity,
		ActivityType: &common.ActivityType{Name: "ownership"}, TaskQueue: held.poll.TaskQueue,
		StartToCloseTimeout: durationpb.New(4 * time.Minute), RequestEagerExecution: true,
	})
	if err != nil {
		fmt.Printf("standalone start code=%v message=%q details=%v\n", status.Code(err), status.Convert(err).Message(), status.Convert(err).Details())
		if os.Getenv("RESTORE_RUST_PEERS") == "receiver" && status.Code(err) == codes.Unimplemented && status.Convert(err).Message() == "" && len(status.Convert(err).Details()) == 0 {
			return nil, nil // No Rust ActivityService or live component to probe.
		}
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
	if err := awaitRestore(ctx, "standalone checkpoint replicated", func(ctx context.Context) error {
		_, err := standaloneRows(ctx, "global_active", run)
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
		return nil
	}, nil
}
