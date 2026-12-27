package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/history/v1"
	hsvc "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Keep the synthetic IDs beyond the queue processors' allocated range, even after takeover.
const immediateBase int64 = 1 << 55

func (r *taskReadback) exerciseImmediate(ctx context.Context, h hsvc.HistoryServiceClient, shard int32, ns string, run *commonpb.WorkflowExecution) error {
	db := os.Getenv("DBNAME")
	if os.Getenv("GITHUB_ACTIONS") != "true" || (db != "temporal_baseline" && db != "temporal_rust_history") ||
		os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || os.Getenv("SQL_USER") != "temporal" {
		return fmt.Errorf("immediate task fixture requires disposable Actions PostgreSQL")
	}
	var sql strings.Builder
	sql.WriteString("BEGIN;\n")
	epoch := timestamppb.New(time.Unix(0, 0))
	for _, spec := range []struct {
		category int32
		table    string
		kind     enums.TaskType
	}{
		{1, "transfer_tasks", enums.TASK_TYPE_TRANSFER_WORKFLOW_TASK},
		{4, "visibility_tasks", enums.TASK_TYPE_VISIBILITY_START_EXECUTION},
	} {
		fixture := &taskReadback{request: &admin.ListHistoryTasksRequest{ShardId: shard, Category: spec.category, BatchSize: 2, TaskRange: &history.TaskRange{
			InclusiveMinTaskKey: &history.TaskKey{FireTime: epoch, TaskId: immediateBase},
			ExclusiveMaxTaskKey: &history.TaskKey{FireTime: epoch, TaskId: immediateBase + 10},
		}}}
		if err := fixture.check(ctx, h, nil, nil); err != nil {
			return err
		}
		for i := range int64(5) {
			id, version := immediateBase+2*i, 100+i
			// An embedded ID different from the row key detects leaking the serialized ID.
			var task proto.Message
			if spec.category == 1 {
				task = &persistence.TransferTaskInfo{NamespaceId: ns, WorkflowId: run.WorkflowId, RunId: run.RunId, TaskType: spec.kind, TaskQueue: "immediate-eval", ScheduledEventId: 2, Version: version, TaskId: i + 1}
			} else {
				task = &persistence.VisibilityTaskInfo{NamespaceId: ns, WorkflowId: run.WorkflowId, RunId: run.RunId, TaskType: spec.kind, Version: version, TaskId: i + 1}
			}
			blob, err := proto.Marshal(task)
			if err != nil {
				return err
			}
			fmt.Fprintf(&sql, "INSERT INTO %s (shard_id, task_id, data, data_encoding) VALUES (%d, %d, decode('%x','hex'), 'Proto3');\n", spec.table, shard, id, blob)
			fixture.keep = append(fixture.keep, &admin.Task{NamespaceId: ns, WorkflowId: run.WorkflowId, RunId: run.RunId, TaskId: id, TaskType: spec.kind, FireTime: epoch, Version: version})
		}
		r.immediate = append(r.immediate, fixture)
	}
	sql.WriteString("COMMIT;\n")
	cmd := exec.CommandContext(ctx, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "-d", db)
	cmd.Env = []string{"PGPASSWORD=" + os.Getenv("SQL_PASSWORD")}
	cmd.Stdin = strings.NewReader(sql.String())
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("seed immediate tasks: %w: %s", err, output)
	}
	for i, fixture := range r.immediate {
		if err := fixture.check(ctx, h, nil, fixture.keep); err != nil {
			return err
		}
		first, err := fixture.page(ctx, h, nil)
		if err != nil || len(first.GetNextPageToken()) == 0 {
			return fmt.Errorf("missing immediate token: %v", err)
		}
		fixture.token = first.NextPageToken
		if err := fixture.check(ctx, h, fixture.token, fixture.keep[2:]); err != nil {
			return err
		}
		index := 2 + i
		victim := fixture.keep[index]
		fixture.keep = append(fixture.keep[:index], fixture.keep[index+1:]...)
		for attempt := range 2 {
			response, err := h.RemoveTask(ctx, &hsvc.RemoveTaskRequest{ShardId: shard, Category: fixture.request.Category, VisibilityTime: epoch, TaskId: victim.TaskId})
			if err != nil || !proto.Equal(response, &hsvc.RemoveTaskResponse{}) {
				return fmt.Errorf("remove immediate category %d attempt %d: %v %v", fixture.request.Category, attempt, response, err)
			}
			if err := fixture.verifyImmediate(ctx, h); err != nil {
				return err
			}
		}
		fmt.Printf("immediate category %d pages 2/2/1 removed %d twice, four exact survivors\n", fixture.request.Category, victim.TaskId)
	}
	return nil
}

func (r *taskReadback) verifyImmediate(ctx context.Context, h hsvc.HistoryServiceClient) error {
	if err := r.check(ctx, h, nil, r.keep); err != nil {
		return err
	}
	return r.check(ctx, h, r.token, r.keep[2:])
}
