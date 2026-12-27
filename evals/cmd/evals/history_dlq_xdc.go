package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"time"

	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	events "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func legacyDLQCrossCluster(ctx context.Context, active, standby *restoreCluster, name string, relay *gapRelay) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || os.Getenv("SQL_PLUGIN") != "postgres12" || standby.name != "standby" || relay == nil {
		return fmt.Errorf("legacy DLQ XDC requires disposable Actions PostgreSQL")
	}
	trace, err := os.Create(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", "legacy-dlq.tsv"))
	if err != nil {
		return err
	}
	defer trace.Close()
	const address = "127.0.0.1:8234"
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, resp any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		call, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		var target peer.Peer
		err := invoke(call, method, req, resp, conn, append(opts, grpc.Peer(&target))...)
		if target.Addr == nil || target.Addr.String() != address {
			return fmt.Errorf("wrong History peer %v: %v", target.Addr, err)
		}
		fmt.Fprintf(trace, "%s\t%s\t%s\t%s\n", address, method, status.Code(err), status.Convert(err).Message())
		return err
	}))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := history.NewHistoryServiceClient(conn)
	db := &workerCluster{restoreCluster: standby}
	desc, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	ns := desc.NamespaceInfo.Id
	request := smokeStartRequest(name)
	request.WorkflowId = shardOneWorkflow(ns)
	request.WorkflowExecutionTimeout = durationpb.New(8 * time.Minute)
	started, err := active.workflow.StartWorkflowExecution(ctx, request)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: request.WorkflowId, RunId: started.RunId}
	want, err := fullLocalHistory(ctx, active.workflow, name, run)
	if err != nil || len(want.GetEvents()) != 2 {
		return fmt.Errorf("source batch: %v %v", want, err)
	}
	data, err := proto.Marshal(&persistence.ReplicationTaskInfo{NamespaceId: ns, WorkflowId: run.WorkflowId, RunId: run.RunId, TaskType: enums.TASK_TYPE_REPLICATION_HISTORY, Version: want.Events[0].Version, FirstEventId: 1, NextEventId: 3})
	if err != nil {
		return err
	}
	queue := func(phase, ids string, ack int64) error {
		rows, err := db.sql(ctx, `SELECT coalesce(string_agg(task_id::text,',' ORDER BY task_id),'') FROM replication_tasks_dlq WHERE source_cluster_name='active' AND shard_id=1`)
		if err != nil || rows != ids {
			return fmt.Errorf("%s pending=%q expected=%q: %v", phase, rows, ids, err)
		}
		encoded, err := db.sql(ctx, `SELECT encode(data,'hex') FROM shards WHERE shard_id=1`)
		if err != nil {
			return err
		}
		blob, err := hex.DecodeString(encoded)
		var shard persistence.ShardInfo
		if err != nil || proto.Unmarshal(blob, &shard) != nil || shard.ReplicationDlqAckLevel["active"] != ack {
			return fmt.Errorf("%s expected ACK %d got %v: %v", phase, ack, shard.ReplicationDlqAckLevel, err)
		}
		return nil
	}
	check := func(phase, ids string, ack int64, applied bool) error {
		if err := queue(phase, ids, ack); err != nil {
			return err
		}
		key := fmt.Sprintf("uuid_send('%s'::uuid)", run.RunId)
		state, err := db.sql(ctx, `SELECT next_event_id FROM executions WHERE shard_id=1 AND run_id=`+key)
		if err != nil || (!applied && state != "") || (applied && state != "3") {
			return fmt.Errorf("%s next_event_id=%q: %v", phase, state, err)
		}
		node, err := db.sql(ctx, `SELECT encode(data,'hex') FROM history_node WHERE shard_id=1 AND tree_id=`+key)
		if err != nil || (!applied && node != "") {
			return fmt.Errorf("%s unexpected history: %v", phase, err)
		}
		if applied {
			var actual events.History
			payload, err := hex.DecodeString(node)
			if err != nil || proto.Unmarshal(payload, &actual) != nil || !proto.Equal(&actual, want) {
				return fmt.Errorf("%s persisted batch mismatch: %v %v", phase, &actual, err)
			}
		}
		fmt.Printf("DLQ XDC %s pending=%q ack=%d next=%q reads=%d\n", phase, ids, ack, state, relay.dlqReads.Load())
		fmt.Fprintf(trace, "%s\t%s\t%d\t%s\n", phase, ids, ack, state)
		return nil
	}
	if _, err := client.PurgeDLQMessages(ctx, &history.PurgeDLQMessagesRequest{ShardId: 1, SourceCluster: "active", InclusiveEndMessageId: 9}); err != nil {
		return err
	}
	if _, err := db.sql(ctx, `INSERT INTO replication_tasks_dlq SELECT 'active',1,id,decode('`+hex.EncodeToString(data)+`','hex'),'Proto3' FROM generate_series(10,11) AS id`); err != nil {
		return err
	}
	if err := check("seed", "10,11", 9, false); err != nil {
		return err
	}
	merge := &history.MergeDLQMessagesRequest{ShardId: 1, SourceCluster: "active", InclusiveEndMessageId: 10, MaximumPageSize: 1, Type: enums.DEAD_LETTER_QUEUE_TYPE_REPLICATION}
	relay.dlqFail.Store(true)
	_, err = client.MergeDLQMessages(ctx, merge)
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "DLQ source read rejected" || relay.dlqReads.Load() == 0 {
		return fmt.Errorf("source failure did not reach target: %v", err)
	}
	if err := check("rejected", "10,11", 9, false); err != nil {
		return err
	}
	relay.dlqFail.Store(false)
	if _, err := db.sql(ctx, `CREATE FUNCTION dlq_cut() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(7241, 10);
  PERFORM pg_sleep(60);
  RAISE EXCEPTION 'DLQ cut timed out';
END $$;
CREATE TRIGGER dlq_cut BEFORE DELETE ON replication_tasks_dlq FOR EACH ROW
WHEN (OLD.shard_id=1 AND OLD.source_cluster_name='active' AND OLD.task_id=10) EXECUTE FUNCTION dlq_cut()`); err != nil {
		return err
	}
	interrupted := make(chan error, 1)
	go func() {
		_, err := client.MergeDLQMessages(ctx, merge)
		interrupted <- err
	}()
	const cut = ` FROM pg_locks WHERE locktype='advisory' AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND classid=7241 AND objid=10 AND granted`
	if err := awaitRestore(ctx, "DLQ delete blocked", func(ctx context.Context) error {
		locked, err := db.sql(ctx, `SELECT count(*)`+cut)
		if err != nil || locked != "1" {
			return fmt.Errorf("delete gate %q: %v", locked, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := check("before-kill", "10,11", 9, true); err != nil {
		return err
	}
	old := standby.peers[0]
	if err := old.Process.Kill(); err != nil {
		return err
	}
	standby.peers[0] = nil
	if err := old.Wait(); err == nil || old.ProcessState.Success() {
		return fmt.Errorf("History did not crash")
	}
	if err := <-interrupted; status.Code(err) != codes.Unavailable {
		return fmt.Errorf("unexpected interrupted merge: %v", err)
	}
	if _, err := db.sql(ctx, `SELECT pg_terminate_backend(pid)`+cut); err != nil {
		return err
	}
	if _, err := db.sql(ctx, `DROP TRIGGER dlq_cut ON replication_tasks_dlq; DROP FUNCTION dlq_cut()`); err != nil {
		return err
	}
	if err := check("after-kill", "10,11", 9, true); err != nil {
		return err
	}
	restarted, err := standby.launch(ctx, old.Path, "dlq-restart", "history")
	if err != nil {
		return err
	}
	standby.peers[0] = restarted
	fmt.Fprintf(trace, "restart\t%s\t%d\t%d\n", old.Path, old.Process.Pid, restarted.Process.Pid)
	if err := awaitRestore(ctx, "recovered DLQ", func(ctx context.Context) error {
		page, err := client.GetDLQMessages(ctx, &history.GetDLQMessagesRequest{ShardId: 1, SourceCluster: "active", InclusiveEndMessageId: 11, MaximumPageSize: 2, Type: merge.Type})
		items := page.GetReplicationTasks()
		if err != nil || len(items) != 2 || items[0].SourceTaskId != 10 || items[1].SourceTaskId != 11 {
			return fmt.Errorf("restart page %v: %v", page, err)
		}
		return nil
	}); err != nil {
		return err
	}
	for _, phase := range []string{"recover", "replay"} {
		before := relay.dlqReads.Load()
		resp, err := client.MergeDLQMessages(ctx, merge)
		if err != nil || len(resp.GetNextPageToken()) != 0 || relay.dlqReads.Load() <= before {
			return fmt.Errorf("%s source read: %v %v", phase, resp, err)
		}
		pending := "11"
		if phase == "replay" {
			pending = ""
		}
		if err := check(phase, pending, merge.InclusiveEndMessageId, true); err != nil {
			return err
		}
		merge.InclusiveEndMessageId++
	}
	apply := func(kind enums.TaskType, first, next int64) error {
		id := merge.InclusiveEndMessageId
		descriptor := &persistence.ReplicationTaskInfo{NamespaceId: ns, WorkflowId: run.WorkflowId, RunId: run.RunId, TaskType: kind, Version: want.Events[0].Version, FirstEventId: first, NextEventId: next}
		if kind == enums.TASK_TYPE_REPLICATION_SYNC_ACTIVITY {
			descriptor.ScheduledEventId = 5
		}
		blob, err := proto.Marshal(descriptor)
		if err != nil {
			return err
		}
		if _, err := db.sql(ctx, fmt.Sprintf(`INSERT INTO replication_tasks_dlq VALUES ('active',1,%d,decode('%x','hex'),'Proto3')`, id, blob)); err != nil {
			return err
		}
		before := relay.dlqReads.Load()
		_, err = client.MergeDLQMessages(ctx, merge)
		if relay.dlqReads.Load() <= before {
			return fmt.Errorf("%s missing source read: %v", kind, err)
		}
		if kind == enums.TASK_TYPE_REPLICATION_SYNC_HSM {
			if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "unknown replication task" {
				return fmt.Errorf("HSM rejection: %v", err)
			}
			return queue("unsupported HSM", fmt.Sprint(id), id-1)
		}
		if err != nil {
			return fmt.Errorf("merge %d %s: %w", id, kind, err)
		}
		merge.InclusiveEndMessageId++
		return queue(kind.String(), "", id)
	}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: request.TaskQueue, Identity: request.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) {
		return fmt.Errorf("workflow task: %v %v", task, err)
	}
	schedule := &command.ScheduleActivityTaskCommandAttributes{ActivityId: "retry", ActivityType: &common.ActivityType{Name: "dlq"}, TaskQueue: request.TaskQueue, StartToCloseTimeout: durationpb.New(time.Minute), RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(2 * time.Minute), MaximumAttempts: 3}}
	_, err = active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Commands: []*command.Command{{CommandType: api.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule}}}})
	if err != nil {
		return err
	}
	for _, bounds := range [][2]int64{{3, 4}, {4, 6}} {
		if err := apply(enums.TASK_TYPE_REPLICATION_HISTORY, bounds[0], bounds[1]); err != nil {
			return err
		}
	}
	activity, err := active.workflow.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: request.TaskQueue, Identity: request.Identity})
	if err != nil || !proto.Equal(activity.GetWorkflowExecution(), run) || activity.GetAttempt() != 1 {
		return fmt.Errorf("activity: %v %v", activity, err)
	}
	failed := &failure.Failure{Message: "dlq-retry", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "temporary"}}}
	if _, err := active.workflow.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: activity.TaskToken, Failure: failed, Identity: request.Identity}); err != nil {
		return err
	}
	read := func() (*persistence.WorkflowMutableState, error) {
		response, err := client.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: ns, Execution: run})
		return response.GetDatabaseMutableState(), err
	}
	for _, phase := range []string{"activity", "activity-replay"} {
		if err := apply(enums.TASK_TYPE_REPLICATION_SYNC_ACTIVITY, 0, 0); err != nil {
			return err
		}
		state, err := read()
		pending := state.GetActivityInfos()[5]
		if err != nil || state.GetNextEventId() != 6 || pending.GetAttempt() != 2 || pending.GetRetryLastFailure().GetMessage() != failed.Message || pending.GetStartedEventId() != 0 {
			return fmt.Errorf("%s persisted retry %v: %v", phase, pending, err)
		}
		fmt.Printf("DLQ XDC %s ack=%d attempt=2 next=6\n", phase, merge.InclusiveEndMessageId-1)
	}
	if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Reason: "dlq-close"}); err != nil {
		return err
	}
	if err := apply(enums.TASK_TYPE_REPLICATION_HISTORY, 6, 7); err != nil {
		return err
	}
	for _, phase := range []string{"snapshot", "snapshot-replay"} {
		if err := apply(enums.TASK_TYPE_REPLICATION_SYNC_WORKFLOW_STATE, 0, 0); err != nil {
			return err
		}
		state, err := read()
		if err != nil || state.GetNextEventId() != 7 || state.GetExecutionState().GetStatus() != api.WORKFLOW_EXECUTION_STATUS_TERMINATED {
			return fmt.Errorf("%s persisted close %v: %v", phase, state.GetExecutionState(), err)
		}
		fmt.Printf("DLQ XDC %s ack=%d terminated next=7\n", phase, merge.InclusiveEndMessageId-1)
	}
	return apply(enums.TASK_TYPE_REPLICATION_SYNC_HSM, 0, 0)
}
