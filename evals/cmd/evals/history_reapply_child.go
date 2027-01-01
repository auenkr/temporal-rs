package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	dep "go.temporal.io/server/api/deployment/v1"
	server "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func childPreTransfer(suite context.Context, active *restoreCluster, db *workerCluster, name, ns, target, mode string) error {
	ctx, cancel := context.WithTimeout(suite, 90*time.Second)
	defer cancel()
	parent, child := smokeStartRequest(name), smokeStartRequest(name)
	parent.VersioningOverride = childOverride(false)
	if err := seedChildQueue(ctx, ns, parent.TaskQueue.Name, enums.TASK_QUEUE_TYPE_WORKFLOW); err != nil {
		return err
	}
	kind := enums.TASK_QUEUE_TYPE_WORKFLOW
	if mode == "absent" {
		kind = enums.TASK_QUEUE_TYPE_ACTIVITY
	}
	if err := seedChildQueue(ctx, ns, child.TaskQueue.Name, kind); err != nil {
		return err
	}
	client := active.workflow
	started, err := client.StartWorkflowExecution(ctx, parent)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: parent.WorkflowId, RunId: started.RunId}
	hold := filepath.Join(os.Getenv("RESULTS"), "child-pre", run.RunId)
	if err := os.WriteFile(hold, nil, 0600); err != nil {
		return err
	}
	defer os.Remove(hold)
	poll, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: parent.TaskQueue, Identity: parent.Identity, DeploymentOptions: childWorker()})
	if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) {
		return fmt.Errorf("parent poll: %v", err)
	}
	attrs := &command.StartChildWorkflowExecutionCommandAttributes{
		Namespace: name, WorkflowId: child.WorkflowId, WorkflowType: child.WorkflowType, TaskQueue: child.TaskQueue,
		WorkflowExecutionTimeout: child.WorkflowExecutionTimeout, WorkflowTaskTimeout: child.WorkflowTaskTimeout,
	}
	var override *workflow.VersioningOverride
	var version *deployment.WorkerDeploymentVersion
	switch mode {
	case "inherited":
		override = parent.VersioningOverride
		version = override.GetPinned().GetVersion()
	case "explicit":
		override = &workflow.VersioningOverride{Override: &workflow.VersioningOverride_AutoUpgrade{AutoUpgrade: true}}
		attrs.VersioningOverride = override
	}
	spawn := &command.Command{CommandType: enums.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
		Attributes: &command.Command_StartChildWorkflowExecutionCommandAttributes{StartChildWorkflowExecutionCommandAttributes: attrs}}
	_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: poll.TaskToken, Identity: parent.Identity, Commands: []*command.Command{spawn}, DeploymentOptions: childWorker(), VersioningBehavior: enums.VERSIONING_BEHAVIOR_PINNED})
	if err != nil {
		return err
	}
	key := uuid.MustParse(run.RunId)
	var record int64
	var requestID string
	held := func(call context.Context) error {
		marker, err := os.ReadFile(fmt.Sprintf("%s.%d", hold, active.peers[0].Process.Pid))
		if err != nil || len(marker) == 0 {
			return fmt.Errorf("waiting for held transfer: %v", err)
		}
		row, err := db.sql(call, fmt.Sprintf(`SELECT e.db_record_version,encode(m.data,'hex') FROM executions e
JOIN child_execution_info_maps m USING(shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=6 AND m.initiated_id=5
AND NOT EXISTS (SELECT 1 FROM executions WHERE workflow_id='%s')`, key[:], child.WorkflowId))
		if err != nil {
			return err
		}
		var encoded string
		if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &record, &encoded); err != nil {
			return err
		}
		data, err := hex.DecodeString(encoded)
		var pending persistence.ChildExecutionInfo
		if err != nil || proto.Unmarshal(data, &pending) != nil || pending.StartedRunId != "" || pending.CreateRequestId != string(marker) || (requestID != "" && requestID != string(marker)) {
			return fmt.Errorf("invalid pending link %v", &pending)
		}
		requestID = string(marker)
		return nil
	}
	if err := awaitRestoreFor(ctx, 20*time.Second, "source transfer held", held); err != nil {
		return err
	}
	swap := resetSwap{target: target, nextID: 6}
	if err := swap.replace(suite, active, db, parent, run.RunId, record); err != nil {
		return err
	}
	if err := awaitRestoreFor(ctx, 20*time.Second, "replacement transfer held", held); err != nil {
		return err
	}
	if err := os.Remove(hold); err != nil {
		return err
	}
	return awaitRestoreFor(ctx, 30*time.Second, "duplicate child start verified", func(call context.Context) error {
		history, err := fullLocalHistory(call, client, name, run)
		if err != nil || len(history.GetEvents()) != 7 {
			return fmt.Errorf("parent history %v: %v", history, err)
		}
		link := history.Events[5].GetChildWorkflowExecutionStartedEventAttributes()
		execution := link.GetWorkflowExecution()
		reply, err := os.ReadFile(hold + ".reply")
		if err != nil || link.GetInitiatedEventId() != 5 || execution.GetWorkflowId() != child.WorkflowId || string(reply) != execution.GetRunId()+" "+execution.GetRunId()+" "+requestID {
			return fmt.Errorf("duplicate reply %s child %v: %v", reply, link, err)
		}
		childHistory, err := fullLocalHistory(call, client, name, execution)
		if err != nil || len(childHistory.GetEvents()) != 2 {
			return fmt.Errorf("child history %v: %v", childHistory, err)
		}
		first := childHistory.Events[0].GetWorkflowExecutionStartedEventAttributes()
		if !proto.Equal(first.GetParentWorkflowExecution(), run) || first.GetParentInitiatedEventId() != 5 || !proto.Equal(first.GetVersioningOverride(), override) || !proto.Equal(first.GetInheritedPinnedVersion(), version) || first.GetInheritedAutoUpgradeInfo() != nil {
			return fmt.Errorf("child inheritance: %v", first)
		}
		fmt.Printf("child pre-transfer verified target=%s mode=%s run=%s request=%s\n", target, mode, execution.RunId, requestID)
		return nil
	})
}

func childWorker() *deployment.WorkerDeploymentOptions {
	return &deployment.WorkerDeploymentOptions{DeploymentName: "child-test", BuildId: "member", WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED}
}

func childOverride(once bool) *workflow.VersioningOverride {
	worker := childWorker()
	version := &deployment.WorkerDeploymentVersion{DeploymentName: worker.DeploymentName, BuildId: worker.BuildId}
	if once {
		return &workflow.VersioningOverride{Override: &workflow.VersioningOverride_OneTime{OneTime: &workflow.VersioningOverride_OneTimeOverride{TargetDeploymentVersion: version}}}
	}
	return &workflow.VersioningOverride{Override: &workflow.VersioningOverride_Pinned{Pinned: &workflow.VersioningOverride_PinnedOverride{
		Behavior: workflow.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED, Version: version,
	}}}
}

func seedChildQueue(ctx context.Context, ns, queue string, kind enums.TaskQueueType) error {
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	worker := childWorker()
	_, err = matching.NewMatchingServiceClient(conn).SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
		NamespaceId: ns, TaskQueue: queue, DeploymentName: worker.DeploymentName, TaskQueueTypes: []enums.TaskQueueType{kind},
		UpsertVersionsData: map[string]*dep.WorkerDeploymentVersionData{worker.BuildId: {Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, RevisionNumber: 1}},
	})
	return err
}

func checkChildMembership(ctx context.Context, client wf.WorkflowServiceClient, name, ns string, once, malformed bool) error {
	parent, child := smokeStartRequest(name), smokeStartRequest(name)
	if err := seedChildQueue(ctx, ns, child.TaskQueue.Name, enums.TASK_QUEUE_TYPE_ACTIVITY); err != nil {
		return err
	}
	started, err := client.StartWorkflowExecution(ctx, parent)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: parent.WorkflowId, RunId: started.RunId}
	poll, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: parent.TaskQueue, Identity: parent.Identity})
	if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) {
		return fmt.Errorf("invalid rejection task: %v", err)
	}
	attrs := &command.StartChildWorkflowExecutionCommandAttributes{
		Namespace: name, WorkflowId: child.WorkflowId, WorkflowType: child.WorkflowType, TaskQueue: child.TaskQueue,
		WorkflowExecutionTimeout: child.WorkflowExecutionTimeout, WorkflowTaskTimeout: child.WorkflowTaskTimeout, VersioningOverride: childOverride(once),
	}
	if malformed {
		if once {
			attrs.VersioningOverride.GetOneTime().TargetDeploymentVersion = nil
		} else {
			attrs.VersioningOverride.GetPinned().Version = nil
		}
	}
	spawn := &command.Command{CommandType: enums.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
		Attributes: &command.Command_StartChildWorkflowExecutionCommandAttributes{StartChildWorkflowExecutionCommandAttributes: attrs}}
	_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: poll.TaskToken, Identity: parent.Identity, Commands: []*command.Command{spawn}})
	if malformed {
		if status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("malformed override status: %v", err)
		}
		history, err := fullLocalHistory(ctx, client, name, run)
		if err != nil || len(history.GetEvents()) != 5 || history.Events[3].GetWorkflowTaskFailedEventAttributes().GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES {
			return fmt.Errorf("malformed override history: %v: %v", history, err)
		}
		fmt.Printf("malformed override rejected once=%t\n", once)
		return nil
	}
	if err != nil {
		return err
	}
	if err := awaitRestoreFor(ctx, 15*time.Second, "activity-only child rejected", func(call context.Context) error {
		history, err := fullLocalHistory(call, client, name, run)
		if err != nil || len(history.GetEvents()) != 7 {
			return fmt.Errorf("child rejection history %v: %v", history, err)
		}
		failed := history.Events[5].GetStartChildWorkflowExecutionFailedEventAttributes()
		if failed.GetInitiatedEventId() != 5 || failed.GetWorkflowId() != child.WorkflowId || failed.GetCause() != enums.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE {
			return fmt.Errorf("wrong rejection: %v", failed)
		}
		return nil
	}); err != nil {
		return err
	}
	_, err = client.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: name, Execution: &common.WorkflowExecution{WorkflowId: child.WorkflowId}})
	if status.Code(err) != codes.NotFound {
		return fmt.Errorf("unexpected rejected child lookup: %v", err)
	}
	return nil
}

func checkChildContinuation(ctx context.Context, client wf.WorkflowServiceClient, name, ns string, member bool) error {
	source, target := smokeStartRequest(name), smokeStartRequest(name)
	source.VersioningOverride = childOverride(false)
	if err := seedChildQueue(ctx, ns, source.TaskQueue.Name, enums.TASK_QUEUE_TYPE_WORKFLOW); err != nil {
		return err
	}
	kind := enums.TASK_QUEUE_TYPE_ACTIVITY
	if member {
		kind = enums.TASK_QUEUE_TYPE_WORKFLOW
	}
	if err := seedChildQueue(ctx, ns, target.TaskQueue.Name, kind); err != nil {
		return err
	}
	started, err := client.StartWorkflowExecution(ctx, source)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: source.WorkflowId, RunId: started.RunId}
	poll, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: source.TaskQueue, Identity: source.Identity, DeploymentOptions: childWorker()})
	if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) {
		return fmt.Errorf("invalid continuation task: %v", err)
	}
	next := &command.Command{CommandType: enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
		Attributes: &command.Command_ContinueAsNewWorkflowExecutionCommandAttributes{ContinueAsNewWorkflowExecutionCommandAttributes: &command.ContinueAsNewWorkflowExecutionCommandAttributes{TaskQueue: target.TaskQueue}}}
	_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: poll.TaskToken, Identity: source.Identity, Commands: []*command.Command{next}, DeploymentOptions: childWorker(), VersioningBehavior: enums.VERSIONING_BEHAVIOR_PINNED})
	if err != nil {
		return err
	}
	history, err := fullLocalHistory(ctx, client, name, &common.WorkflowExecution{WorkflowId: source.WorkflowId})
	if err != nil || len(history.GetEvents()) == 0 || len(history.Events) > 2 {
		return fmt.Errorf("successor history %v: %v", history, err)
	}
	first := history.Events[0].GetWorkflowExecutionStartedEventAttributes()
	if (len(history.Events) == 1 && first.GetFirstWorkflowTaskBackoff().AsDuration() <= 0) ||
		(len(history.Events) == 2 && history.Events[1].GetWorkflowTaskScheduledEventAttributes() == nil) {
		return fmt.Errorf("unexpected successor scheduling: %v", history)
	}
	var override *workflow.VersioningOverride
	var version *deployment.WorkerDeploymentVersion
	if member {
		override = source.VersioningOverride
		version = override.GetPinned().GetVersion()
	}
	if first.GetContinuedExecutionRunId() != run.RunId || first.GetTaskQueue().GetName() != target.TaskQueue.Name || !proto.Equal(first.GetVersioningOverride(), override) || !proto.Equal(first.GetInheritedPinnedVersion(), version) {
		return fmt.Errorf("cross-queue inheritance member=%t: %v", member, first)
	}
	fmt.Printf("cross-queue inheritance member=%t verified\n", member)
	return nil
}

func resetChildRedirect(suite context.Context, active *restoreCluster, db *workerCluster, name, ns, target string, deleted bool, relay *childRelay) error {
	ctx, cancel := context.WithTimeout(suite, 3*time.Minute)
	defer cancel()
	parent, child := smokeStartRequest(name), smokeStartRequest(name)
	if deleted {
		parent.WorkflowExecutionTimeout = durationpb.New(5 * time.Minute)
		child.WorkflowExecutionTimeout = durationpb.New(5 * time.Minute)
	}
	c := active.workflow
	start, err := c.StartWorkflowExecution(ctx, parent)
	if err != nil {
		return err
	}
	base := &common.WorkflowExecution{WorkflowId: parent.WorkflowId, RunId: start.RunId}
	targeted := os.Getenv("REAPPLY_CHILD_TARGETED") == "true"
	task := func(req *wf.StartWorkflowExecutionRequest, run *common.WorkflowExecution, started int64, commands ...*command.Command) error {
		var options *deployment.WorkerDeploymentOptions
		behavior := enums.VERSIONING_BEHAVIOR_UNSPECIFIED
		if targeted && req == child {
			options = childWorker()
			behavior = enums.VERSIONING_BEHAVIOR_PINNED
		}
		poll, err := c.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity, DeploymentOptions: options})
		if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) || poll.GetStartedEventId() != started {
			return fmt.Errorf("task expected %d got %v: %v", started, poll, err)
		}
		_, err = c.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: poll.TaskToken, Identity: req.Identity, Commands: commands, DeploymentOptions: options, VersioningBehavior: behavior})
		return err
	}
	attrs := &command.StartChildWorkflowExecutionCommandAttributes{
		Namespace: name, WorkflowId: child.WorkflowId, WorkflowType: child.WorkflowType, TaskQueue: child.TaskQueue,
		ParentClosePolicy: enums.PARENT_CLOSE_POLICY_TERMINATE, WorkflowExecutionTimeout: child.WorkflowExecutionTimeout, WorkflowTaskTimeout: child.WorkflowTaskTimeout,
	}
	if os.Getenv("REAPPLY_CHILD_AUTO") == "true" {
		attrs.VersioningOverride = &workflow.VersioningOverride{Override: &workflow.VersioningOverride_AutoUpgrade{AutoUpgrade: true}}
	}
	if targeted {
		if err := seedChildQueue(ctx, ns, child.TaskQueue.Name, enums.TASK_QUEUE_TYPE_WORKFLOW); err != nil {
			return err
		}
		attrs.VersioningOverride = childOverride(deleted)
	}
	spawn := &command.Command{CommandType: enums.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
		Attributes: &command.Command_StartChildWorkflowExecutionCommandAttributes{StartChildWorkflowExecutionCommandAttributes: attrs}}
	if err := task(parent, base, 3, spawn); err != nil {
		return err
	}
	if err := task(parent, base, 8); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, c, name, base)
	if err != nil || len(h.GetEvents()) != 9 || h.Events[8].GetWorkflowTaskCompletedEventAttributes() == nil {
		return fmt.Errorf("parent checkpoint %v: %v", h, err)
	}
	execution := h.Events[5].GetChildWorkflowExecutionStartedEventAttributes().GetWorkflowExecution()
	if !proto.Equal(h.Events[4].GetStartChildWorkflowExecutionInitiatedEventAttributes().GetVersioningOverride(), attrs.VersioningOverride) {
		return fmt.Errorf("child initiation override mismatch")
	}
	if execution.GetWorkflowId() != child.WorkflowId || execution.GetRunId() == "" {
		return fmt.Errorf("started child %v", execution)
	}
	current := base
	for hop := 1; hop <= 2; hop++ {
		resp, err := c.ResetWorkflowExecution(ctx, &wf.ResetWorkflowExecutionRequest{Namespace: name, WorkflowExecution: current, WorkflowTaskFinishEventId: 9, RequestId: uuid.NewString(), Reason: "pending child"})
		if err != nil {
			return fmt.Errorf("reset hop %d: %w", hop, err)
		}
		next := &common.WorkflowExecution{WorkflowId: parent.WorkflowId, RunId: resp.RunId}
		fork, err := fullLocalHistory(ctx, c, name, next)
		if err != nil || len(fork.GetEvents()) != 10 || fork.Events[8].GetWorkflowTaskFailedEventAttributes().GetBaseRunId() != current.RunId || fork.Events[8].GetWorkflowTaskFailedEventAttributes().GetNewRunId() != next.RunId || fork.Events[9].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("reset hop %d history %v: %v", hop, fork, err)
		}
		id := uuid.MustParse(current.RunId)
		raw, err := db.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM executions WHERE run_id=decode('%x','hex')", id[:]))
		data, decode := hex.DecodeString(raw)
		var info persistence.WorkflowExecutionInfo
		if err != nil || decode != nil || proto.Unmarshal(data, &info) != nil || info.ResetRunId != next.RunId || !info.WorkflowWasReset {
			return fmt.Errorf("reset link %s -> %s got %s: %v", current.RunId, next.RunId, info.ResetRunId, err)
		}
		id = uuid.MustParse(next.RunId)
		raw, err = db.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM child_execution_info_maps WHERE run_id=decode('%x','hex') AND initiated_id=5", id[:]))
		data, decode = hex.DecodeString(raw)
		var pending persistence.ChildExecutionInfo
		if err != nil || decode != nil || proto.Unmarshal(data, &pending) != nil || pending.StartedRunId != execution.RunId || pending.StartedEventId != 6 {
			return fmt.Errorf("redirect pending %v: %v", &pending, err)
		}
		fmt.Printf("child reset hop=%d parent=%s successor=%s child=%s\n", hop, current.RunId, next.RunId, execution.RunId)
		current = next
	}
	want := "Pending child execution not found."
	if deleted {
		if _, err := c.DeleteWorkflowExecution(ctx, &wf.DeleteWorkflowExecutionRequest{Namespace: name, WorkflowExecution: base}); err != nil {
			return err
		}
		key := uuid.MustParse(base.RunId)
		if err := awaitRestoreFor(ctx, 120*time.Second, "recorded parent deletion", func(ctx context.Context) error {
			count, err := db.sql(ctx, fmt.Sprintf("SELECT count(*) FROM executions WHERE run_id=decode('%x','hex')", key[:]))
			if err != nil || count != "0" {
				return fmt.Errorf("remaining parent rows=%s: %v", count, err)
			}
			return nil
		}); err != nil {
			return err
		}
		want = fmt.Sprintf("workflow execution not found for workflow ID %q and run ID %q", base.WorkflowId, base.RunId)
		fmt.Printf("removed recorded parent=%s current=%s\n", base.RunId, current.RunId)
	}
	hold := ""
	if target != "" && os.Getenv("REAPPLY_CHILD_CRASH") == "true" {
		if _, err := uuid.Parse(execution.RunId); err != nil {
			return err
		}
		hold = filepath.Join(os.Getenv("RESULTS"), "child-gate", execution.RunId)
		if err := os.WriteFile(hold, nil, 0600); err != nil {
			return err
		}
		defer os.Remove(hold)
	} else if target != "" {
		if err := swapPendingChild(suite, ctx, active, db, parent, base, current, execution, target, deleted, ""); err != nil {
			return err
		}
	}
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	notify := &historyservice.RecordChildExecutionCompletedRequest{NamespaceId: ns, ParentExecution: base, ParentInitiatedId: 5, ParentInitiatedVersion: h.Events[4].Version, ChildExecution: execution, ChildFirstExecutionRunId: uuid.NewString()}
	reject := func() error {
		_, err := historyservice.NewHistoryServiceClient(conn).RecordChildExecutionCompleted(ctx, notify, grpc.WaitForReady(hold != ""))
		if status.Code(err) != codes.NotFound || status.Convert(err).Message() != want {
			return fmt.Errorf("redirect rejection: %v", err)
		}
		return nil
	}
	if err := reject(); err != nil {
		return err
	}
	if deleted {
		notify.ChildFirstExecutionRunId = ""
		if err := reject(); err != nil {
			return err
		}
		notify.ChildFirstExecutionRunId = execution.RunId
		notify.ParentInitiatedVersion++
		if err := reject(); err != nil {
			return err
		}
		notify.ParentInitiatedVersion--
	}
	if relay != nil {
		relay.arm(base, execution)
	}
	result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("after-two-resets")}}}
	if err := task(child, execution, 3, &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{Result: result}}}); err != nil {
		return err
	}
	closed, err := fullLocalHistory(ctx, c, name, execution)
	if err != nil || len(closed.GetEvents()) != 5 || !proto.Equal(closed.Events[0].GetWorkflowExecutionStartedEventAttributes().GetParentWorkflowExecution(), base) {
		return fmt.Errorf("child history %v: %v", closed, err)
	}
	if !proto.Equal(closed.Events[0].GetWorkflowExecutionStartedEventAttributes().GetVersioningOverride(), attrs.VersioningOverride) {
		return fmt.Errorf("child start override mismatch")
	}
	if targeted {
		key := uuid.MustParse(execution.RunId)
		raw, err := db.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM executions WHERE run_id=decode('%x','hex')", key[:]))
		if err != nil {
			return err
		}
		var stored persistence.WorkflowExecutionInfo
		data, err := hex.DecodeString(raw)
		var expected *workflow.VersioningOverride
		if !deleted {
			expected = attrs.VersioningOverride
		}
		if err != nil || proto.Unmarshal(data, &stored) != nil || !proto.Equal(stored.GetVersioningInfo().GetVersioningOverride(), expected) {
			return fmt.Errorf("unexpected closed override once=%t: %v", deleted, stored.GetVersioningInfo())
		}
		fmt.Printf("child override after completion once=%t target=%s verified\n", deleted, target)
	}
	if hold != "" || relay != nil {
		if !proto.Equal(closed.Events[4].GetWorkflowExecutionCompletedEventAttributes().GetResult(), result) {
			return fmt.Errorf("wrong committed child result")
		}
		if os.Getenv("REAPPLY_CHILD_ACK") == "true" || relay != nil {
			if err := loseChildAck(suite, ctx, active, db, parent, current, execution, target, deleted, hold, result, relay); err != nil {
				return err
			}
		} else {
			if err := swapPendingChild(suite, ctx, active, db, parent, base, current, execution, target, deleted, hold); err != nil {
				return err
			}
		}
		if recovered, err := fullLocalHistory(ctx, c, name, execution); err != nil || !proto.Equal(closed, recovered) {
			return fmt.Errorf("committed child history changed: %v", err)
		}
		if hold != "" && os.Getenv("REAPPLY_CHILD_ACK") != "true" {
			if err := os.Remove(hold); err != nil {
				return err
			}
		}
	}
	if err := awaitRestoreFor(ctx, 25*time.Second, "real child delivery", func(ctx context.Context) error {
		got, err := fullLocalHistory(ctx, c, name, current)
		if err != nil || len(got.GetEvents()) != 11 {
			return fmt.Errorf("events=%d: %v", len(got.GetEvents()), err)
		}
		a := got.Events[10].GetChildWorkflowExecutionCompletedEventAttributes()
		if a.GetInitiatedEventId() != 5 || a.GetStartedEventId() != 6 || !proto.Equal(a.GetWorkflowExecution(), execution) || !proto.Equal(a.GetResult(), result) {
			return fmt.Errorf("child completion %v", a)
		}
		return nil
	}); err != nil {
		return err
	}
	id := uuid.MustParse(current.RunId)
	snapshot := func() (string, error) {
		return db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.data,'hex') FROM executions e
JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=12 AND c.status=1
AND NOT EXISTS (SELECT 1 FROM child_execution_info_maps p WHERE p.run_id=e.run_id)`, id[:]))
	}
	before, err := snapshot()
	if err != nil || before == "" {
		return fmt.Errorf("missing current parent after delivery: %v", err)
	}
	notify.ChildFirstExecutionRunId, notify.CompletionEvent = execution.RunId, closed.Events[4]
	if err := reject(); err != nil {
		return err
	}
	if after, err := snapshot(); err != nil || before != after {
		return fmt.Errorf("duplicate changed parent: %v", err)
	}
	if deleted {
		if _, err := c.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: current, Reason: "reuse both IDs"}); err != nil {
			return err
		}
		if err := reject(); err != nil {
			return err
		}
		parent.RequestId = uuid.NewString()
		reused, err := c.StartWorkflowExecution(ctx, parent)
		if err != nil {
			return err
		}
		unrelated := &common.WorkflowExecution{WorkflowId: base.WorkflowId, RunId: reused.RunId}
		if err := task(parent, unrelated, 3, spawn); err != nil {
			return err
		}
		if err := task(parent, unrelated, 8); err != nil {
			return err
		}
		key := uuid.MustParse(reused.RunId)
		guard := func() (string, error) {
			return db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.data,'hex'),encode(p.data,'hex')
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
JOIN child_execution_info_maps p USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=10 AND c.status=1 AND p.initiated_id=5`, key[:]))
		}
		initial, err := guard()
		if err != nil || initial == "" {
			return fmt.Errorf("missing unrelated pending child: %v", err)
		}
		other, err := fullLocalHistory(ctx, c, name, unrelated)
		if err != nil || len(other.GetEvents()) != 9 {
			return fmt.Errorf("unrelated history %v: %v", other, err)
		}
		next := other.Events[5].GetChildWorkflowExecutionStartedEventAttributes().GetWorkflowExecution()
		if next.GetWorkflowId() != child.WorkflowId || next.GetRunId() == "" || next.GetRunId() == execution.RunId {
			return fmt.Errorf("expected distinct child %v", next)
		}
		if err := reject(); err != nil {
			return err
		}
		if final, err := guard(); err != nil || initial != final {
			return fmt.Errorf("old completion changed unrelated current: %v", err)
		}
		fmt.Printf("unrelated current protected parent=%s child=%s stale=%s\n", reused.RunId, next.RunId, execution.RunId)
	}
	if targeted {
		for _, malformed := range []bool{false, true} {
			if err := checkChildMembership(ctx, c, name, ns, deleted, malformed); err != nil {
				return fmt.Errorf("child membership: %w", err)
			}
		}
		if err := checkChildContinuation(ctx, c, name, ns, deleted); err != nil {
			return fmt.Errorf("child continuation: %w", err)
		}
	}
	fmt.Printf("child redirect verified original=%s current=%s child=%s target=%s deleted=%t\n", base.RunId, current.RunId, execution.RunId, target, deleted)
	return nil
}

// The graceful case holds polling. The crash case holds only the outbound RPC.
func swapPendingChild(suite, ctx context.Context, active *restoreCluster, db *workerCluster, parent *wf.StartWorkflowExecutionRequest, base, current, child *common.WorkflowExecution, target string, deleted bool, hold string) error {
	b, p, c := uuid.MustParse(base.RunId), uuid.MustParse(current.RunId), uuid.MustParse(child.RunId)
	childStatus, childNext := 1, 3
	if hold != "" {
		childStatus, childNext = 2, 6
	}
	snapshot := func() (string, int64, error) {
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(m.data,'hex'),encode(k.data,'hex'),
(SELECT count(*) FROM executions WHERE run_id=decode('%x','hex'))
FROM executions e JOIN current_executions pc USING (shard_id,namespace_id,workflow_id,run_id)
JOIN child_execution_info_maps m USING (shard_id,namespace_id,workflow_id,run_id)
JOIN executions k ON k.namespace_id=e.namespace_id AND k.run_id=decode('%x','hex')
JOIN current_executions kc ON kc.shard_id=k.shard_id AND kc.namespace_id=k.namespace_id AND kc.workflow_id=k.workflow_id AND kc.run_id=k.run_id
WHERE e.run_id=decode('%x','hex') AND pc.status=1 AND kc.status=%d AND e.next_event_id=11 AND k.next_event_id=%d AND m.initiated_id=5`, b[:], c[:], p[:], childStatus, childNext))
		if err != nil {
			return "", 0, err
		}
		var version int64
		var pendingHex, childHex string
		var remaining int
		if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &version, &pendingHex, &childHex, &remaining); err != nil {
			return "", 0, fmt.Errorf("read pending linkage: %w", err)
		}
		var pending persistence.ChildExecutionInfo
		var info persistence.WorkflowExecutionInfo
		data, err := hex.DecodeString(pendingHex)
		if err != nil || proto.Unmarshal(data, &pending) != nil || pending.StartedWorkflowId != child.WorkflowId || pending.StartedRunId != child.RunId || pending.InitiatedEventId != 5 || pending.StartedEventId != 6 {
			return "", 0, fmt.Errorf("pending link %v", &pending)
		}
		data, err = hex.DecodeString(childHex)
		if err != nil || proto.Unmarshal(data, &info) != nil || info.ParentWorkflowId != base.WorkflowId || info.ParentRunId != base.RunId || info.ParentInitiatedId != 5 || info.ParentInitiatedVersion != pending.Version || (remaining == 0) != deleted {
			return "", 0, fmt.Errorf("child link parent=%s initiated=%d version=%d pending=%d remaining=%d", info.ParentRunId, info.ParentInitiatedId, info.ParentInitiatedVersion, pending.Version, remaining)
		}
		if os.Getenv("REAPPLY_CHILD_AUTO") == "true" && !info.GetVersioningInfo().GetVersioningOverride().GetAutoUpgrade() {
			return "", 0, fmt.Errorf("missing durable child auto-upgrade override")
		}
		if os.Getenv("REAPPLY_CHILD_TARGETED") == "true" && !proto.Equal(info.GetVersioningInfo().GetVersioningOverride(), childOverride(deleted)) {
			return "", 0, fmt.Errorf("wrong durable child override: %v", info.GetVersioningInfo())
		}
		return row, version, nil
	}
	var taskID int64
	if hold != "" {
		id, err := heldNotification(ctx, active, db, child, hold, taskID)
		if err != nil {
			return err
		}
		taskID = id
	}
	before, version, err := snapshot()
	if err != nil {
		return err
	}
	swap := resetSwap{target: target, nextID: 11, crash: hold != ""}
	// launch uses exec.CommandContext. The next case needs this same owner.
	if err := swap.replace(suite, active, db, parent, current.RunId, version); err != nil {
		return err
	}
	if hold != "" {
		if id, err := heldNotification(ctx, active, db, child, hold, taskID); err != nil || id != taskID {
			return fmt.Errorf("recovered task=%d expected=%d: %v", id, taskID, err)
		}
	}
	after, _, err := snapshot()
	if err != nil {
		return err
	}
	if before != after {
		// Go can redrive the parent's StartChild task and refresh the closed
		// child's task generation. Require evidence of that specific refresh.
		if hold == "" || target != "GO_SERVER" {
			return fmt.Errorf("pending child linkage changed during replacement")
		}
		old, fresh := strings.Split(before, "|"), strings.Split(after, "|")
		if len(old) != 4 || len(fresh) != 4 || old[0] != fresh[0] || old[1] != fresh[1] || old[3] != fresh[3] {
			return fmt.Errorf("parent or pending entry changed during refresh")
		}
		var a, b persistence.WorkflowExecutionInfo
		prev, _ := hex.DecodeString(old[2])
		next, _ := hex.DecodeString(fresh[2])
		if proto.Unmarshal(prev, &a) != nil || proto.Unmarshal(next, &b) != nil || !proto.Equal(a.ParentClock, b.ParentClock) || a.ParentNamespaceId != b.ParentNamespaceId || b.TaskGenerationShardClockTimestamp <= a.TaskGenerationShardClockTimestamp {
			return fmt.Errorf("unexpected child change generation=%d -> %d", a.TaskGenerationShardClockTimestamp, b.TaskGenerationShardClockTimestamp)
		}
		log, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", "active-reset-sdk-GO_SERVER.log"))
		found := false
		for _, line := range strings.Split(string(log), "\n") {
			if strings.Contains(line, "Refreshing terminal child workflow to recover completion notification") && strings.Contains(line, child.RunId) && strings.Contains(line, current.RunId) {
				found = true
				if err := os.WriteFile(hold+".refresh", []byte(line), 0600); err != nil {
					return err
				}
			}
		}
		if err != nil || !found {
			return fmt.Errorf("no matching Go refresh log: %v", err)
		}
		fmt.Printf("verified terminal refresh child=%s generation=%d->%d\n", child.RunId, a.TaskGenerationShardClockTimestamp, b.TaskGenerationShardClockTimestamp)
	}
	fmt.Printf("child linkage preserved target=%s deleted=%t original=%s current=%s child=%s version=%d\n", target, deleted, base.RunId, current.RunId, child.RunId, version)
	return nil
}

func heldNotification(ctx context.Context, active *restoreCluster, db *workerCluster, child *common.WorkflowExecution, hold string, expected int64) (int64, error) {
	pid := active.peers[0].Process.Pid
	var id int64
	err := awaitRestoreFor(ctx, 45*time.Second, "child transfer held", func(ctx context.Context) error {
		markers, err := filepath.Glob(fmt.Sprintf("%s.%d.*", hold, pid))
		if err != nil || len(markers) == 0 {
			return fmt.Errorf("waiting for pid=%d task=%d markers=%v: %v", pid, expected, markers, err)
		}
		path := markers[0]
		if expected != 0 {
			path = fmt.Sprintf("%s.%d.%d", hold, pid, expected)
		}
		fmt.Printf("child notification markers=%v\n", markers)
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		id, err = strconv.ParseInt(string(raw), 10, 64)
		return err
	})
	if err != nil || id <= 0 {
		return 0, fmt.Errorf("missing transfer marker pid=%d task=%d: %v", pid, id, err)
	}
	key := uuid.MustParse(child.RunId)
	row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(t.data,'hex') FROM transfer_tasks t JOIN executions e USING (shard_id)
WHERE e.run_id=decode('%x','hex') AND t.task_id=%d`, key[:], id))
	var task persistence.TransferTaskInfo
	data, decode := hex.DecodeString(row)
	if err != nil || decode != nil || proto.Unmarshal(data, &task) != nil || task.TaskId != id || task.TaskType != server.TASK_TYPE_TRANSFER_CLOSE_EXECUTION || task.RunId != child.RunId || task.WorkflowId != child.WorkflowId {
		return 0, fmt.Errorf("invalid pending close task=%d got %v: %v", id, &task, err)
	}
	fmt.Printf("held child close pid=%d task=%d child=%s\n", pid, id, child.RunId)
	return id, nil
}

// The source stops either before the receiver replies or after the sender
// sees success. The new owner must retry from the same durable task.
func loseChildAck(suite, ctx context.Context, active *restoreCluster, db *workerCluster, parent *wf.StartWorkflowExecutionRequest, current, child *common.WorkflowExecution, target string, deleted bool, hold string, result *common.Payloads, relay *childRelay) error {
	responseLost := os.Getenv("REAPPLY_CHILD_RESPONSE") == "true"
	sourcePID := active.peers[0].Process.Pid
	noReply := func() error {
		replies, err := filepath.Glob(fmt.Sprintf("%s.reply.%d.*", hold, sourcePID))
		if err != nil || len(replies) != 0 {
			return fmt.Errorf("unexpected source replies %v: %v", replies, err)
		}
		return nil
	}
	reply := func(expected int64, want string) (int64, error) {
		if responseLost && expected == 0 {
			marker := fmt.Sprintf("%s.committed.%d", hold, sourcePID)
			if err := awaitRestoreFor(ctx, 15*time.Second, "parent committed with response held", func(ctx context.Context) error {
				raw, err := os.ReadFile(marker)
				if err != nil || string(raw) != "committed" {
					return fmt.Errorf("receiver marker %q: %v", raw, err)
				}
				return nil
			}); err != nil {
				return 0, err
			}
			if err := noReply(); err != nil {
				return 0, err
			}
			return heldNotification(ctx, active, db, child, hold+".send", 0)
		}
		id, err := heldNotification(ctx, active, db, child, hold, expected)
		if err != nil {
			return 0, err
		}
		pid := active.peers[0].Process.Pid
		if responseLost {
			sent, err := os.ReadFile(fmt.Sprintf("%s.send.%d.%d", hold, pid, id))
			if err != nil || string(sent) != strconv.FormatInt(id, 10) {
				return 0, fmt.Errorf("replacement send marker %q: %v", sent, err)
			}
		}
		raw, err := os.ReadFile(fmt.Sprintf("%s.reply.%d.%d", hold, pid, id))
		if err != nil || string(raw) != want || (expected != 0 && id != expected) {
			return 0, fmt.Errorf("child reply pid=%d task=%d got=%q expected=%s: %v", pid, id, raw, want, err)
		}
		fmt.Printf("child reply pid=%d task=%d status=%s child=%s\n", pid, id, raw, child.RunId)
		return id, nil
	}
	var taskID int64
	var err error
	if relay != nil {
		taskID, err = relay.pendingTask(ctx, db)
	} else {
		taskID, err = reply(0, "ok")
	}
	if err != nil {
		return err
	}
	p, c := uuid.MustParse(current.RunId), uuid.MustParse(child.RunId)
	snapshot := func() (string, error) {
		return db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.data,'hex'),encode(e.state,'hex')
FROM executions e JOIN current_executions pc USING (shard_id,namespace_id,workflow_id,run_id)
JOIN executions k ON k.namespace_id=e.namespace_id AND k.run_id=decode('%x','hex')
JOIN current_executions kc ON kc.shard_id=k.shard_id AND kc.namespace_id=k.namespace_id AND kc.workflow_id=k.workflow_id AND kc.run_id=k.run_id
WHERE e.run_id=decode('%x','hex') AND pc.status=1 AND e.next_event_id=12 AND kc.status=2 AND k.next_event_id=6
AND NOT EXISTS (SELECT 1 FROM child_execution_info_maps m WHERE m.run_id=e.run_id)`, c[:], p[:]))
	}
	before, err := snapshot()
	if err != nil {
		return err
	}
	version, err := strconv.ParseInt(strings.Split(before, "|")[0], 10, 64)
	if err != nil {
		return fmt.Errorf("parent not committed: %w", err)
	}
	h, err := fullLocalHistory(ctx, active.workflow, parent.Namespace, current)
	if err != nil || len(h.GetEvents()) != 11 {
		return fmt.Errorf("parent history before kill %v: %v", h, err)
	}
	event := h.Events[10].GetChildWorkflowExecutionCompletedEventAttributes()
	if event.GetInitiatedEventId() != 5 || event.GetStartedEventId() != 6 || !proto.Equal(event.GetWorkflowExecution(), child) || !proto.Equal(event.GetResult(), result) {
		return fmt.Errorf("missing committed parent result %v", event)
	}
	check := func() error {
		if row, err := snapshot(); err != nil || row != before {
			return fmt.Errorf("parent execution changed on replay: %v", err)
		}
		if after, err := fullLocalHistory(ctx, active.workflow, parent.Namespace, current); err != nil || !proto.Equal(h, after) {
			return fmt.Errorf("parent history changed on replay: %v", err)
		}
		return nil
	}
	if relay != nil {
		fmt.Printf("parent before TCP cut pid=%d run=%s event=11 version=%d task=%d deleted=%t\n", sourcePID, current.RunId, version, taskID, deleted)
		close(relay.cut)
		if err := relay.wait(ctx, relay.retried); err != nil {
			return err
		}
	} else {
		fmt.Printf("committed parent before kill run=%s event=11 version=%d task=%d\n", current.RunId, version, taskID)
		swap := resetSwap{target: target, nextID: 12, crash: true}
		if err := swap.replace(suite, active, db, parent, current.RunId, version); err != nil {
			return err
		}
		if responseLost {
			if err := noReply(); err != nil {
				return err
			}
			fmt.Printf("child response lost pid=%d task=%d child=%s\n", sourcePID, taskID, child.RunId)
		}
		if _, err := reply(taskID, "not-found"); err != nil {
			return err
		}
	}
	if err := check(); err != nil {
		return err
	}
	if relay == nil {
		if err := os.Remove(hold); err != nil {
			return err
		}
	}
	if err := awaitRestoreFor(ctx, 90*time.Second, "child close transfer removed", func(ctx context.Context) error {
		count, err := db.sql(ctx, fmt.Sprintf(`SELECT count(*) FROM transfer_tasks t JOIN executions e USING (shard_id)
WHERE e.run_id=decode('%x','hex') AND (t.task_id=%d OR position(convert_to('%s','UTF8') IN t.data)>0)`, c[:], taskID, c.String()))
		if err != nil || count != "0" {
			return fmt.Errorf("remaining child transfer rows=%s: %v", count, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := check(); err != nil {
		return err
	}
	if relay != nil {
		if active.peers[0].Process.Pid != sourcePID {
			return fmt.Errorf("History changed during response loss")
		}
		return relay.verify(sourcePID, taskID)
	}
	fmt.Printf("child acknowledgement recovered target=%s deleted=%t task=%d parent=%s\n", target, deleted, taskID, current.RunId)
	return nil
}
