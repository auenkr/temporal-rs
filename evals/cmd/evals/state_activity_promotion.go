package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type heartbeatLag struct {
	run     atomic.Pointer[common.WorkflowExecution]
	held    chan time.Time
	release chan struct{}
	idle    atomic.Int64
}

func activityLagPromotion(ctx context.Context, active, standby *restoreCluster, clients []hs.HistoryServiceClient, relay *gapRelay, name, ns string,
	read func(context.Context, hs.HistoryServiceClient, *common.WorkflowExecution) (*pb.WorkflowMutableState, error)) error {
	dir, err := os.MkdirTemp("", "activity-lag-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "activity-lag-")
	open := func(rounds chan *adminRound, stream *adminRound) error {
		select {
		case rounds <- stream:
		case <-time.After(25 * time.Second):
			return fmt.Errorf("missing activity stream")
		}
		select {
		case <-stream.ready:
			return nil
		case err := <-stream.done:
			return fmt.Errorf("early activity stream end: %v", err)
		case <-time.After(25 * time.Second):
			return fmt.Errorf("activity stream not ready")
		}
	}
	out := &adminRound{ctx: ctx, workflow: req.WorkflowId, checkpoint: true, ready: make(chan struct{}), done: make(chan error, 1)}
	if os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-delayed" || os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-delayed-20" {
		out.lag = &heartbeatLag{held: make(chan time.Time, 1), release: make(chan struct{})}
	}
	if err := open(relay.adminRounds, out); err != nil {
		return err
	}
	start, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
	if out.lag != nil {
		out.lag.run.Store(run)
	}
	back := &adminRound{ctx: ctx, workflow: req.WorkflowId, forward: run.RunId, version: 2, timerClose: 11, ready: make(chan struct{}), done: make(chan error, 1)}
	back.tip.Store(5)
	if err := open(standby.adminRounds, back); err != nil {
		return err
	}
	taskPoll := &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, taskPoll)
	if err != nil || task.GetStartedEventId() != 3 || !proto.Equal(task.GetWorkflowExecution(), run) {
		return fmt.Errorf("initial task: %v %v", task, err)
	}
	attrs := &command.ScheduleActivityTaskCommandAttributes{
		ActivityId: "checkpoint", ActivityType: &common.ActivityType{Name: "resume"}, TaskQueue: req.TaskQueue,
		HeartbeatTimeout: durationpb.New(20 * time.Second), StartToCloseTimeout: durationpb.New(time.Minute), ScheduleToCloseTimeout: durationpb.New(100 * time.Second),
		RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(2 * time.Second), BackoffCoefficient: 1, MaximumAttempts: 2},
	}
	if os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-delayed" {
		attrs.HeartbeatTimeout = durationpb.New(12 * time.Second)
	}
	schedule := &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: attrs}}
	if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity, Commands: []*command.Command{schedule}}); err != nil {
		return err
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: "original"}
	first, err := active.workflow.PollActivityTaskQueue(ctx, poll)
	if err != nil || first.GetAttempt() != 1 || first.ActivityId != attrs.ActivityId || !proto.Equal(first.WorkflowExecution, run) {
		return fmt.Errorf("original activity: %v %v", first, err)
	}
	beat := func(client hs.HistoryServiceClient, token []byte, n int32) error {
		_, err := client.RecordActivityTaskHeartbeat(ctx, &hs.RecordActivityTaskHeartbeatRequest{NamespaceId: ns, HeartbeatRequest: &wf.RecordActivityTaskHeartbeatRequest{
			Namespace: name, TaskToken: token, Identity: poll.Identity, Details: activityBeat(run, n),
		}})
		return err
	}
	complete := func(client hs.HistoryServiceClient, token []byte, n int32) error {
		_, err := client.RespondActivityTaskCompleted(ctx, &hs.RespondActivityTaskCompletedRequest{NamespaceId: ns, CompleteRequest: &wf.RespondActivityTaskCompletedRequest{
			Namespace: name, TaskToken: token, Identity: poll.Identity, Result: activityBeat(run, n),
		}})
		return err
	}
	source, target := clients[0], clients[1]
	if err := beat(source, first.TaskToken, 1); err != nil {
		return err
	}
	// Either disconnect after checkpoint 1 or hold checkpoint 2 on the live stream.
	if out.lag != nil {
		if err := awaitRestoreFor(ctx, 12*time.Second, "checkpoint 1 acknowledged", func(context.Context) error {
			if out.startID.Load() <= 0 || out.startAck.Load() <= out.startID.Load() {
				return fmt.Errorf("missing checkpoint 1 ACK task=%d ack=%d", out.startID.Load(), out.startAck.Load())
			}
			return nil
		}); err != nil {
			return err
		}
	} else {
		select {
		case <-out.done:
		case <-time.After(12 * time.Second):
			return fmt.Errorf("missing heartbeat ACK task=%d ack=%d", out.last.Load(), out.ack.Load())
		}
		if out.last.Load() <= 0 || out.ack.Load() <= out.last.Load() {
			return fmt.Errorf("unacknowledged checkpoint")
		}
	}
	if err := recordWorkerEffect(dir, run.RunId, "original"); err != nil {
		return err
	}
	if err := beat(source, first.TaskToken, 2); err != nil {
		return err
	}
	check := func(client hs.HistoryServiceClient, attempt, checkpoint int32) (*pb.ActivityInfo, error) {
		state, err := read(ctx, client, run)
		info := state.GetActivityInfos()[5]
		if err != nil || state.GetNextEventId() != 6 || len(state.GetActivityInfos()) != 1 || info.GetAttempt() != attempt || info.StartedEventId == 0 || !proto.Equal(info.LastHeartbeatDetails, activityBeat(run, checkpoint)) {
			return nil, fmt.Errorf("expected attempt=%d checkpoint=%d, got %v: %v", attempt, checkpoint, info, err)
		}
		return info, nil
	}
	prior, err := check(source, 1, 2)
	if err != nil {
		return err
	}
	replica, err := check(target, 1, 1)
	if err != nil {
		return err
	}
	due := replica.LastHeartbeatUpdateTime.AsTime().Add(attrs.HeartbeatTimeout.AsDuration())
	if lag := out.lag; lag != nil {
		select {
		case held := <-lag.held:
			if !held.Equal(prior.LastHeartbeatUpdateTime.AsTime()) || !held.After(replica.LastHeartbeatUpdateTime.AsTime()) || out.last.Load() < out.startAck.Load() {
				return fmt.Errorf("unexpected delayed heartbeat timestamp=%v task=%d ack=%d", held, out.last.Load(), out.startAck.Load())
			}
			fmt.Printf("held checkpoint 2 task=%d timestamp=%v\n", out.last.Load(), held)
		case err := <-out.done:
			return fmt.Errorf("early heartbeat stream end: %v", err)
		case <-time.After(8 * time.Second):
			return fmt.Errorf("checkpoint 2 not observed")
		}
	}
	if err := promoteValidity(ctx, active, standby, clients, name, ns, req.WorkflowId); err != nil {
		return err
	}
	reject := func(client hs.HistoryServiceClient, want codes.Code) error {
		if err := beat(client, first.TaskToken, 99); status.Code(err) != want {
			return fmt.Errorf("stale heartbeat want %s: %v", want, err)
		}
		if err := complete(client, first.TaskToken, 99); status.Code(err) != want {
			return fmt.Errorf("stale completion want %s: %v", want, err)
		}
		return nil
	}
	if err := reject(source, codes.FailedPrecondition); err != nil {
		return err
	}
	if got, err := check(source, 1, 2); err != nil || !proto.Equal(got, prior) || !time.Now().Before(due) {
		return fmt.Errorf("demoted state changed or deadline passed: %v", err)
	}
	poll.Identity = "replacement"
	second, err := standby.workflow.PollActivityTaskQueue(ctx, poll)
	if err != nil || second.GetAttempt() != 2 || second.ActivityId != attrs.ActivityId || !proto.Equal(second.WorkflowExecution, run) ||
		!proto.Equal(second.HeartbeatDetails, activityBeat(run, 1)) || second.StartedTime.AsTime().Before(due) {
		return fmt.Errorf("replacement due=%v got=%v: %v", due, second, err)
	}
	retry, err := check(target, 2, 1)
	if err != nil || retry.GetRetryLastFailure().GetTimeoutFailureInfo().GetTimeoutType() != enums.TIMEOUT_TYPE_HEARTBEAT {
		return fmt.Errorf("missing heartbeat timeout: %v %v", retry, err)
	}
	if err := reject(target, codes.NotFound); err != nil {
		return err
	}
	if got, err := check(target, 2, 1); err != nil || !proto.Equal(got, retry) {
		return fmt.Errorf("old token changed replacement: %v", err)
	}
	if err := recordWorkerEffect(dir, run.RunId, "replacement"); err != nil {
		return err
	}
	if err := beat(target, second.TaskToken, 3); err != nil {
		return err
	}
	progress, err := check(target, 2, 3)
	if err != nil {
		return err
	}
	if lag := out.lag; lag != nil {
		if out.ack.Load() != 0 || !progress.LastHeartbeatUpdateTime.AsTime().After(prior.LastHeartbeatUpdateTime.AsTime()) {
			return fmt.Errorf("replacement progress did not precede delayed ACK")
		}
		if os.Getenv("SNAPSHOT_TOKEN_CASE") == "activity-delayed-20" && lag.idle.Load() < 2 {
			return fmt.Errorf("missing repeated committed status during hold: %d", lag.idle.Load())
		}
		close(lag.release)
		fmt.Printf("released old task %d after checkpoint 3 at %v\n", out.last.Load(), progress.LastHeartbeatUpdateTime.AsTime())
		select {
		case err := <-out.done:
			if out.ack.Load() <= out.last.Load() {
				return fmt.Errorf("delayed heartbeat unacknowledged: %v", err)
			}
		case <-time.After(10 * time.Second):
			return fmt.Errorf("missing delayed heartbeat ACK")
		}
		if err := reject(target, codes.NotFound); err != nil {
			return err
		}
		if got, err := check(target, 2, 3); err != nil || !proto.Equal(got, progress) {
			return fmt.Errorf("delayed heartbeat changed replacement: %v %v", got, err)
		}
		fmt.Printf("checkpoint 2 acknowledged at %d, replacement checkpoint 3 unchanged\n", out.ack.Load())
	}
	if err := complete(target, second.TaskToken, 3); err != nil {
		return err
	}
	if err := complete(target, second.TaskToken, 3); status.Code(err) != codes.NotFound {
		return fmt.Errorf("replacement duplicate: %v", err)
	}
	last, err := standby.workflow.PollWorkflowTaskQueue(ctx, taskPoll)
	if err != nil || last.GetStartedEventId() != 9 || !proto.Equal(last.GetWorkflowExecution(), run) {
		return fmt.Errorf("completion task: %v %v", last, err)
	}
	finish := &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}
	if _, err := standby.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: last.TaskToken, Identity: req.Identity, Commands: []*command.Command{finish}}); err != nil {
		return err
	}
	winner, err := fullLocalHistory(ctx, standby.workflow, name, run)
	if err != nil || len(winner.GetEvents()) != 11 || winner.Events[5].GetActivityTaskStartedEventAttributes().GetAttempt() != 2 ||
		!proto.Equal(winner.Events[6].GetActivityTaskCompletedEventAttributes().GetResult(), activityBeat(run, 3)) || winner.Events[10].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("replacement history: %v %v", winner, err)
	}
	if err := awaitRestoreFor(ctx, 30*time.Second, "automatic activity convergence", func(call context.Context) error {
		got, err := fullLocalHistory(call, active.workflow, name, run)
		if err != nil || !proto.Equal(got, winner) || back.tip.Load() != 11 || back.last.Load() <= 0 || back.ack.Load() <= back.last.Load() {
			return fmt.Errorf("activity stream tip=%d task=%d ack=%d history=%d: %v", back.tip.Load(), back.last.Load(), back.ack.Load(), len(got.GetEvents()), err)
		}
		for _, client := range clients {
			state, err := read(call, client, run)
			if err != nil || state.GetNextEventId() != 12 || len(state.GetActivityInfos()) != 0 {
				return fmt.Errorf("pending activity after close: %v", err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for file, want := range map[string]string{"calls": "original\nreplacement\n", run.RunId: "original\n"} {
		data, err := os.ReadFile(filepath.Join(dir, file))
		if err != nil || string(data) != want {
			return fmt.Errorf("effect %s: %q %v", file, data, err)
		}
	}
	fmt.Println("verified heartbeat timeout, recovered checkpoint 1, stale rejection, two attempts and one keyed effect")
	return nil
}
