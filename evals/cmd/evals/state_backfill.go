package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	history "go.temporal.io/api/history/v1"
	protocol "go.temporal.io/api/protocol/v1"
	replication "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	update "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	serverenums "go.temporal.io/server/api/enums/v1"
	versions "go.temporal.io/server/api/history/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	server "go.temporal.io/server/common"
	serverfailure "go.temporal.io/server/common/failure"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type snapshotStartOverride struct {
	runID    string
	previous string
}

func coldUpdateReplay() bool {
	mode := os.Getenv("SNAPSHOT_TOKEN_CASE")
	return mode == "update-cold-start" || mode == "update-cold-close" || mode == "update-crash-start" || mode == "update-crash-close"
}

func stateBackfill(ctx context.Context, active, standby *restoreCluster, name string, relay *gapRelay) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || relay == nil || len(standby.peers) != 2 {
		return fmt.Errorf("requires isolated Actions standby")
	}
	desc, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	ns := desc.NamespaceInfo.Id
	var clients []hs.HistoryServiceClient
	for _, addr := range []string{"127.0.0.1:7234", "127.0.0.1:8234"} {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		clients = append(clients, hs.NewHistoryServiceClient(conn))
	}
	source, target := clients[0], clients[1]
	read := func(ctx context.Context, client hs.HistoryServiceClient, run *common.WorkflowExecution) (*pb.WorkflowMutableState, error) {
		resp, err := client.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: run})
		return resp.GetDatabaseMutableState(), err
	}
	start := func() (*common.WorkflowExecution, error) {
		req := smokeStartRequest(name)
		req.WorkflowId = shardOnePrefixed(ns, "snapshot-")
		resp, err := active.workflow.StartWorkflowExecution(ctx, req)
		return &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: resp.GetRunId()}, err
	}
	closeRun := func(run *common.WorkflowExecution) error {
		_, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Reason: "source close"})
		return err
	}
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	first, err := start()
	if err != nil {
		return err
	}
	if err := closeRun(first); err != nil {
		return err
	}
	firstHistory, err := fullLocalHistory(local, active.workflow, name, first)
	if err != nil || len(firstHistory.GetEvents()) != 3 {
		return fmt.Errorf("first history %v: %v", firstHistory, err)
	}
	firstState, err := read(ctx, source, first)
	if err != nil {
		return err
	}
	if err := awaitRestore(ctx, "confirmed missing before direct replication", func(ctx context.Context) error {
		_, err := read(ctx, target, first)
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("expected NotFound: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	send := func(state *pb.WorkflowMutableState) error {
		call, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		_, err := target.ReplicateWorkflowState(call, &hs.ReplicateWorkflowStateRequest{NamespaceId: ns, WorkflowState: state, RemoteCluster: active.name, IsForceReplication: true, IsCloseTransferTaskAcked: true})
		fmt.Printf("direct snapshot %s status=%v\n", state.ExecutionState.RunId, err)
		return err
	}
	var prior *history.History
	superseded := make(map[string]bool)
	verify := func(run *common.WorkflowExecution, want *history.History, count int) error {
		state, err := read(ctx, target, run)
		if err != nil {
			return err
		}
		histories := state.ExecutionInfo.VersionHistories
		fmt.Printf("stored %s branches=%d next=%d transitions=%v\n", run.RunId, len(histories.Histories), state.NextEventId, state.ExecutionInfo.TransitionHistory)
		wantStatus := enums.WORKFLOW_EXECUTION_STATUS_TERMINATED
		switch want.Events[len(want.Events)-1].EventType {
		case enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED:
			wantStatus = enums.WORKFLOW_EXECUTION_STATUS_RUNNING
		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
			wantStatus = enums.WORKFLOW_EXECUTION_STATUS_COMPLETED
		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED:
			wantStatus = enums.WORKFLOW_EXECUTION_STATUS_FAILED
		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED:
			wantStatus = enums.WORKFLOW_EXECUTION_STATUS_CANCELED
		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT:
			wantStatus = enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT
		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW:
			wantStatus = enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW
		case enums.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED:
			if state.ExecutionInfo.ChildExecutionCount != 0 {
				if state.ExecutionInfo.ChildExecutionCount != 1 || (len(want.Events) != 8 && len(want.Events) != 10) || want.Events[4].GetStartChildWorkflowExecutionInitiatedEventAttributes().GetWorkflowTaskCompletedEventId() != 4 ||
					want.Events[5].GetChildWorkflowExecutionStartedEventAttributes().GetInitiatedEventId() != 5 || want.Events[6].GetWorkflowTaskScheduledEventAttributes() == nil {
					return fmt.Errorf("unexpected terminated parent history: %v", want)
				}
				if len(want.Events) == 10 {
					started := want.Events[7].GetWorkflowTaskStartedEventAttributes()
					failed := want.Events[8].GetWorkflowTaskFailedEventAttributes()
					if started.GetScheduledEventId() != 7 || failed.GetScheduledEventId() != 7 || failed.StartedEventId != 8 || failed.Cause != enums.WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND {
						return fmt.Errorf("invalid parent force close: %v", want)
					}
				}
			} else if len(want.Events) >= 6 {
				var activities, timers int64
				for _, event := range want.Events[4 : len(want.Events)-1] {
					switch event.EventType {
					case enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
						activities++
					case enums.EVENT_TYPE_TIMER_STARTED:
						timers++
					default:
						return fmt.Errorf("unexpected pending work event %v", event)
					}
				}
				if activities != state.ExecutionInfo.ActivityCount || timers != state.ExecutionInfo.UserTimerCount {
					return fmt.Errorf("expected %d activities and %d timers", activities, timers)
				}
			} else if len(want.Events) != 2 && len(want.Events) != 3 && len(want.Events) != 5 {
				return fmt.Errorf("unexpected termination length %d", len(want.Events))
			}
		default:
			return fmt.Errorf("unexpected close event")
		}
		if len(histories.Histories) != count || state.NextEventId != int64(len(want.Events)+1) || state.ExecutionState.Status != wantStatus {
			return fmt.Errorf("unexpected persisted state %v", histories)
		}
		got, err := fullLocalHistory(local, standby.workflow, name, run)
		if err != nil || !proto.Equal(got, want) {
			return fmt.Errorf("standby events %v want %v: %v", got, want, err)
		}
		return snapshotRows(ctx, ns, run, histories, want, prior, !superseded[run.RunId])
	}
	if relay.updateQueue == nil {
		relay.rejectSnapshot.Store(true)
		if err := send(firstState); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "snapshot fixture interrupted" {
			return fmt.Errorf("missing remote rejection: %v", err)
		}
		if _, err := read(ctx, target, first); status.Code(err) != codes.NotFound {
			return fmt.Errorf("failed fetch published state: %v", err)
		}
		for range 2 {
			if err := send(firstState); err != nil {
				return err
			}
			if err := verify(first, firstHistory, 1); err != nil {
				return err
			}
		}
		if relay.stateReads.Load() != 1 {
			return fmt.Errorf("expected one successful remote Admin read: %d", relay.stateReads.Load())
		}
	}
	if mode := os.Getenv("SNAPSHOT_TOKEN_CASE"); mode == "restart" || mode == "promote" {
		return snapshotTokens(ctx, local, active, standby, source, target, relay, name, ns, mode)
	}
	tail := strings.TrimPrefix(os.Getenv("SNAPSHOT_TOKEN_CASE"), "started-")
	if tail == "activity-lag" || tail == "activity-delayed" || tail == "activity-delayed-20" || tail == "activity-blocked" || tail == "history-blocked" || tail == "history-evicted" || tail == "history-inflight" || tail == "history-commit" || tail == "branch-commit" || continuationGate() {
		return activityLagPromotion(local, active, standby, clients, relay, name, ns, read)
	}
	if timerWorkerCase(tail) {
		return timerWorkerRace(local, active, standby, clients, name, ns)
	}
	if tail == "timer-promotion" || tail == "timer-overdue" {
		return timerPromotion(local, active, standby, clients, name, ns, tail == "timer-overdue")
	}
	interrupted := tail == "update-interrupted" || tail == "update-split-interrupted"
	distributed := tail == "update-distributed-three" || tail == "update-distributed-four"
	splitCompletions := tail == "update-completions-three" || tail == "update-completions-four"
	splitBatch := splitCompletions || distributed || tail == "update-batch-split-three" || tail == "update-batch-split-four"
	cold := coldUpdateReplay()
	late := cold || tail == "update-late-start" || tail == "update-late-close"
	automatic := tail == "update-forward" || late
	reconnect := tail == "update-reconnect" || automatic
	separate := tail == "update-direct" || tail == "update-stream" || reconnect
	failover := separate || tail == "update-failover" || tail == "update-failback" || tail == "update-lagged"
	splitUpdate := failover || splitBatch || tail == "update-split-success" || tail == "update-split-failure" || tail == "update-split-interrupted"
	threeUpdateRuns := strings.HasPrefix(tail, "update-three-runs-")
	ownUpdates := threeUpdateRuns || tail == "update-successor-forward" || tail == "update-successor-reverse"
	updateChain := ownUpdates || tail == "update-chain-forward" || tail == "update-chain-reverse"
	batchUpdates := updateChain || splitBatch || tail == "update-batch-three" || tail == "update-batch-four"
	mixedUpdates := batchUpdates || tail == "update-mixed-success" || tail == "update-mixed-failure"
	if mixedUpdates || interrupted || splitUpdate || tail == "update-success" || tail == "update-failure" {
		req := smokeStartRequest(name)
		req.WorkflowId = shardOnePrefixed(ns, "update-snapshot-")
		if failover {
			req.WorkflowTaskTimeout = durationpb.New(90 * time.Second)
		}
		started, err := active.workflow.StartWorkflowExecution(local, req)
		if err != nil {
			return err
		}
		run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
		id := uuid.NewString()
		input := &update.Request{Meta: &update.Meta{UpdateId: id, Identity: req.Identity}, Input: &update.Input{Name: "snapshot", Args: successorInput()}}
		inputs := []*update.Request{input}
		other := uuid.NewString()
		if mixedUpdates {
			inputs = append(inputs, &update.Request{Meta: &update.Meta{UpdateId: other, Identity: req.Identity}, Input: &update.Input{Name: "interrupted"}})
		}
		if batchUpdates {
			inputs = append(inputs, &update.Request{Meta: &update.Meta{UpdateId: uuid.NewString(), Identity: req.Identity}, Input: &update.Input{Name: "failed"}})
			if strings.HasSuffix(tail, "-four") {
				inputs = append(inputs, &update.Request{Meta: &update.Meta{UpdateId: uuid.NewString(), Identity: req.Identity}, Input: &update.Input{Name: "also-interrupted"}})
			}
		}
		firstCount := len(inputs)
		if distributed {
			firstCount -= 2
		}
		acceptanceID := func(i int) int64 {
			if i >= firstCount {
				return int64(8 + i)
			}
			return int64(5 + i)
		}
		bodies := make([]proto.Message, len(inputs))
		pollTask := func(run *common.WorkflowExecution, inputs []*update.Request, bodies []proto.Message, scheduled int64) ([]byte, error) {
			for _, input := range inputs {
				_, err := source.UpdateWorkflowExecution(ctx, &hs.UpdateWorkflowExecutionRequest{
					NamespaceId: ns, Request: &wf.UpdateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Request: input,
						WaitPolicy: &update.WaitPolicy{LifecycleStage: enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED}},
				})
				if err != nil {
					return nil, fmt.Errorf("admit snapshot update: %w", err)
				}
			}
			task, err := active.workflow.PollWorkflowTaskQueue(local, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
			if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || task.GetStartedEventId() != scheduled+1 || len(task.GetMessages()) != len(inputs) {
				return nil, fmt.Errorf("snapshot update task: %v %v", task, err)
			}
			requests := map[string]*protocol.Message{}
			for _, msg := range task.Messages {
				requests[msg.ProtocolInstanceId] = msg
			}
			for i, input := range inputs {
				msg := requests[input.Meta.UpdateId]
				var delivered update.Request
				if msg == nil || msg.GetEventId() != scheduled || msg.Body.UnmarshalTo(&delivered) != nil || !proto.Equal(&delivered, input) {
					return nil, fmt.Errorf("unexpected update request: %v", msg)
				}
				bodies[i] = &update.Acceptance{AcceptedRequestMessageId: msg.Id, AcceptedRequestSequencingEventId: msg.GetEventId(), AcceptedRequest: input}
			}
			return task.TaskToken, nil
		}
		token, err := pollTask(run, inputs[:firstCount], bodies, 2)
		if err != nil {
			return err
		}
		outcome := &update.Outcome{Value: &update.Outcome_Success{Success: successorInput()}}
		if strings.HasSuffix(tail, "-failure") {
			reason := &failure.Failure{Message: run.RunId, FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "UpdateFailure", Details: successorInput()}}}
			outcome.Value = &update.Outcome_Failure{Failure: reason}
		}
		var aborted *update.Outcome
		if interrupted || mixedUpdates {
			reason := &failure.Failure{
				Message: "Workflow Update failed because the Workflow completed before the Update completed.",
				Source:  "Server",
				FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{
					Type: "AcceptedUpdateCompletedWorkflow", NonRetryable: true,
				}},
			}
			aborted = &update.Outcome{Value: &update.Outcome_Failure{Failure: reason}}
			if interrupted {
				outcome = aborted
			}
		}
		completionID, batchID := int64(5+len(inputs)), int64(4)
		reply := &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: token}
		expected := make(map[string]*update.Outcome)
		for _, request := range inputs {
			expected[request.Meta.UpdateId] = aborted
		}
		var responses []int
		if batchUpdates {
			failedID := inputs[2].Meta.UpdateId
			reason := &failure.Failure{Message: failedID, FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "BatchFailure", Details: successorInput()}}}
			expected[failedID] = &update.Outcome{Value: &update.Outcome_Failure{Failure: reason}}
			responses = append(responses, 2)
		}
		expected[id] = outcome
		if !interrupted {
			responses = append(responses, 0)
		}
		for _, i := range responses {
			meta := inputs[i].Meta
			bodies = append(bodies, &update.Response{Meta: meta, Outcome: expected[meta.UpdateId]})
		}
		firstTaskMessages := firstCount
		if splitCompletions {
			firstTaskMessages++ // Complete the third request before scheduling the next task.
		}
		addMessage := func(reply *wf.RespondWorkflowTaskCompletedRequest, index int, body proto.Message) error {
			var instance string
			switch msg := body.(type) {
			case *update.Acceptance:
				instance = msg.AcceptedRequest.Meta.UpdateId
			case *update.Response:
				instance = msg.Meta.UpdateId
			default:
				return fmt.Errorf("unexpected update message %T", body)
			}
			data, err := anypb.New(body)
			if err != nil {
				return err
			}
			key := fmt.Sprintf("reply-%d", index)
			reply.Messages = append(reply.Messages, &protocol.Message{Id: key, ProtocolInstanceId: instance, Body: data})
			reply.Commands = append(reply.Commands, &command.Command{CommandType: enums.COMMAND_TYPE_PROTOCOL_MESSAGE,
				Attributes: &command.Command_ProtocolMessageCommandAttributes{ProtocolMessageCommandAttributes: &command.ProtocolMessageCommandAttributes{MessageId: key}}})
			return nil
		}
		for index, body := range bodies {
			if err := addMessage(reply, index, body); err != nil {
				return err
			}
			if splitUpdate && index+1 == firstTaskMessages {
				reply.ForceCreateNewWorkflowTask = true
				if _, err := active.workflow.RespondWorkflowTaskCompleted(local, reply); err != nil {
					return fmt.Errorf("accept snapshot update: %w", err)
				}
				accepted, err := read(ctx, source, run)
				info := accepted.GetExecutionInfo()
				scheduled := int64(5 + firstTaskMessages)
				if err != nil || int(info.GetUpdateCount()) != firstCount || len(info.UpdateInfos) != firstCount || info.WorkflowTaskScheduledEventId != scheduled {
					return fmt.Errorf("unexpected persisted acceptance: %v %v", info.GetUpdateInfos(), err)
				}
				for i, request := range inputs[:firstCount] {
					key := request.Meta.UpdateId
					if splitCompletions && i == responses[0] {
						ptr := info.UpdateInfos[key].GetCompletion()
						if ptr.GetEventId() != scheduled-1 || ptr.GetEventBatchId() != 4 {
							return fmt.Errorf("unexpected first-task completion for %s: %v", key, ptr)
						}
						continue
					}
					if info.UpdateInfos[key].GetAcceptance().GetEventId() != int64(5+i) {
						return fmt.Errorf("unexpected persisted acceptance for %s: %v", key, info.UpdateInfos[key])
					}
				}
				next, err := pollTask(run, inputs[firstCount:], bodies[firstCount:], scheduled)
				if err != nil {
					return err
				}
				reply = &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: next}
				completionID, batchID = int64(8+len(inputs)), scheduled+2
			}
		}
		finish := &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}
		closeCommand := finish
		if updateChain {
			closeCommand = &command.Command{CommandType: enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION, Attributes: &command.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
				ContinueAsNewWorkflowExecutionCommandAttributes: &command.ContinueAsNewWorkflowExecutionCommandAttributes{WorkflowType: req.WorkflowType, TaskQueue: req.TaskQueue, Input: successorInput(), WorkflowTaskTimeout: req.WorkflowTaskTimeout},
			}}
		}
		reply.Commands = append(reply.Commands, closeCommand)
		if failover {
			// Withhold the old owner's second task start while preserving the acceptance.
			h, err := fullLocalHistory(local, active.workflow, name, run)
			if err != nil || len(h.GetEvents()) != 7 || h.Events[6].GetWorkflowTaskStartedEventAttributes() == nil || h.Events[6].Version != 1 {
				return fmt.Errorf("old owner task: %v %v", h, err)
			}
			for _, batch := range [][]*history.HistoryEvent{h.Events[:2], h.Events[2:3], h.Events[3:6]} {
				if err := deliverOwnerBatch(ctx, target, ns, run, batch, nil); err != nil {
					return fmt.Errorf("prefix at %d: %w", batch[0].EventId, err)
				}
			}
			state, err := read(ctx, target, run)
			info := state.GetExecutionInfo()
			if err != nil || state.GetNextEventId() != 7 || info.GetWorkflowTaskScheduledEventId() != 6 || info.GetWorkflowTaskStartedEventId() != 0 || info.GetUpdateCount() != 1 || info.GetUpdateInfos()[id].GetAcceptance().GetEventId() != 5 {
				return fmt.Errorf("standby prefix: %v %v", info.GetUpdateInfos(), err)
			}
			_, err = active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &replication.NamespaceReplicationConfig{ActiveClusterName: standby.name}})
			if err != nil {
				return err
			}
			for _, cell := range []*restoreCluster{active, standby} {
				if err := awaitRestore(local, cell.name+" sees promotion", func(call context.Context) error {
					desc, err := cell.workflow.DescribeNamespace(call, &wf.DescribeNamespaceRequest{Namespace: name})
					if err != nil || desc.GetFailoverVersion() != 2 || desc.GetReplicationConfig().GetActiveClusterName() != standby.name {
						return fmt.Errorf("promotion pending: %v", err)
					}
					return nil
				}); err != nil {
					return err
				}
			}
			var round *adminRound
			if tail == "update-lagged" || tail == "update-stream" || reconnect {
				round = &adminRound{ctx: ctx, workflow: run.WorkflowId, winning: make(chan *history.History, 1), ready: make(chan struct{}), done: make(chan error, 1), split: separate, dropAck: reconnect}
				select {
				case standby.adminRounds <- round:
				case <-ctx.Done():
					return ctx.Err()
				}
				select {
				case <-round.ready:
				case err := <-round.done:
					return fmt.Errorf("early reverse stream end: %v", err)
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			startReq := &hs.RecordWorkflowTaskStartedRequest{NamespaceId: ns, WorkflowExecution: run, ScheduledEventId: 6, RequestId: uuid.NewString(),
				PollRequest: &wf.PollWorkflowTaskQueueRequest{Namespace: name, Identity: req.Identity, TaskQueue: req.TaskQueue}}
			var task *hs.RecordWorkflowTaskStartedResponse
			if err := awaitRestore(local, "promoted task start", func(call context.Context) error {
				task, err = target.RecordWorkflowTaskStarted(call, startReq)
				return err
			}); err != nil {
				return err
			}
			if task.StartedEventId != 7 || task.Version != 2 || len(task.Messages) != 0 {
				return fmt.Errorf("promoted task: %v", task)
			}
			complete := &hs.RespondWorkflowTaskCompletedRequest{NamespaceId: ns, CompleteRequest: reply}
			if _, err := source.RespondWorkflowTaskCompleted(local, complete); status.Code(err) != codes.FailedPrecondition {
				return fmt.Errorf("demoted completion: %v", err)
			}
			old, err := read(ctx, source, run)
			if err != nil || old.GetNextEventId() != 8 || old.GetExecutionInfo().GetUpdateInfos()[id].GetAcceptance().GetEventId() != 5 {
				return fmt.Errorf("demoted acceptance changed: %v %v", old.GetNextEventId(), err)
			}
			stale := proto.Clone(complete).(*hs.RespondWorkflowTaskCompletedRequest)
			reply.TaskToken, err = tasktoken.NewSerializer().Serialize(tasktoken.NewWorkflowTaskToken(ns, run.WorkflowId, run.RunId, task.ScheduledEventId, task.StartedEventId, task.StartedTime, task.Attempt, task.Clock, task.Version))
			if err != nil {
				return err
			}
			if _, err := target.RespondWorkflowTaskCompleted(local, complete); err != nil {
				return fmt.Errorf("promoted completion: %w", err)
			}
			for i := 0; i < 2; i++ {
				current := &common.WorkflowExecution{WorkflowId: run.WorkflowId}
				poll, err := target.PollWorkflowExecutionUpdate(local, &hs.PollWorkflowExecutionUpdateRequest{NamespaceId: ns, Request: &wf.PollWorkflowExecutionUpdateRequest{Namespace: name, UpdateRef: &update.UpdateRef{WorkflowExecution: current, UpdateId: id}}})
				result := poll.GetResponse()
				if err != nil || !proto.Equal(result.GetUpdateRef().GetWorkflowExecution(), run) || result.GetStage() != enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED || !proto.Equal(result.GetOutcome(), outcome) {
					return fmt.Errorf("current update: %v %v", result, err)
				}
				state, err := read(ctx, target, run)
				info := state.GetExecutionInfo()
				ptr := info.GetUpdateInfos()[id].GetCompletion()
				if err != nil || state.GetNextEventId() != 11 || info.GetUpdateCount() != 1 || len(info.GetUpdateInfos()) != 1 || ptr.GetEventId() != 9 || ptr.GetEventBatchId() != 8 {
					return fmt.Errorf("promoted pointer: %v %v", ptr, err)
				}
				if i == 0 {
					if _, err := target.RespondWorkflowTaskCompleted(local, complete); status.Code(err) != codes.NotFound {
						return fmt.Errorf("duplicate task: %v", err)
					}
				}
			}
			final, err := fullLocalHistory(local, standby.workflow, name, run)
			if err != nil || len(final.GetEvents()) != 10 || !proto.Equal(&history.History{Events: final.Events[:6]}, &history.History{Events: h.Events[:6]}) || final.Events[8].GetWorkflowExecutionUpdateCompletedEventAttributes().GetAcceptedEventId() != 5 || final.Events[9].GetWorkflowExecutionCompletedEventAttributes() == nil {
				return fmt.Errorf("promoted history: %v %v", final, err)
			}
			for _, event := range final.Events[6:] {
				if event.Version != 2 {
					return fmt.Errorf("stale event: %v", event)
				}
			}
			fmt.Println("verified update-failover accepted prefix, stale rejection and single completion")
			if separate || tail == "update-failback" || tail == "update-lagged" {
				lagged, err := read(ctx, source, run)
				if err != nil || lagged.GetNextEventId() != 8 || lagged.GetExecutionInfo().GetUpdateInfos()[id].GetAcceptance().GetEventId() != 5 {
					return fmt.Errorf("expected lagging v1 owner: %v %v", lagged.GetNextEventId(), err)
				}
				mode := os.Getenv("RESTORE_RUST_PEERS")
				guarded := tail == "update-direct" && (mode == "sender" || mode == "sender-rust")
				checkSplit := func(call context.Context) error {
					got, err := fullLocalHistory(call, active.workflow, name, run)
					version := int64(2)
					if guarded {
						version = 1
					}
					failureVersion := int64(11)
					if guarded {
						failureVersion = 1
					}
					if err != nil || len(got.GetEvents()) != 9 || got.Events[6].Version != version || got.Events[6].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 6 || got.Events[7].Version != failureVersion || got.Events[7].GetWorkflowTaskFailedEventAttributes().GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_FAILOVER_CLOSE_COMMAND || got.Events[8].Version != failureVersion || got.Events[8].GetWorkflowTaskScheduledEventAttributes() == nil {
						return fmt.Errorf("split history: %v %v", got, err)
					}
					state, err := read(call, source, run)
					info := state.GetExecutionInfo()
					if err != nil || state.GetNextEventId() != 10 || info.GetUpdateCount() != 1 || len(info.GetUpdateInfos()) != 1 || info.GetUpdateInfos()[id].GetAcceptance().GetEventId() != 5 {
						return fmt.Errorf("split acceptance: %v %v", info.GetUpdateInfos(), err)
					}
					return nil
				}
				deliverReverse := func() error {
					for pass := 0; pass < 2; pass++ {
						for _, batch := range [][]*history.HistoryEvent{final.Events[6:7], final.Events[7:]} {
							data, err := proto.Marshal(&history.History{Events: batch})
							if err != nil {
								return err
							}
							_, err = source.ReplicateEventsV2(ctx, &hs.ReplicateEventsV2Request{NamespaceId: ns, WorkflowExecution: run,
								VersionHistoryItems: []*versions.VersionHistoryItem{{EventId: 6, Version: 1}, {EventId: batch[len(batch)-1].EventId, Version: 2}},
								Events:              &common.DataBlob{EncodingType: enums.ENCODING_TYPE_PROTO3, Data: data}})
							if guarded {
								if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "replication requires a passive namespace") {
									return fmt.Errorf("active guard: %v", err)
								}
								continue
							}
							if err != nil {
								return fmt.Errorf("reverse pass %d event %d: %w", pass, batch[0].EventId, err)
							}
						}
						if separate {
							if err := checkSplit(local); err != nil {
								return err
							}
							continue
						}
						got, err := fullLocalHistory(local, active.workflow, name, run)
						if err != nil || !proto.Equal(got, final) {
							return fmt.Errorf("reverse pass %d history: %v %v", pass, got, err)
						}
					}
					return nil
				}
				if tail == "update-failback" {
					if err := deliverReverse(); err != nil {
						return err
					}
				}
				_, err = standby.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &replication.NamespaceReplicationConfig{ActiveClusterName: active.name}})
				if err != nil {
					return err
				}
				for _, cell := range []*restoreCluster{active, standby} {
					if err := awaitRestore(local, cell.name+" sees failback", func(call context.Context) error {
						desc, err := cell.workflow.DescribeNamespace(call, &wf.DescribeNamespaceRequest{Namespace: name})
						if err != nil || desc.GetFailoverVersion() != 11 || desc.GetReplicationConfig().GetActiveClusterName() != active.name {
							return fmt.Errorf("failback pending: %v", err)
						}
						return nil
					}); err != nil {
						return err
					}
				}
				proof := smokeStartRequest(name)
				proof.WorkflowId = shardOnePrefixed(ns, "returned-owner-")
				if err := awaitRestore(local, "returned owner write", func(call context.Context) error {
					started, err := active.workflow.StartWorkflowExecution(call, proof)
					if err != nil {
						return err
					}
					got, err := fullLocalHistory(call, active.workflow, name, &common.WorkflowExecution{WorkflowId: proof.WorkflowId, RunId: started.RunId})
					if err != nil || len(got.GetEvents()) == 0 || got.Events[0].Version != 11 {
						return fmt.Errorf("expected v11 write: %v", err)
					}
					return nil
				}); err != nil {
					return err
				}
				if _, err := target.RespondWorkflowTaskCompleted(local, complete); status.Code(err) != codes.FailedPrecondition {
					return fmt.Errorf("demoted v2 completion: %v", err)
				}
				if _, err := source.RespondWorkflowTaskCompleted(local, stale); status.Code(err) != codes.NotFound {
					return fmt.Errorf("returned v1 completion: %v", err)
				}
				if tail == "update-direct" {
					if err := deliverReverse(); err != nil {
						return err
					}
					fmt.Printf("verified direct replay guarded=%v\n", guarded)
				}
				var forward *adminRound
				openForward := func(tip int64) error {
					previous := forward
					forward = &adminRound{ctx: ctx, workflow: run.WorkflowId, forward: run.RunId, version: 11, ready: make(chan struct{}), done: make(chan error, 1)}
					if previous != nil {
						forward.replayID = previous.last.Load()
						forward.startEvent = previous.startEvent
					}
					forward.stopAtStart = cold && strings.HasSuffix(tail, "-start") && tip == 7
					forward.tip.Store(tip)
					select {
					case relay.adminRounds <- forward:
					case <-time.After(30 * time.Second):
						return fmt.Errorf("missing forward reader")
					}
					select {
					case <-forward.ready:
					case err := <-forward.done:
						return fmt.Errorf("early forward end: %v", err)
					case <-time.After(30 * time.Second):
						return fmt.Errorf("forward reader not ready")
					}
					return nil
				}
				if automatic {
					if err := openForward(7); err != nil {
						return err
					}
				}
				if round != nil {
					round.winning <- final
					if err := awaitRestoreFor(local, 45*time.Second, "reverse stream converged", func(call context.Context) error {
						select {
						case err := <-round.done:
							if err != nil {
								fmt.Printf("reverse stream ended: %v\n", err)
							}
						default:
						}
						if round.split {
							if round.last.Load() == 0 || round.ack.Load() <= round.last.Load() {
								return fmt.Errorf("split stream start=%d ack=%d end=%d ack=%d", round.startID.Load(), round.startAck.Load(), round.last.Load(), round.ack.Load())
							}
							return checkSplit(call)
						}
						got, err := fullLocalHistory(call, active.workflow, name, run)
						if err != nil || !proto.Equal(got, final) || round.last.Load() == 0 || round.ack.Load() <= round.last.Load() {
							return fmt.Errorf("reverse history count=%d task=%d ack=%d: %v", len(got.GetEvents()), round.last.Load(), round.ack.Load(), err)
						}
						return nil
					}); err != nil {
						return err
					}
					fmt.Println("verified delayed reverse delivery after v11 promotion")
				}
				replayAt := func(tip int64) error {
					if late {
						if err := awaitRestoreFor(local, 30*time.Second, fmt.Sprintf("both peers stored v11 through %d", tip), func(call context.Context) error {
							if cold && (forward.last.Load() <= 0 || forward.ack.Load() <= forward.last.Load()) {
								return fmt.Errorf("waiting for forward ACK at %d", tip)
							}
							for _, client := range clients {
								state, err := read(call, client, run)
								if err != nil || state.GetNextEventId() != tip+1 || forward.tip.Load() != tip {
									return fmt.Errorf("waiting for %d, next=%d stream=%d: %v", tip, state.GetNextEventId(), forward.tip.Load(), err)
								}
							}
							return nil
						}); err != nil {
							return err
						}
					}
					before, err := read(ctx, source, run)
					if err != nil {
						return err
					}
					if cold {
						if len(active.peers) != 2 {
							return fmt.Errorf("reverse History receiver not isolated")
						}
						old := active.peers[0]
						if strings.HasPrefix(tail, "update-crash-") {
							if err := killUpdateReceiver(old); err != nil {
								return err
							}
							fmt.Printf("reverse receiver SIGKILL pid=%d at %d pending task=%d\n", old.Process.Pid, tip, round.last.Load())
						} else if err := stopRestoreServer(old); err != nil {
							return err
						}
						active.peers[0], err = active.launch(ctx, old.Path, "update-receiver-restart", "history")
						if err != nil {
							return err
						}
						fmt.Printf("reverse History receiver restarted pid=%d -> %d at %d\n", old.Process.Pid, active.peers[0].Process.Pid, tip)
						if err := awaitRestore(local, "durable receiver state restored", func(call context.Context) error {
							got, err := read(call, source, run)
							info := got.GetExecutionInfo()
							if err != nil || got.GetNextEventId() != tip+1 || !proto.Equal(info.GetVersionHistories(), before.GetExecutionInfo().GetVersionHistories()) || !proto.Equal(info.GetUpdateInfos()[id], before.GetExecutionInfo().GetUpdateInfos()[id]) {
								return fmt.Errorf("receiver state after restart at %d: %v", tip, err)
							}
							return nil
						}); err != nil {
							return err
						}
						if tip == 10 {
							if err := openForward(tip); err != nil {
								return err
							}
						}
					}
					replay := &adminRound{ctx: ctx, workflow: run.WorkflowId, winning: make(chan *history.History, 1), ready: make(chan struct{}), done: make(chan error, 1), split: true, replayID: round.last.Load()}
					replay.winning <- final
					select {
					case standby.adminRounds <- replay:
					case <-time.After(40 * time.Second):
						return fmt.Errorf("missing reverse reconnect")
					}
					if err := awaitRestoreFor(local, 40*time.Second, "reconnect replay acknowledged", func(call context.Context) error {
						select {
						case err := <-replay.done:
							fmt.Printf("replacement stream ended: %v\n", err)
						default:
						}
						if replay.last.Load() != replay.replayID || replay.ack.Load() <= replay.replayID {
							return fmt.Errorf("expected replay %d got %d ack %d", replay.replayID, replay.last.Load(), replay.ack.Load())
						}
						if late {
							return nil
						}
						return checkSplit(call)
					}); err != nil {
						return err
					}
					after, err := read(ctx, source, run)
					if err != nil || !proto.Equal(before.GetExecutionInfo().GetVersionHistories(), after.GetExecutionInfo().GetVersionHistories()) {
						return fmt.Errorf("replay changed branches: %v", err)
					}
					if late {
						if _, err := source.RespondWorkflowTaskCompleted(local, stale); status.Code(err) != codes.NotFound {
							return fmt.Errorf("stale token after replay: %v", err)
						}
					}
					return nil
				}
				if reconnect && !late {
					if err := replayAt(9); err != nil {
						return err
					}
				}
				if separate {
					startReq.ScheduledEventId, startReq.RequestId = 9, uuid.NewString()
					task, err := source.RecordWorkflowTaskStarted(local, startReq)
					if err != nil || task.GetStartedEventId() != 10 || task.Version != 11 || len(task.Messages) != 0 {
						return fmt.Errorf("returned task: %v %v", task, err)
					}
					if late && strings.HasSuffix(tail, "-start") {
						if err := replayAt(10); err != nil {
							return err
						}
					}
					if late {
						outcome = &update.Outcome{Value: &update.Outcome_Success{Success: &common.Payloads{Payloads: []*common.Payload{{Data: []byte("returned-v11")}}}}}
						reply.Messages[0].Body, err = anypb.New(&update.Response{Meta: input.Meta, Outcome: outcome})
						if err != nil {
							return err
						}
					}
					reply.TaskToken, err = tasktoken.NewSerializer().Serialize(tasktoken.NewWorkflowTaskToken(ns, run.WorkflowId, run.RunId, task.ScheduledEventId, task.StartedEventId, task.StartedTime, task.Attempt, task.Clock, task.Version))
					if err != nil {
						return err
					}
					if _, err := source.RespondWorkflowTaskCompleted(local, complete); err != nil {
						return fmt.Errorf("returned completion: %w", err)
					}
					if _, err := source.RespondWorkflowTaskCompleted(local, complete); status.Code(err) != codes.NotFound {
						return fmt.Errorf("returned duplicate: %v", err)
					}
					if late && strings.HasSuffix(tail, "-close") {
						if err := replayAt(13); err != nil {
							return err
						}
					}
				}
				if reconnect {
					winner, err := fullLocalHistory(local, active.workflow, name, run)
					if err != nil || len(winner.GetEvents()) != 13 || !proto.Equal(&history.History{Events: winner.Events[:7]}, &history.History{Events: final.Events[:7]}) || winner.Events[11].GetWorkflowExecutionUpdateCompletedEventAttributes().GetAcceptedEventId() != 5 || winner.Events[12].GetWorkflowExecutionCompletedEventAttributes() == nil {
						return fmt.Errorf("invalid returned history: %v %v", winner, err)
					}
					for i, event := range winner.Events {
						if event.EventId != int64(i+1) || (i >= 7 && event.Version != 11) {
							return fmt.Errorf("unexpected returned event %v", event)
						}
					}
					if automatic {
						if err := awaitRestoreFor(local, 45*time.Second, "verified full 13-event automatic forward convergence", func(call context.Context) error {
							select {
							case err := <-forward.done:
								fmt.Printf("forward stream ended: %v\n", err)
							default:
							}
							got, err := fullLocalHistory(call, standby.workflow, name, run)
							if err != nil || !proto.Equal(got, winner) || forward.tip.Load() != 13 || forward.last.Load() <= 0 || forward.ack.Load() <= forward.last.Load() {
								return fmt.Errorf("forward tip=%d task=%d ack=%d stored=%d: %v", forward.tip.Load(), forward.last.Load(), forward.ack.Load(), len(got.GetEvents()), err)
							}
							return nil
						}); err != nil {
							return err
						}
					}
					for pass := 0; !automatic && pass < 2; pass++ {
						for _, batch := range [][]*history.HistoryEvent{winner.Events[7:9], winner.Events[9:10], winner.Events[10:]} {
							data, err := proto.Marshal(&history.History{Events: batch})
							if err != nil {
								return err
							}
							_, err = target.ReplicateEventsV2(ctx, &hs.ReplicateEventsV2Request{NamespaceId: ns, WorkflowExecution: run,
								VersionHistoryItems: []*versions.VersionHistoryItem{{EventId: 6, Version: 1}, {EventId: 7, Version: 2}, {EventId: batch[len(batch)-1].EventId, Version: 11}},
								Events:              &common.DataBlob{EncodingType: enums.ENCODING_TYPE_PROTO3, Data: data}})
							if err != nil {
								return fmt.Errorf("forward pass %d event %d: %w", pass, batch[0].EventId, err)
							}
						}
						got, err := fullLocalHistory(local, standby.workflow, name, run)
						if err != nil || !proto.Equal(got, winner) {
							return fmt.Errorf("forward pass %d history: %v %v", pass, got, err)
						}
					}
					if !automatic {
						fmt.Println("verified full 13-event convergence and forward replay")
					}
				}
				for _, client := range clients {
					state, err := read(ctx, client, run)
					info := state.GetExecutionInfo()
					ptr := info.GetUpdateInfos()[id].GetCompletion()
					want := int64(9)
					if reconnect || (separate && client == source) {
						want = 12
					}
					if err != nil || state.GetNextEventId() != want+2 || info.GetUpdateCount() != 1 || len(info.GetUpdateInfos()) != 1 || ptr.GetEventId() != want || ptr.GetEventBatchId() != want-1 {
						return fmt.Errorf("failback pointer: %v %v", ptr, err)
					}
					ref := &update.UpdateRef{WorkflowExecution: &common.WorkflowExecution{WorkflowId: run.WorkflowId}, UpdateId: id}
					poll, err := client.PollWorkflowExecutionUpdate(local, &hs.PollWorkflowExecutionUpdateRequest{NamespaceId: ns, Request: &wf.PollWorkflowExecutionUpdateRequest{Namespace: name, UpdateRef: ref}})
					result := poll.GetResponse()
					if err != nil || !proto.Equal(result.GetUpdateRef().GetWorkflowExecution(), run) || result.GetStage() != enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED || !proto.Equal(result.GetOutcome(), outcome) {
						return fmt.Errorf("failback outcome: %v %v", result, err)
					}
				}
				fmt.Println("verified update-failback duplicate history, stale tokens and single outcome")
			}
			return nil
		}
		if _, err := active.workflow.RespondWorkflowTaskCompleted(local, reply); err != nil {
			return fmt.Errorf("complete snapshot update: %w", err)
		}
		events, err := fullLocalHistory(local, active.workflow, name, run)
		closeID := completionID + int64(len(responses))
		if err != nil || int64(len(events.GetEvents())) != closeID {
			return fmt.Errorf("unexpected update history: %v %v", events, err)
		}
		fresh := uuid.NewString()
		var nextRun snapshotRun
		end := events.Events[closeID-1]
		if updateChain {
			link := end.GetWorkflowExecutionContinuedAsNewEventAttributes()
			if link.GetWorkflowTaskCompletedEventId() != batchID || link.NewExecutionRunId == "" || link.NewExecutionRunId == run.RunId {
				return fmt.Errorf("invalid continuation: %v", link)
			}
			superseded[run.RunId] = true
			nextRun.run = &common.WorkflowExecution{WorkflowId: run.WorkflowId, RunId: link.NewExecutionRunId}
			var requests []*update.Request
			if ownUpdates {
				for _, key := range []string{other, fresh} {
					requests = append(requests, &update.Request{Meta: &update.Meta{UpdateId: key, Identity: req.Identity}, Input: &update.Input{Name: "successor", Args: successorInput()}})
				}
			}
			messages := make([]proto.Message, len(requests))
			token, err := pollTask(nextRun.run, requests, messages, 2)
			if err != nil {
				return err
			}
			nextReply := &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: token}
			if ownUpdates {
				messages = append(messages, &update.Response{Meta: requests[0].Meta, Outcome: outcome})
			}
			for index, message := range messages {
				if err := addMessage(nextReply, index, message); err != nil {
					return err
				}
			}
			nextClose := finish
			if threeUpdateRuns {
				nextClose = closeCommand
				superseded[nextRun.run.RunId] = true
			}
			nextReply.Commands = append(nextReply.Commands, nextClose)
			if _, err := active.workflow.RespondWorkflowTaskCompleted(local, nextReply); err != nil {
				return err
			}
			nextRun.events, err = fullLocalHistory(local, active.workflow, name, nextRun.run)
			if err != nil || len(nextRun.events.GetEvents()) != 5+len(messages) || nextRun.events.Events[0].GetWorkflowExecutionStartedEventAttributes().GetContinuedExecutionRunId() != run.RunId {
				return fmt.Errorf("unexpected successor history: %v %v", nextRun.events, err)
			}
			nextRun.state, err = read(ctx, source, nextRun.run)
			if err != nil || nextRun.state.GetExecutionInfo().GetFirstExecutionRunId() != run.RunId || int(nextRun.state.ExecutionInfo.UpdateCount) != len(requests) || len(nextRun.state.ExecutionInfo.UpdateInfos) != len(requests) {
				return fmt.Errorf("unexpected successor state: %v", err)
			}
			if ownUpdates {
				entries := nextRun.state.ExecutionInfo.UpdateInfos
				ptr := entries[other].GetCompletion()
				result := nextRun.events.Events[6].GetWorkflowExecutionUpdateCompletedEventAttributes()
				if ptr.GetEventId() != 7 || ptr.GetEventBatchId() != 4 || entries[fresh].GetAcceptance().GetEventId() != 6 || result.GetAcceptedEventId() != 5 || !proto.Equal(result.Meta, requests[0].Meta) || !proto.Equal(result.Outcome, outcome) {
					return fmt.Errorf("incorrect successor pointers or outcome: %v %v", entries, result)
				}
			}
		} else if end.GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != batchID {
			return fmt.Errorf("invalid workflow completion: %v", end)
		}
		if splitUpdate {
			scheduled := batchID - 2
			done := events.Events[batchID-1].GetWorkflowTaskCompletedEventAttributes()
			if events.Events[scheduled-1].GetWorkflowTaskScheduledEventAttributes() == nil || events.Events[scheduled].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != scheduled || done.GetScheduledEventId() != scheduled || done.GetStartedEventId() != scheduled+1 {
				return fmt.Errorf("unexpected second update task links: %v", events)
			}
		}
		for i, input := range inputs {
			sequence := int64(2)
			if i >= firstCount {
				sequence = batchID - 2
			}
			accepted := events.Events[acceptanceID(i)-1].GetWorkflowExecutionUpdateAcceptedEventAttributes()
			if accepted.GetProtocolInstanceId() != input.Meta.UpdateId || !proto.Equal(accepted.AcceptedRequest, input) || accepted.AcceptedRequestSequencingEventId != sequence {
				return fmt.Errorf("update acceptance: %v", accepted)
			}
		}
		type completionPointer struct{ event, batch int64 }
		completions := make(map[string]completionPointer)
		for offset, i := range responses {
			eventID, resultBatch := completionID+int64(offset), batchID
			if splitCompletions && offset == 0 {
				eventID, resultBatch = int64(5+firstCount), 4
			}
			completed := events.Events[eventID-1].GetWorkflowExecutionUpdateCompletedEventAttributes()
			meta := inputs[i].Meta
			if completed.GetAcceptedEventId() != acceptanceID(i) || !proto.Equal(completed.Meta, meta) || !proto.Equal(completed.Outcome, expected[meta.UpdateId]) {
				return fmt.Errorf("update completion: %v", completed)
			}
			completions[meta.UpdateId] = completionPointer{eventID, resultBatch}
		}
		state, err := read(ctx, source, run)
		info := state.GetExecutionInfo()
		if err != nil || int(info.GetUpdateCount()) != len(inputs) || len(info.UpdateInfos) != len(inputs) {
			return fmt.Errorf("invalid update map: %v %v", info.GetUpdateInfos(), err)
		}
		for i, request := range inputs {
			key := request.Meta.UpdateId
			entry := info.UpdateInfos[key]
			if want, ok := completions[key]; ok {
				ptr := entry.GetCompletion()
				if ptr.GetEventId() != want.event || ptr.GetEventBatchId() != want.batch {
					return fmt.Errorf("invalid completion pointer for %s: %v", key, entry)
				}
			} else if entry.GetAcceptance().GetEventId() != acceptanceID(i) {
				return fmt.Errorf("invalid acceptance pointer for %s: %v", key, entry)
			}
		}
		pollID := func(client hs.HistoryServiceClient, run *common.WorkflowExecution, id string, outcome *update.Outcome) error {
			ref := &update.UpdateRef{WorkflowExecution: run, UpdateId: id}
			poll, err := client.PollWorkflowExecutionUpdate(ctx, &hs.PollWorkflowExecutionUpdateRequest{NamespaceId: ns, Request: &wf.PollWorkflowExecutionUpdateRequest{Namespace: name, UpdateRef: ref}})
			result := poll.GetResponse()
			if err != nil || result.GetStage() != enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED || !proto.Equal(result.UpdateRef, ref) || !proto.Equal(result.Outcome, outcome) {
				return fmt.Errorf("update outcome: %v %v", result, err)
			}
			return nil
		}
		checkPoll := func(client hs.HistoryServiceClient) error {
			for key, want := range expected {
				if err := pollID(client, run, key, want); err != nil {
					return err
				}
			}
			return nil
		}
		checkSuccessor := func(client hs.HistoryServiceClient) error {
			if ownUpdates {
				if err := pollID(client, nextRun.run, other, outcome); err != nil {
					return err
				}
				if err := pollID(client, nextRun.run, fresh, aborted); err != nil {
					return err
				}
				stored, err := read(ctx, client, nextRun.run)
				got := stored.GetExecutionInfo()
				if err != nil || got.GetUpdateCount() != 2 || len(got.UpdateInfos) != 2 || got.FirstExecutionRunId != run.RunId {
					return fmt.Errorf("unexpected successor registry: %v %v", got.GetUpdateInfos(), err)
				}
				for key, want := range nextRun.state.ExecutionInfo.UpdateInfos {
					if !proto.Equal(got.UpdateInfos[key], want) {
						return fmt.Errorf("changed successor entry %s: %v", key, got.UpdateInfos[key])
					}
				}
			}
			for key := range expected {
				if ownUpdates && key == other {
					continue
				}
				ref := &update.UpdateRef{WorkflowExecution: nextRun.run, UpdateId: key}
				if _, err := client.PollWorkflowExecutionUpdate(ctx, &hs.PollWorkflowExecutionUpdateRequest{NamespaceId: ns, Request: &wf.PollWorkflowExecutionUpdateRequest{Namespace: name, UpdateRef: ref}}); status.Code(err) != codes.NotFound {
					return fmt.Errorf("successor inherited update %s: %v", key, err)
				}
			}
			return nil
		}
		if updateChain {
			if err := checkSuccessor(source); err != nil {
				return err
			}
		}
		if err := checkPoll(source); err != nil {
			return fmt.Errorf("active: %w", err)
		}
		peers := os.Getenv("RESTORE_RUST_PEERS")
		rust := peers == "receiver" || peers == "sender-rust"
		wrongBatch := batchID + 1
		if splitUpdate {
			wrongBatch = 4
		}
		corruptPointer := func(bad *pb.WorkflowExecutionInfo) {
			if batchUpdates {
				failedID := inputs[2].Meta.UpdateId
				bad.UpdateInfos[id], bad.UpdateInfos[failedID] = bad.UpdateInfos[failedID], bad.UpdateInfos[id]
			} else if mixedUpdates {
				bad.UpdateInfos[id], bad.UpdateInfos[other] = bad.UpdateInfos[other], bad.UpdateInfos[id]
			} else if interrupted {
				bad.UpdateInfos[id].Value = &pb.UpdateInfo_Completion{Completion: &pb.UpdateCompletionInfo{EventId: closeID, EventBatchId: batchID}}
			} else {
				bad.UpdateInfos[id].GetCompletion().EventBatchId = wrongBatch
			}
		}
		breakLink := func(bad *pb.WorkflowExecutionInfo) {
			bad.NewExecutionRunId = uuid.NewString()
			bad.SuccessorRunId = bad.NewExecutionRunId
		}
		if rust && relay.updateQueue == nil {
			if len(inputs) == 4 {
				bad := proto.Clone(state).(*pb.WorkflowMutableState)
				bad.ExecutionInfo.UpdateInfos[uuid.NewString()] = bad.ExecutionInfo.UpdateInfos[other]
				bad.ExecutionInfo.UpdateCount++
				reads := relay.stateReads.Load()
				if err := send(bad); status.Code(err) != codes.InvalidArgument || relay.stateReads.Load() != reads {
					return fmt.Errorf("expected oversized update rejection before fetch: %v", err)
				}
			}
			mutations := map[string]func(*pb.WorkflowExecutionInfo){
				"missing": func(bad *pb.WorkflowExecutionInfo) { delete(bad.UpdateInfos, id) },
				"count":   func(bad *pb.WorkflowExecutionInfo) { bad.UpdateCount++ },
				"pointer": corruptPointer,
				"event": func(bad *pb.WorkflowExecutionInfo) {
					if interrupted {
						bad.UpdateInfos[id].GetAcceptance().EventId--
					} else {
						bad.UpdateInfos[id].GetCompletion().EventId--
					}
				},
				"identity": func(bad *pb.WorkflowExecutionInfo) {
					bad.UpdateInfos[uuid.NewString()] = bad.UpdateInfos[id]
					delete(bad.UpdateInfos, id)
				},
			}
			if updateChain {
				mutations["successor"] = breakLink
			}
			if splitBatch {
				mutations["stale batch"] = func(bad *pb.WorkflowExecutionInfo) {
					bad.UpdateInfos[id].GetCompletion().EventBatchId = wrongBatch
				}
			}
			if splitCompletions {
				mutations["wrong first completion batch"] = func(bad *pb.WorkflowExecutionInfo) {
					bad.UpdateInfos[inputs[responses[0]].Meta.UpdateId].GetCompletion().EventBatchId = batchID
				}
			}
			if distributed && len(inputs) == 4 {
				mutations["cross-task acceptance"] = func(bad *pb.WorkflowExecutionInfo) {
					last := inputs[3].Meta.UpdateId
					bad.UpdateInfos[other], bad.UpdateInfos[last] = bad.UpdateInfos[last], bad.UpdateInfos[other]
				}
			}
			for label, mutate := range mutations {
				bad := proto.Clone(state).(*pb.WorkflowMutableState)
				mutate(bad.ExecutionInfo)
				if err := send(bad); status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("expected update %s rejection: %v", label, err)
				}
				if rows, err := snapshotStorage(ctx, ns, run); err != nil || rows != "" {
					return fmt.Errorf("update %s published rows %q: %v", label, rows, err)
				}
			}
		}
		if threeUpdateRuns {
			link := nextRun.events.Events[7].GetWorkflowExecutionContinuedAsNewEventAttributes()
			if link.GetWorkflowTaskCompletedEventId() != 4 || link.NewExecutionRunId == "" || link.NewExecutionRunId != nextRun.state.ExecutionInfo.NewExecutionRunId {
				return fmt.Errorf("invalid middle continuation: %v", link)
			}
			last := &common.WorkflowExecution{WorkflowId: run.WorkflowId, RunId: link.NewExecutionRunId}
			request := &update.Request{Meta: &update.Meta{UpdateId: other, Identity: req.Identity}, Input: &update.Input{Name: "terminal"}}
			messages := make([]proto.Message, 1)
			token, err := pollTask(last, []*update.Request{request}, messages, 2)
			if err != nil {
				return err
			}
			reason := &failure.Failure{Message: last.RunId, FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "TerminalFailure"}}}
			failed := &update.Outcome{Value: &update.Outcome_Failure{Failure: reason}}
			messages = append(messages, &update.Response{Meta: request.Meta, Outcome: failed})
			final := &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: token}
			for index, message := range messages {
				if err := addMessage(final, index, message); err != nil {
					return err
				}
			}
			final.Commands = append(final.Commands, finish)
			if _, err := active.workflow.RespondWorkflowTaskCompleted(local, final); err != nil {
				return err
			}
			lastEvents, err := fullLocalHistory(local, active.workflow, name, last)
			if err != nil || len(lastEvents.GetEvents()) != 7 || lastEvents.Events[0].GetWorkflowExecutionStartedEventAttributes().GetContinuedExecutionRunId() != nextRun.run.RunId {
				return fmt.Errorf("invalid terminal history: %v %v", lastEvents, err)
			}
			lastState, err := read(ctx, source, last)
			lastInfo := lastState.GetExecutionInfo()
			ptr := lastInfo.GetUpdateInfos()[other].GetCompletion()
			if err != nil || lastInfo.GetFirstExecutionRunId() != run.RunId || lastInfo.UpdateCount != 1 || len(lastInfo.UpdateInfos) != 1 || ptr.GetEventId() != 6 || ptr.GetEventBatchId() != 4 {
				return fmt.Errorf("invalid terminal registry: %v %v", lastInfo.GetUpdateInfos(), err)
			}
			if err := pollID(source, last, other, failed); err != nil {
				return err
			}
			chain := []snapshotRun{{run: run, state: state, events: events}, nextRun, {run: last, state: lastState, events: lastEvents}}
			if relay.updateQueue != nil {
				return queuedUpdateRecovery(ctx, active, standby, source, name, ns, relay, chain, rust, func() error {
					if err := verify(last, lastEvents, 1); err != nil {
						return err
					}
					stored, err := read(ctx, target, last)
					got := stored.GetExecutionInfo()
					if err != nil || got.GetFirstExecutionRunId() != run.RunId || got.GetUpdateCount() != 1 || len(got.UpdateInfos) != 1 || !proto.Equal(got.UpdateInfos[other], lastInfo.UpdateInfos[other]) {
						return fmt.Errorf("queued update mismatch: %v %v", got.GetUpdateInfos(), err)
					}
					return pollID(target, last, other, failed)
				})
			}
			order := strings.TrimPrefix(tail, "update-three-runs-")
			seen := map[int]bool{}
			var outage *middleOutage
			if order == "retry" || order == "local" {
				outage = &middleOutage{runID: nextRun.run.RunId, afterFirst: order == "local"}
				relay.middleOutage.Store(outage)
				defer relay.middleOutage.Store(nil)
				err := send(lastState)
				if rust {
					if status.Code(err) != codes.Unavailable || outage.hits.Load() == 0 {
						return fmt.Errorf("expected retryable middle deferral, hits=%d: %v", outage.hits.Load(), err)
					}
					for _, item := range chain {
						if rows, err := snapshotStorage(ctx, ns, item.run); err != nil || rows != "" {
							return fmt.Errorf("deferred snapshot published %q: %v", rows, err)
						}
						if _, err := read(ctx, target, item.run); status.Code(err) != codes.NotFound {
							return fmt.Errorf("deferred run %s visible: %v", item.run.RunId, err)
						}
					}
					if _, err := target.GetMutableState(ctx, &hs.GetMutableStateRequest{NamespaceId: ns, Execution: &common.WorkflowExecution{WorkflowId: run.WorkflowId}}); status.Code(err) != codes.NotFound {
						return fmt.Errorf("deferred terminal became current: %v", err)
					}
				} else {
					// Pinned Go reads the incoming run only, even when its predecessor is missing.
					if err != nil || outage.hits.Load() != 0 {
						return fmt.Errorf("Go terminal-first apply, hits=%d: %v", outage.hits.Load(), err)
					}
					if err := verify(last, lastEvents, 1); err != nil {
						return err
					}
					if err := pollID(target, last, other, failed); err != nil {
						return err
					}
					seen[2] = true
				}
				fmt.Printf("middle outage %s rust=%v hits=%d initial=%v\n", order, rust, outage.hits.Load(), err)
				if outage.afterFirst {
					// The bounded snapshot request still works while the open-ended proof read fails.
					order = "120"
				} else {
					relay.middleOutage.Store(nil)
					order = "210"
				}
			}
			if rust && order == "210" && outage == nil {
				relay.alterStart.Store(&snapshotStartOverride{runID: nextRun.run.RunId, previous: last.RunId})
				err := send(lastState)
				relay.alterStart.Store(nil)
				if status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("expected broken middle ancestry rejection: %v", err)
				}
				if rows, err := snapshotStorage(ctx, ns, last); err != nil || rows != "" {
					return fmt.Errorf("broken middle published %q: %v", rows, err)
				}
			}
			for _, digit := range order + "102" {
				index := int(digit - '0')
				item := chain[index]
				var priorRows string
				if seen[index] && outage != nil {
					priorRows, err = snapshotStorage(ctx, ns, item.run)
					if err != nil || priorRows == "" {
						return fmt.Errorf("missing durable rows before replay: %v", err)
					}
				}
				if seen[index] && rust {
					bad := proto.Clone(item.state).(*pb.WorkflowMutableState)
					bad.ExecutionInfo.UpdateInfos[other] = chain[(index+1)%3].state.ExecutionInfo.UpdateInfos[other]
					if err := send(bad); status.Code(err) != codes.InvalidArgument {
						return fmt.Errorf("expected run %d pointer rejection: %v", index, err)
					}
				}
				reads := relay.stateReads.Load()
				if err := send(item.state); err != nil {
					return fmt.Errorf("deliver run %d order %s: %w", index, order, err)
				}
				if seen[index] && relay.stateReads.Load() != reads {
					return fmt.Errorf("replay refetched run %d", index)
				}
				if priorRows != "" {
					if rows, err := snapshotStorage(ctx, ns, item.run); err != nil || rows != priorRows {
						return fmt.Errorf("replay rewrote durable rows for run %d: %v", index, err)
					}
				}
				seen[index] = true
				for i := range seen {
					stored := chain[i]
					if err := verify(stored.run, stored.events, 1); err != nil {
						return err
					}
					got, err := read(ctx, target, stored.run)
					actual, want := got.GetExecutionInfo(), stored.state.ExecutionInfo
					if err != nil || actual.GetFirstExecutionRunId() != run.RunId || actual.NewExecutionRunId != want.NewExecutionRunId || actual.UpdateCount != want.UpdateCount || len(actual.UpdateInfos) != len(want.UpdateInfos) {
						return fmt.Errorf("run %d registry mismatch: %v", i, err)
					}
					for key, entry := range want.UpdateInfos {
						if !proto.Equal(actual.UpdateInfos[key], entry) {
							return fmt.Errorf("run %d changed update %s", i, key)
						}
					}
					switch i {
					case 0:
						err = checkPoll(target)
					case 1:
						err = checkSuccessor(target)
					case 2:
						err = pollID(target, last, other, failed)
					}
					if err != nil {
						return err
					}
				}
				current, err := target.GetMutableState(ctx, &hs.GetMutableStateRequest{NamespaceId: ns, Execution: &common.WorkflowExecution{WorkflowId: run.WorkflowId}})
				if seen[2] {
					if err != nil || !proto.Equal(current.GetExecution(), last) {
						return fmt.Errorf("expected terminal owner: %v %v", current, err)
					}
				} else if status.Code(err) != codes.NotFound {
					return fmt.Errorf("unexpected owner before terminal: %v %v", current, err)
				}
			}
			fmt.Printf("verified %s independent outcomes and owner across replay\n", tail)
			return nil
		}
		before := relay.stateReads.Load()
		hasNext := false
		for replay := range 2 {
			if updateChain && !hasNext && (strings.HasSuffix(tail, "-reverse") || replay == 1) {
				for attempt := range 2 {
					if ownUpdates && rust {
						bad := proto.Clone(nextRun.state).(*pb.WorkflowMutableState)
						bad.ExecutionInfo.UpdateInfos[other] = info.UpdateInfos[other]
						reads := relay.stateReads.Load()
						if err := send(bad); status.Code(err) != codes.InvalidArgument {
							return fmt.Errorf("expected cross-run pointer rejection: %v", err)
						}
						bad = proto.Clone(nextRun.state).(*pb.WorkflowMutableState)
						bad.ExecutionInfo.FirstExecutionRunId = uuid.NewString()
						bad.ExecutionState.FirstExecutionRunId = bad.ExecutionInfo.FirstExecutionRunId
						if err := send(bad); status.Code(err) != codes.InvalidArgument {
							return fmt.Errorf("expected changed successor ancestry rejection: %v", err)
						}
						if attempt == 0 {
							before += relay.stateReads.Load() - reads
						}
					}
					if err := send(nextRun.state); err != nil {
						return fmt.Errorf("replicate successor: %w", err)
					}
					if err := verify(nextRun.run, nextRun.events, 1); err != nil {
						return err
					}
					if err := checkSuccessor(target); err != nil {
						return err
					}
				}
				hasNext = true
				before++
			}
			if replay == 1 && rust {
				if updateChain {
					bad := proto.Clone(state).(*pb.WorkflowMutableState)
					breakLink(bad.ExecutionInfo)
					if err := send(bad); status.Code(err) != codes.InvalidArgument {
						return fmt.Errorf("expected changed successor rejection: %v", err)
					}
				}
				bad := proto.Clone(state).(*pb.WorkflowMutableState)
				corruptPointer(bad.ExecutionInfo)
				if err := send(bad); status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("expected changed update replay rejection: %v", err)
				}
			}
			if err := send(state); err != nil {
				return err
			}
			if err := verify(run, events, 1); err != nil {
				return err
			}
			stored, err := read(ctx, target, run)
			got := stored.GetExecutionInfo()
			if err != nil || got.GetUpdateCount() != info.UpdateCount || len(got.UpdateInfos) != len(inputs) || relay.stateReads.Load() != before+1 {
				return fmt.Errorf("update replay mismatch: %v %v", got.GetUpdateInfos(), err)
			}
			for key, want := range info.UpdateInfos {
				if !proto.Equal(got.UpdateInfos[key], want) {
					return fmt.Errorf("changed update pointer for %s: %v", key, got.UpdateInfos[key])
				}
			}
			if hasNext {
				if err := verify(nextRun.run, nextRun.events, 1); err != nil {
					return err
				}
				if err := checkSuccessor(target); err != nil {
					return err
				}
			}
			if err := checkPoll(target); err != nil {
				return fmt.Errorf("standby: %w", err)
			}
		}
		missing := &update.UpdateRef{WorkflowExecution: run, UpdateId: fresh}
		if _, err := target.PollWorkflowExecutionUpdate(ctx, &hs.PollWorkflowExecutionUpdateRequest{NamespaceId: ns, Request: &wf.PollWorkflowExecutionUpdateRequest{Namespace: name, UpdateRef: missing}}); status.Code(err) != codes.NotFound {
			return fmt.Errorf("expected unknown update rejection: %v", err)
		}
		if rust {
			_, err := target.UpdateWorkflowExecution(ctx, &hs.UpdateWorkflowExecutionRequest{
				NamespaceId: ns, Request: &wf.UpdateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Request: input,
					WaitPolicy: &update.WaitPolicy{LifecycleStage: enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED}},
			})
			if status.Code(err) != codes.FailedPrecondition {
				return fmt.Errorf("expected standby update write rejection: %v", err)
			}
		}
		fmt.Printf("verified %s outcome and durable update pointer across duplicate delivery\n", tail)
		return nil
	}
	timerTimeout := tail == "timer-timeout"
	timerCron := strings.HasPrefix(tail, "timer-cron-")
	timerChain := tail == "timer-chain" || tail == "timer-retry" || timerTimeout || timerCron
	if timerCron {
		tail = strings.TrimPrefix(tail, "timer-")
	}
	activityTimeout := tail == "activity-timeout"
	activityRetry := tail == "activity-retry" || activityTimeout
	activityCron := tail == "activity-cron-mixed" || tail == "activity-cron-result-timeout"
	activityChain := tail == "activity-chain" || activityRetry || activityCron
	if activityCron {
		tail = strings.TrimPrefix(tail, "activity-")
	}
	observedRuns := map[string]bool{}
	observeWork := func() error {
		db := &workerCluster{restoreCluster: standby}
		if _, err := db.sql(ctx, `CREATE TABLE activity_work(kind text, data bytea);
CREATE FUNCTION observe_activity_work() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO activity_work VALUES (TG_TABLE_NAME, NEW.data); RETURN NEW; END $$;
CREATE TRIGGER observe_activity_transfer AFTER INSERT ON transfer_tasks FOR EACH ROW EXECUTE FUNCTION observe_activity_work();
CREATE TRIGGER observe_activity_timer AFTER INSERT ON timer_tasks FOR EACH ROW EXECUTE FUNCTION observe_activity_work();`); err != nil {
			return err
		}
		return nil
	}
	checkWork := func() error {
		db := &workerCluster{restoreCluster: standby}
		rows, err := db.sql(ctx, `SELECT kind,encode(data,'hex') FROM activity_work`)
		if err != nil {
			return err
		}
		for _, row := range strings.Fields(rows) {
			kind, encoded, _ := strings.Cut(row, "|")
			data, err := hex.DecodeString(encoded)
			if err != nil {
				return err
			}
			if kind == "transfer_tasks" {
				var task pb.TransferTaskInfo
				if proto.Unmarshal(data, &task) != nil || (observedRuns[task.RunId] && task.TaskType == serverenums.TASK_TYPE_TRANSFER_ACTIVITY_TASK) {
					return fmt.Errorf("unexpected activity transfer: %v", &task)
				}
			} else {
				var task pb.TimerTaskInfo
				if proto.Unmarshal(data, &task) != nil || (observedRuns[task.RunId] && (task.TaskType == serverenums.TASK_TYPE_USER_TIMER || task.TaskType == serverenums.TASK_TYPE_ACTIVITY_TIMEOUT || task.TaskType == serverenums.TASK_TYPE_ACTIVITY_RETRY_TIMER)) {
					return fmt.Errorf("unexpected standby timer: %v", &task)
				}
			}
		}
		fmt.Println("verified closed replay without activity transfer, activity timer or user timer")
		return nil
	}
	inFlight := strings.HasPrefix(tail, "child-inflight-")
	if inFlight {
		tail = strings.Replace(tail, "child-inflight-", "child-external-", 1)
	}
	terminateParent := strings.HasPrefix(tail, "child-external-")
	if terminateParent {
		tail = strings.Replace(tail, "child-external-", "child-started-", 1)
	}
	childStarted := tail == "child-started-abandon" || tail == "child-started-terminate" || tail == "child-started-cancel"
	if childStarted || tail == "child-pending-terminate" || tail == "child-pending-cancel" || tail == "child-pending-abandon" {
		policy := enums.PARENT_CLOSE_POLICY_TERMINATE
		if tail == "child-pending-cancel" || tail == "child-started-cancel" {
			policy = enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL
		} else if tail == "child-started-abandon" || tail == "child-pending-abandon" {
			policy = enums.PARENT_CLOSE_POLICY_ABANDON
		}
		req := smokeStartRequest(name)
		req.WorkflowId = shardOnePrefixed(ns, "pending-parent-")
		child := smokeStartRequest(name)
		child.WorkflowId = shardOnePrefixed(ns, "pending-child-")
		started, err := active.workflow.StartWorkflowExecution(local, req)
		if err != nil {
			return err
		}
		run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
		task, err := active.workflow.PollWorkflowTaskQueue(local, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) {
			return fmt.Errorf("pending parent poll: %v", err)
		}
		attrs := &command.StartChildWorkflowExecutionCommandAttributes{
			WorkflowId: child.WorkflowId, WorkflowType: child.WorkflowType, TaskQueue: child.TaskQueue, ParentClosePolicy: policy,
			WorkflowExecutionTimeout: child.WorkflowExecutionTimeout, WorkflowTaskTimeout: child.WorkflowTaskTimeout,
		}
		commands := []*command.Command{
			{CommandType: enums.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION, Attributes: &command.Command_StartChildWorkflowExecutionCommandAttributes{StartChildWorkflowExecutionCommandAttributes: attrs}},
			{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}},
		}
		closeID := 6
		if childStarted {
			if _, err := active.workflow.RespondWorkflowTaskCompleted(local, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity, Commands: commands[:1]}); err != nil {
				return err
			}
			if !terminateParent || inFlight {
				task, err = active.workflow.PollWorkflowTaskQueue(local, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
				if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || task.GetStartedEventId() != 8 {
					return fmt.Errorf("parent poll after child start: %v %v", task.GetHistory(), err)
				}
			}
			if err := awaitRestore(local, "first child task scheduled", func(call context.Context) error {
				current, err := source.GetMutableState(call, &hs.GetMutableStateRequest{NamespaceId: ns, Execution: &common.WorkflowExecution{WorkflowId: child.WorkflowId}})
				if err != nil {
					return err
				}
				stored, err := read(call, source, current.GetExecution())
				if err != nil || stored.GetExecutionInfo().GetWorkflowTaskScheduledEventId() != 2 {
					return fmt.Errorf("waiting for first child task: %v", err)
				}
				return nil
			}); err != nil {
				return err
			}
			commands = commands[1:]
			closeID = 10
		}
		if terminateParent {
			if !inFlight {
				closeID = 8
			}
			if _, err := active.workflow.TerminateWorkflowExecution(local, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Reason: run.RunId, Identity: req.Identity}); err != nil {
				return err
			}
		} else if _, err := active.workflow.RespondWorkflowTaskCompleted(local, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity, Commands: commands}); err != nil {
			return err
		}
		events, err := fullLocalHistory(local, active.workflow, name, run)
		if err != nil || len(events.GetEvents()) != closeID {
			return fmt.Errorf("pending parent history: %v %v", events, err)
		}
		end := events.Events[closeID-1]
		if terminateParent {
			terminated := end.GetWorkflowExecutionTerminatedEventAttributes()
			if terminated.GetReason() != run.RunId || terminated.Identity != req.Identity || events.Events[6].GetWorkflowTaskScheduledEventAttributes() == nil {
				return fmt.Errorf("unexpected external parent termination: %v", events)
			}
			if inFlight {
				_, err := active.workflow.RespondWorkflowTaskCompleted(local, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity, Commands: commands})
				if status.Code(err) != codes.NotFound {
					return fmt.Errorf("expected stale parent task rejection: %v", err)
				}
				after, err := fullLocalHistory(local, active.workflow, name, run)
				if err != nil || !proto.Equal(after, events) {
					return fmt.Errorf("stale completion changed parent history: %v %v", after, err)
				}
				fmt.Println("verified stale parent completion rejected without history changes")
			}
		} else if end.GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != int64(closeID-1) {
			return fmt.Errorf("invalid parent completion: %v", end)
		}
		init := events.Events[4].GetStartChildWorkflowExecutionInitiatedEventAttributes()
		state, err := read(ctx, source, run)
		row := state.GetChildExecutionInfos()[5]
		request := fmt.Sprintf("%s:5:%d", run.RunId, events.Events[4].Version)
		if err != nil || init.GetWorkflowTaskCompletedEventId() != 4 || init.WorkflowId != child.WorkflowId || init.ParentClosePolicy != policy ||
			state.GetExecutionInfo().GetChildExecutionCount() != 1 || len(state.ChildExecutionInfos) != 1 || row.GetCreateRequestId() != request ||
			row.InitiatedEventId != 5 || row.InitiatedEventBatchId != 4 || row.Version != events.Events[4].Version || row.StartedWorkflowId != child.WorkflowId ||
			row.Namespace != name || row.NamespaceId != ns || row.ParentClosePolicy != policy || row.WorkflowTypeName != child.WorkflowType.Name {
			return fmt.Errorf("unexpected pending child: %v %v", row, err)
		}
		var childRun *common.WorkflowExecution
		var childHistory *history.History
		if childStarted {
			link := events.Events[5].GetChildWorkflowExecutionStartedEventAttributes()
			childRun = link.GetWorkflowExecution()
			if link.GetInitiatedEventId() != 5 || childRun.GetWorkflowId() != child.WorkflowId || childRun.RunId == "" || row.StartedEventId != 6 || row.StartedRunId != childRun.RunId {
				return fmt.Errorf("started child mismatch: %v %v", link, row)
			}
			row.Clock = nil
			if err := awaitRestore(local, "child parent-close effect", func(call context.Context) error {
				childHistory, err = fullLocalHistory(call, active.workflow, name, childRun)
				count := 2
				if policy != enums.PARENT_CLOSE_POLICY_ABANDON {
					count++
				}
				if err != nil || len(childHistory.GetEvents()) != count || childHistory.Events[1].GetWorkflowTaskScheduledEventAttributes() == nil {
					return fmt.Errorf("expected %d child events: %v %v", count, childHistory, err)
				}
				switch policy {
				case enums.PARENT_CLOSE_POLICY_TERMINATE:
					end := childHistory.Events[2].GetWorkflowExecutionTerminatedEventAttributes()
					if end.GetReason() != "by parent close policy" || end.Identity != "history-service" {
						return fmt.Errorf("unexpected child termination: %v", end)
					}
				case enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL:
					cancel := childHistory.Events[2].GetWorkflowExecutionCancelRequestedEventAttributes()
					if !proto.Equal(cancel.GetExternalWorkflowExecution(), run) || cancel.ExternalInitiatedEventId != 0 || cancel.Identity != "history-service" {
						return fmt.Errorf("unexpected child cancellation: %v", cancel)
					}
				}
				start := childHistory.Events[0].GetWorkflowExecutionStartedEventAttributes()
				if !proto.Equal(start.GetParentWorkflowExecution(), run) || start.ParentInitiatedEventId != 5 || start.ParentWorkflowNamespaceId != ns {
					return fmt.Errorf("invalid child ancestry: %v", start)
				}
				return nil
			}); err != nil {
				return err
			}
		} else if row.StartedEventId != 0 || row.StartedRunId != "" || row.Clock != nil {
			return fmt.Errorf("unexpected child start: %v", row)
		}
		if err := observeWork(); err != nil {
			return err
		}
		peers := os.Getenv("RESTORE_RUST_PEERS")
		rust := peers == "receiver" || peers == "sender-rust"
		otherPolicy := enums.PARENT_CLOSE_POLICY_ABANDON
		if policy == otherPolicy {
			otherPolicy = enums.PARENT_CLOSE_POLICY_TERMINATE
		}
		if rust {
			for label, mutate := range map[string]func(*pb.WorkflowMutableState){
				"policy":  func(bad *pb.WorkflowMutableState) { bad.ChildExecutionInfos[5].ParentClosePolicy = otherPolicy },
				"request": func(bad *pb.WorkflowMutableState) { bad.ChildExecutionInfos[5].CreateRequestId = uuid.NewString() },
				"started": func(bad *pb.WorkflowMutableState) { bad.ChildExecutionInfos[5].StartedRunId = uuid.NewString() },
				"target":  func(bad *pb.WorkflowMutableState) { bad.ChildExecutionInfos[5].StartedWorkflowId = uuid.NewString() },
				"batch":   func(bad *pb.WorkflowMutableState) { bad.ChildExecutionInfos[5].InitiatedEventBatchId++ },
				"count":   func(bad *pb.WorkflowMutableState) { bad.ExecutionInfo.ChildExecutionCount++ },
			} {
				bad := proto.Clone(state).(*pb.WorkflowMutableState)
				mutate(bad)
				if err := send(bad); status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("expected child %s rejection: %v", label, err)
				}
				if rows, err := snapshotStorage(ctx, ns, run); err != nil || rows != "" {
					return fmt.Errorf("child %s published rows %q: %v", label, rows, err)
				}
			}
		}
		before := relay.stateReads.Load()
		db := &workerCluster{restoreCluster: standby}
		for replay := range 2 {
			if replay == 1 && rust {
				bad := proto.Clone(state).(*pb.WorkflowMutableState)
				bad.ChildExecutionInfos[5].CreateRequestId = uuid.NewString()
				if err := send(bad); status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("expected changed child replay rejection: %v", err)
				}
				bad = proto.Clone(state).(*pb.WorkflowMutableState)
				bad.ChildExecutionInfos[5].ParentClosePolicy = otherPolicy
				if err := send(bad); status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("expected changed child policy rejection: %v", err)
				}
			}
			if err := send(state); err != nil {
				return err
			}
			if err := verify(run, events, 1); err != nil {
				return err
			}
			stored, err := read(ctx, target, run)
			if err != nil || stored.GetExecutionInfo().GetChildExecutionCount() != 1 || len(stored.ChildExecutionInfos) != 1 || !proto.Equal(stored.ChildExecutionInfos[5], row) || relay.stateReads.Load() != before+1 {
				return fmt.Errorf("pending child replay mismatch: %v %v", stored.GetChildExecutionInfos(), err)
			}
			for index, client := range clients {
				current, err := client.GetMutableState(ctx, &hs.GetMutableStateRequest{NamespaceId: ns, Execution: &common.WorkflowExecution{WorkflowId: child.WorkflowId}})
				if childStarted && index == 0 {
					wantStatus := enums.WORKFLOW_EXECUTION_STATUS_RUNNING
					if policy == enums.PARENT_CLOSE_POLICY_TERMINATE {
						wantStatus = enums.WORKFLOW_EXECUTION_STATUS_TERMINATED
					}
					if err != nil || !proto.Equal(current.GetExecution(), childRun) || current.GetWorkflowStatus() != wantStatus {
						return fmt.Errorf("child owner or status changed: %v %v %v", current.GetExecution(), current.GetWorkflowStatus(), err)
					}
					got, err := fullLocalHistory(local, active.workflow, name, childRun)
					if err != nil || !proto.Equal(got, childHistory) {
						return fmt.Errorf("child history changed: %v %v", got, err)
					}
				} else if status.Code(err) != codes.NotFound {
					return fmt.Errorf("unexpected child execution: %v", err)
				}
			}
			rows, err := db.sql(ctx, "SELECT encode(data,'hex') FROM activity_work WHERE kind='transfer_tasks'")
			if err != nil {
				return err
			}
			transfers := 0
			for _, encoded := range strings.Fields(rows) {
				data, err := hex.DecodeString(encoded)
				var transfer pb.TransferTaskInfo
				if err != nil || proto.Unmarshal(data, &transfer) != nil {
					return fmt.Errorf("invalid transfer: %v", err)
				}
				if transfer.TaskType == serverenums.TASK_TYPE_TRANSFER_START_CHILD_EXECUTION {
					transfers++
					if transfer.RunId != run.RunId || transfer.TargetWorkflowId != child.WorkflowId || transfer.TargetNamespaceId != ns || transfer.ScheduledEventId != 5 || transfer.Version != row.Version {
						return fmt.Errorf("unexpected start transfer: %v", &transfer)
					}
				}
			}
			if transfers != 1 {
				return fmt.Errorf("expected one child transfer, got %d", transfers)
			}
		}
		fmt.Printf("verified pending child request, policy=%v, one transfer, child events=%d and no standby child\n", policy, len(childHistory.GetEvents()))
		return nil
	}
	mixedTimers := tail == "timer-mixed-armed" || tail == "timer-mixed-later"
	if tail == "timer-completed" || tail == "timer-terminated" || mixedTimers {
		terminated := tail == "timer-terminated"
		starts := int64(2)
		if mixedTimers {
			starts = 4
		}
		run, events, err := closedTimerSnapshot(local, active, name, ns, tail)
		if err != nil {
			return err
		}
		state, err := read(ctx, source, run)
		if err != nil || state.GetExecutionInfo().GetUserTimerCount() != starts || len(state.TimerInfos) != 2 {
			return fmt.Errorf("source timers: %v %v", state.GetTimerInfos(), err)
		}
		for index, id := range []string{"later", "earlier"} {
			event := events.Events[4+index]
			attrs := event.GetTimerStartedEventAttributes()
			row := state.TimerInfos[id]
			wantStatus := int64(0)
			if index == 1 && (terminated || tail == "timer-mixed-later") {
				wantStatus = 1
			}
			if attrs.GetTimerId() != id || attrs.WorkflowTaskCompletedEventId != 4 || row.GetTimerId() != id || row.StartedEventId != event.EventId || row.Version != event.Version ||
				!row.ExpiryTime.AsTime().Equal(event.EventTime.AsTime().Add(attrs.StartToFireTimeout.AsDuration())) || row.TaskStatus != wantStatus {
				return fmt.Errorf("unexpected timer %s: %v event %v", id, row, event)
			}
		}
		observedRuns[run.RunId] = true
		if err := observeWork(); err != nil {
			return err
		}
		peers := os.Getenv("RESTORE_RUST_PEERS")
		rust := peers == "receiver" || peers == "sender-rust"
		ended := map[string]*pb.TimerInfo{}
		if mixedTimers {
			for _, event := range events.Events[6:8] {
				attrs := event.GetTimerStartedEventAttributes()
				expiry := event.EventTime.AsTime().Add(attrs.GetStartToFireTimeout().AsDuration())
				ended[attrs.GetTimerId()] = &pb.TimerInfo{TimerId: attrs.GetTimerId(), Version: event.Version, StartedEventId: event.EventId, ExpiryTime: timestamppb.New(expiry)}
			}
		}
		if rust {
			mutations := map[string]func(*pb.WorkflowMutableState){
				"missing": func(bad *pb.WorkflowMutableState) { delete(bad.TimerInfos, "later") },
				"event":   func(bad *pb.WorkflowMutableState) { bad.TimerInfos["earlier"].StartedEventId = 5 },
				"expiry":  func(bad *pb.WorkflowMutableState) { bad.TimerInfos["later"].ExpiryTime.Seconds++ },
				"status":  func(bad *pb.WorkflowMutableState) { bad.TimerInfos["later"].TaskStatus = 1 },
				"id":      func(bad *pb.WorkflowMutableState) { bad.TimerInfos["later"].TimerId = "earlier" },
			}
			for id, row := range ended {
				mutations[id] = func(bad *pb.WorkflowMutableState) {
					delete(bad.TimerInfos, "later")
					bad.TimerInfos[id] = row
				}
			}
			for label, mutate := range mutations {
				bad := proto.Clone(state).(*pb.WorkflowMutableState)
				mutate(bad)
				if err := send(bad); status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("expected timer %s rejection: %v", label, err)
				}
				if rows, err := snapshotStorage(ctx, ns, run); err != nil || rows != "" {
					return fmt.Errorf("timer %s published rows %q: %v", label, rows, err)
				}
			}
		}
		before := relay.stateReads.Load()
		for replay := range 2 {
			if replay == 1 && rust {
				bad := proto.Clone(state).(*pb.WorkflowMutableState)
				bad.TimerInfos["earlier"].ExpiryTime.Seconds++
				if err := send(bad); status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("expected changed timer replay rejection: %v", err)
				}
				for id, row := range ended {
					bad := proto.Clone(state).(*pb.WorkflowMutableState)
					bad.TimerInfos[id] = row
					if err := send(bad); status.Code(err) != codes.InvalidArgument {
						return fmt.Errorf("expected resurrected %s replay rejection: %v", id, err)
					}
				}
			}
			if err := send(state); err != nil {
				return err
			}
			if err := verify(run, events, 1); err != nil {
				return err
			}
			stored, err := read(ctx, target, run)
			if err != nil || stored.GetExecutionInfo().GetUserTimerCount() != starts || len(stored.TimerInfos) != 2 || relay.stateReads.Load() != before+1 {
				return fmt.Errorf("timer replay mismatch: %v %v", stored.GetTimerInfos(), err)
			}
			for id, row := range state.TimerInfos {
				if !proto.Equal(stored.TimerInfos[id], row) {
					return fmt.Errorf("timer %s got %v want %v", id, stored.TimerInfos[id], row)
				}
			}
		}
		return checkWork()
	}
	withTimers := tail == "work-completed" || tail == "work-terminated"
	mixed := tail == "activity-mixed" || tail == "work-terminated"
	cancelActivity := tail == "activity-cancel"
	backoff := tail == "activity-backoff" || mixed
	if withTimers || cancelActivity || backoff || tail == "activity-pending" || tail == "activity-started" || tail == "activity-retried" {
		attempt := map[string]int32{"activity-started": 1, "activity-retried": 2, "activity-backoff": 1, "activity-mixed": 1, "activity-cancel": 1}[tail]
		count := 1
		if mixed {
			count = 3
		}
		queuedID := int64(7)
		if withTimers && mixed {
			attempt = 1
			queuedID = 8
		}
		run, events, err := closedActivitySnapshot(local, active, name, ns, attempt, backoff, count, cancelActivity, withTimers)
		if err != nil {
			return err
		}
		state, err := read(ctx, source, run)
		pending := state.GetActivityInfos()[5]
		if err != nil || state.GetExecutionInfo().GetActivityCount() != int64(count) || len(state.ActivityInfos) != count || pending.GetScheduledEventId() != 5 ||
			pending.ScheduledEventBatchId != 4 || pending.ActivityId != run.RunId || pending.RetryMaximumAttempts != 3 ||
			pending.CancelRequested != cancelActivity || (cancelActivity && pending.CancelRequestId != 9) ||
			(attempt == 0 && (pending.Attempt != 1 || pending.StartedEventId != 0 || pending.TimerTaskStatus != 0)) ||
			(backoff && (pending.Attempt != 2 || pending.StartedEventId != 0 || pending.StartVersion != 0 || pending.StartedTime != nil || pending.StartedClock != nil || pending.RequestId != "" || pending.TimerTaskStatus&^4 != 0 || !pending.ScheduledTime.AsTime().After(events.Events[len(events.Events)-1].EventTime.AsTime()))) ||
			(attempt > 0 && !backoff && (pending.Attempt != attempt || pending.StartedEventId != server.TransientEventID || pending.StartedTime == nil)) ||
			(attempt > 0 && (pending.LastHeartbeatUpdateTime == nil || !proto.Equal(pending.LastHeartbeatDetails, activityBeat(run, attempt)) || pending.StartedIdentity == "" || pending.RetryLastWorkerIdentity != pending.StartedIdentity)) ||
			(attempt == 1 && !backoff && (pending.RetryLastFailure != nil || pending.LastAttemptCompleteTime != nil)) ||
			((attempt == 2 || backoff) && (pending.LastAttemptCompleteTime == nil || pending.RetryLastFailure.GetApplicationFailureInfo().GetType() != "Transient" || pending.RetryLastFailure.Message != run.RunId)) {
			return fmt.Errorf("unexpected source activity: %v %v", pending, err)
		}
		if mixed {
			running, queued := state.ActivityInfos[6], state.ActivityInfos[queuedID]
			if running.GetActivityId() != run.RunId+"-running" || running.StartedEventId != server.TransientEventID || running.Attempt != 1 || running.RetryLastFailure != nil || !proto.Equal(running.LastHeartbeatDetails, activityBeat(run, 6)) ||
				queued.GetActivityId() != run.RunId+"-queued" || queued.Attempt != 1 || queued.StartedEventId != 0 || queued.LastHeartbeatDetails != nil || queued.RetryLastFailure != nil {
				return fmt.Errorf("unexpected mixed progress: %v", state.ActivityInfos)
			}
		}
		if withTimers {
			if state.ExecutionInfo.UserTimerCount != 2 || len(state.TimerInfos) != 2 {
				return fmt.Errorf("unexpected mixed timer count: %v", state.TimerInfos)
			}
			for index, id := range []string{run.RunId, "earlier"} {
				position := []int{5, 6}[index]
				if mixed {
					position = []int{6, 8}[index]
				}
				event := events.Events[position]
				attrs := event.GetTimerStartedEventAttributes()
				row := state.TimerInfos[id]
				wantStatus := int64(0)
				if mixed && index == 1 {
					wantStatus = 1
				}
				if attrs.GetTimerId() != id || attrs.WorkflowTaskCompletedEventId != 4 || row.GetTimerId() != id || row.StartedEventId != event.EventId || row.Version != event.Version || row.TaskStatus != wantStatus ||
					!row.ExpiryTime.AsTime().Equal(event.EventTime.AsTime().Add(attrs.StartToFireTimeout.AsDuration())) {
					return fmt.Errorf("unexpected mixed timer %s: %v event %v", id, row, event)
				}
			}
		}
		fmt.Printf("source pending activities: %v\n", state.ActivityInfos)
		observedRuns[run.RunId] = true
		if err := observeWork(); err != nil {
			return err
		}
		peers := os.Getenv("RESTORE_RUST_PEERS")
		rustReceiver := peers == "receiver" || peers == "sender-rust"
		if rustReceiver {
			mutations := map[string]func(*pb.WorkflowMutableState){
				"batch":   func(bad *pb.WorkflowMutableState) { bad.ActivityInfos[5].ScheduledEventBatchId++ },
				"started": func(bad *pb.WorkflowMutableState) { bad.ActivityInfos[5].StartedEventId = 6 },
				"attempt": func(bad *pb.WorkflowMutableState) { bad.ActivityInfos[5].Attempt = 4 },
				"extra":   func(bad *pb.WorkflowMutableState) { bad.ActivityInfos[9] = bad.ActivityInfos[5] },
				"queue":   func(bad *pb.WorkflowMutableState) { bad.ActivityInfos[5].TaskQueue += "-wrong" },
				"beat": func(bad *pb.WorkflowMutableState) {
					bad.ActivityInfos[5].LastHeartbeatUpdateTime = bad.ActivityInfos[5].FirstScheduledTime
					if backoff {
						bad.ActivityInfos[5].LastHeartbeatUpdateTime = bad.ActivityInfos[5].ScheduledTime
					}
				},
			}
			if backoff {
				mutations["timer"] = func(bad *pb.WorkflowMutableState) { bad.ActivityInfos[5].TimerTaskStatus |= 1 }
				mutations["failure"] = func(bad *pb.WorkflowMutableState) { bad.ActivityInfos[5].RetryLastFailure = nil }
				mutations["request"] = func(bad *pb.WorkflowMutableState) { bad.ActivityInfos[5].RequestId = uuid.NewString() }
			}
			if mixed {
				mutations["missing"] = func(bad *pb.WorkflowMutableState) { delete(bad.ActivityInfos, 6) }
				mutations["duplicate"] = func(bad *pb.WorkflowMutableState) { bad.ActivityInfos[queuedID].ActivityId = pending.ActivityId }
				mutations["queued"] = func(bad *pb.WorkflowMutableState) {
					bad.ActivityInfos[queuedID].LastHeartbeatDetails = pending.LastHeartbeatDetails
				}
			}
			if withTimers {
				mutations["timer link"] = func(bad *pb.WorkflowMutableState) { bad.TimerInfos[run.RunId].StartedEventId = 5 }
				mutations["activity link"] = func(bad *pb.WorkflowMutableState) {
					id := bad.TimerInfos[run.RunId].StartedEventId
					bad.ActivityInfos[id] = bad.ActivityInfos[5]
					bad.ActivityInfos[id].ScheduledEventId = id
					delete(bad.ActivityInfos, 5)
				}
			}
			if cancelActivity {
				mutations["cancel flag"] = func(bad *pb.WorkflowMutableState) { bad.ActivityInfos[5].CancelRequested = false }
				mutations["cancel id"] = func(bad *pb.WorkflowMutableState) { bad.ActivityInfos[5].CancelRequestId-- }
			}
			for label, mutate := range mutations {
				bad := proto.Clone(state).(*pb.WorkflowMutableState)
				mutate(bad)
				if err := send(bad); status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("expected activity %s rejection: %v", label, err)
				}
				if rows, err := snapshotStorage(ctx, ns, run); err != nil || rows != "" {
					return fmt.Errorf("activity %s rejection published rows %q: %v", label, rows, err)
				}
			}
		}
		before := relay.stateReads.Load()
		for replay := range 2 {
			if replay == 1 && rustReceiver {
				bad := proto.Clone(state).(*pb.WorkflowMutableState)
				if cancelActivity {
					bad.ActivityInfos[5].CancelRequested = false
					bad.ActivityInfos[5].CancelRequestId = 0
				} else if mixed {
					bad.ActivityInfos[6].LastHeartbeatDetails = pending.LastHeartbeatDetails
				} else {
					bad.ActivityInfos[5].ActivityId = uuid.NewString()
				}
				if err := send(bad); status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("expected changed activity replay rejection: %v", err)
				}
				if withTimers {
					bad := proto.Clone(state).(*pb.WorkflowMutableState)
					bad.TimerInfos[run.RunId].ExpiryTime.Seconds++
					if err := send(bad); status.Code(err) != codes.InvalidArgument {
						return fmt.Errorf("expected changed mixed timer replay rejection: %v", err)
					}
				}
			}
			if err := send(state); err != nil {
				return err
			}
			if err := verify(run, events, 1); err != nil {
				return err
			}
			stored, err := read(ctx, target, run)
			if err != nil || stored.GetExecutionInfo().GetActivityCount() != int64(count) || len(stored.ActivityInfos) != count || relay.stateReads.Load() != before+1 {
				return fmt.Errorf("activity replay mismatch: %v want %v: %v", stored.GetActivityInfos(), state.ActivityInfos, err)
			}
			if withTimers && (stored.ExecutionInfo.UserTimerCount != 2 || len(stored.TimerInfos) != 2 || !proto.Equal(stored.TimerInfos[run.RunId], state.TimerInfos[run.RunId]) || !proto.Equal(stored.TimerInfos["earlier"], state.TimerInfos["earlier"])) {
				return fmt.Errorf("mixed timer replay mismatch: %v", stored.TimerInfos)
			}
			for id, expected := range state.ActivityInfos {
				if !proto.Equal(stored.ActivityInfos[id], expected) {
					return fmt.Errorf("activity %d: got %v want %v", id, stored.ActivityInfos[id], expected)
				}
			}
		}
		return checkWork()
	}
	outgoingUnlimited := tail == "signal-unlimited"
	outgoingTimeout := tail == "signal-timeout"
	outgoingCron := tail == "signal-cron-mixed" || tail == "signal-cron-result-timeout"
	holdTransfers := outgoingTimeout || tail == "signal-cron-result-timeout"
	if outgoingCron {
		tail = strings.TrimPrefix(tail, "signal-")
	}
	outgoingRetry := tail == "signal-retry" || outgoingUnlimited
	outgoingChain := tail == "signal-continued" || outgoingRetry || outgoingTimeout || outgoingCron
	signalWork := tail == "signal-work-activity" || tail == "signal-work-timer"
	standalone := signalWork || tail == "signal-outgoing" || tail == "signal-mixed" || tail == "signal-failed"
	var destination *common.WorkflowExecution
	var initialDestination *history.History
	activeDB := &workerCluster{restoreCluster: active}
	db := &workerCluster{restoreCluster: standby}
	if standalone || outgoingChain {
		destination, err = start()
		if err != nil {
			return err
		}
		initialDestination, err = fullLocalHistory(local, active.workflow, name, destination)
		if err != nil || len(initialDestination.GetEvents()) != 2 {
			return fmt.Errorf("unexpected initial destination: %v %v", initialDestination, err)
		}
		if _, err := activeDB.sql(ctx, `CREATE TABLE signal_inserts(run_id bytea, initiated_id bigint, data bytea);
CREATE FUNCTION observe_signal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO signal_inserts VALUES (NEW.run_id, NEW.initiated_id, NEW.data); RETURN NEW; END $$;
CREATE TRIGGER observe_signal AFTER INSERT ON signal_info_maps FOR EACH ROW EXECUTE FUNCTION observe_signal();`); err != nil {
			return err
		}
		if _, err := db.sql(ctx, `CREATE TABLE outgoing_tasks(data bytea);
CREATE FUNCTION observe_outgoing_task() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO outgoing_tasks VALUES (NEW.data); RETURN NEW; END $$;
CREATE TRIGGER observe_outgoing_task AFTER INSERT ON transfer_tasks FOR EACH ROW EXECUTE FUNCTION observe_outgoing_task();`); err != nil {
			return err
		}
	}
	if holdTransfers {
		runID, err := uuid.Parse(destination.RunId)
		if err != nil {
			return err
		}
		if _, err := activeDB.sql(ctx, fmt.Sprintf(`CREATE TABLE held_signals(data bytea);
CREATE FUNCTION hold_signal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO held_signals VALUES (NEW.data);
  DELETE FROM transfer_tasks WHERE shard_id=NEW.shard_id AND task_id=NEW.task_id;
  RETURN NEW;
END $$;
CREATE TRIGGER hold_signal AFTER INSERT ON transfer_tasks FOR EACH ROW
WHEN (position(convert_to('%s','UTF8') in NEW.data)>0) EXECUTE FUNCTION hold_signal();`, runID.String())); err != nil {
			return err
		}
	}
	checkTransfers := func() error {
		rows, err := db.sql(ctx, `SELECT encode(data,'hex') FROM outgoing_tasks`)
		if err != nil {
			return err
		}
		for _, row := range strings.Fields(rows) {
			data, err := hex.DecodeString(row)
			var task pb.TransferTaskInfo
			if err != nil || proto.Unmarshal(data, &task) != nil || task.TaskType == serverenums.TASK_TYPE_TRANSFER_SIGNAL_EXECUTION {
				return fmt.Errorf("unexpected standby transfer: %v %v", &task, err)
			}
		}
		if _, err := read(ctx, target, destination); status.Code(err) != codes.NotFound {
			return fmt.Errorf("sender recovery published the destination: %v", err)
		}
		return nil
	}
	if standalone {
		sender, state, events, err := outgoingSignalProbe(local, active, source, name, ns, destination)
		if err != nil {
			return err
		}
		original, err := fullLocalHistory(local, active.workflow, name, destination)
		if err != nil {
			return err
		}
		before := relay.stateReads.Load()
		peers := os.Getenv("RESTORE_RUST_PEERS")
		rustReceiver := peers == "receiver" || peers == "sender-rust"
		pending := state.NextEventId - 1 - int64(len(state.SignalInfos))
		activityID, timerID := int64(6), int64(7)
		if signalWork {
			pending = 5
			if tail == "signal-work-timer" {
				activityID, timerID = timerID, activityID
			}
			activity := state.ActivityInfos[activityID]
			timer := state.TimerInfos[sender.RunId]
			started := events.Events[timerID-1]
			attrs := started.GetTimerStartedEventAttributes()
			schedule := events.Events[activityID-1].GetActivityTaskScheduledEventAttributes()
			if state.ExecutionInfo.ActivityCount != 1 || len(state.ActivityInfos) != 1 || schedule.GetActivityId() != sender.RunId || schedule.WorkflowTaskCompletedEventId != 4 ||
				activity.GetActivityId() != sender.RunId || activity.ScheduledEventId != activityID || activity.ScheduledEventBatchId != 4 || activity.Attempt != 1 || activity.StartedEventId != 0 || activity.TimerTaskStatus != 0 ||
				state.ExecutionInfo.UserTimerCount != 1 || len(state.TimerInfos) != 1 || attrs.GetTimerId() != sender.RunId || attrs.WorkflowTaskCompletedEventId != 4 ||
				timer.GetTimerId() != sender.RunId || timer.StartedEventId != timerID || timer.TaskStatus != 0 || !timer.ExpiryTime.AsTime().Equal(started.EventTime.AsTime().Add(attrs.StartToFireTimeout.AsDuration())) {
				return fmt.Errorf("unexpected sender work: %v %v", activity, timer)
			}
			observedRuns[sender.RunId] = true
			if err := observeWork(); err != nil {
				return err
			}
		}
		if rustReceiver {
			mutations := map[string]func(*pb.WorkflowMutableState){
				"missing": func(bad *pb.WorkflowMutableState) { delete(bad.SignalInfos, 5) },
				"empty":   func(bad *pb.WorkflowMutableState) { bad.SignalInfos[5].RequestId = "" },
				"nil":     func(bad *pb.WorkflowMutableState) { bad.SignalInfos[5].RequestId = uuid.Nil.String() },
				"batch":   func(bad *pb.WorkflowMutableState) { bad.SignalInfos[5].InitiatedEventBatchId++ },
				"event":   func(bad *pb.WorkflowMutableState) { bad.SignalInfos[5].InitiatedEventId++ },
				"version": func(bad *pb.WorkflowMutableState) { bad.SignalInfos[5].Version++ },
				"extra":   func(bad *pb.WorkflowMutableState) { bad.SignalInfos[6] = bad.SignalInfos[5] },
				"count":   func(bad *pb.WorkflowMutableState) { bad.ExecutionInfo.SignalExternalCount++ },
			}
			if signalWork {
				mutations["activity overlap"] = func(bad *pb.WorkflowMutableState) {
					bad.ActivityInfos[5] = bad.ActivityInfos[activityID]
					bad.ActivityInfos[5].ScheduledEventId = 5
					delete(bad.ActivityInfos, activityID)
				}
			}
			if len(state.SignalInfos) == 2 {
				mutations = map[string]func(*pb.WorkflowMutableState){
					"missing": func(bad *pb.WorkflowMutableState) { delete(bad.SignalInfos, pending+1) },
					"duplicate": func(bad *pb.WorkflowMutableState) {
						bad.SignalInfos[pending+1].RequestId = bad.SignalInfos[pending].RequestId
					},
					"acked": func(bad *pb.WorkflowMutableState) { bad.SignalInfos[5] = bad.SignalInfos[pending] },
					"batch": func(bad *pb.WorkflowMutableState) { bad.SignalInfos[pending].InitiatedEventBatchId = 4 },
					"count": func(bad *pb.WorkflowMutableState) { bad.ExecutionInfo.SignalExternalCount-- },
				}
				if tail == "signal-failed" {
					mutations["failed"] = func(bad *pb.WorkflowMutableState) { bad.SignalInfos[10] = bad.SignalInfos[pending] }
				}
			}
			for label, mutate := range mutations {
				bad := proto.Clone(state).(*pb.WorkflowMutableState)
				mutate(bad)
				if err := send(bad); status.Code(err) != codes.InvalidArgument || relay.stateReads.Load() != before {
					return fmt.Errorf("expected %s evidence rejection without fetch: %v", label, err)
				}
				if rows, err := snapshotStorage(ctx, ns, sender); err != nil || rows != "" {
					return fmt.Errorf("%s evidence wrote rows %q: %v", label, rows, err)
				}
			}
		}
		for replay := range 2 {
			if replay == 1 && rustReceiver {
				bad := proto.Clone(state).(*pb.WorkflowMutableState)
				bad.SignalInfos[pending].RequestId = uuid.NewString()
				if err := send(bad); status.Code(err) != codes.InvalidArgument {
					return fmt.Errorf("expected changed outgoing UUID rejection: %v", err)
				}
				if signalWork {
					bad := proto.Clone(state).(*pb.WorkflowMutableState)
					bad.TimerInfos[sender.RunId].StartedEventId = 5
					if err := send(bad); status.Code(err) != codes.InvalidArgument {
						return fmt.Errorf("expected timer replay rejection: %v", err)
					}
					bad = proto.Clone(state).(*pb.WorkflowMutableState)
					bad.ActivityInfos[activityID].ActivityId = uuid.NewString()
					if err := send(bad); status.Code(err) != codes.InvalidArgument {
						return fmt.Errorf("expected activity replay rejection: %v", err)
					}
				}
				if len(state.SignalInfos) == 2 {
					bad.SignalInfos[pending].RequestId = state.SignalInfos[pending+1].RequestId
					bad.SignalInfos[pending+1].RequestId = state.SignalInfos[pending].RequestId
					if err := send(bad); status.Code(err) != codes.InvalidArgument {
						return fmt.Errorf("expected swapped outgoing UUID rejection: %v", err)
					}
				}
			}
			if err := send(state); err != nil {
				return err
			}
			if err := verify(sender, events, 1); err != nil {
				return err
			}
			stored, err := read(ctx, target, sender)
			if err != nil || len(stored.GetSignalInfos()) != len(state.SignalInfos) || stored.GetExecutionInfo().GetSignalExternalCount() != state.ExecutionInfo.SignalExternalCount || relay.stateReads.Load() != before+1 {
				return fmt.Errorf("outgoing signal changed on replay: %v %v", stored.GetSignalInfos(), err)
			}
			if signalWork && (stored.ExecutionInfo.ActivityCount != 1 || stored.ExecutionInfo.UserTimerCount != 1 || len(stored.ActivityInfos) != 1 || len(stored.TimerInfos) != 1 ||
				!proto.Equal(stored.ActivityInfos[activityID], state.ActivityInfos[activityID]) || !proto.Equal(stored.TimerInfos[sender.RunId], state.TimerInfos[sender.RunId])) {
				return fmt.Errorf("mixed sender work changed on replay")
			}
			for id, signal := range state.SignalInfos {
				if !proto.Equal(stored.SignalInfos[id], signal) {
					return fmt.Errorf("outgoing signal %d changed on replay", id)
				}
			}
		}
		if err := checkTransfers(); err != nil {
			return err
		}
		if tail == "signal-failed" {
			missing := events.Events[10].GetSignalExternalWorkflowExecutionFailedEventAttributes().WorkflowExecution
			if _, err := read(ctx, target, missing); status.Code(err) != codes.NotFound {
				return fmt.Errorf("failed destination published on standby: %v", err)
			}
		}
		delivered, err := fullLocalHistory(local, active.workflow, name, destination)
		if err != nil || !proto.Equal(original, delivered) || len(delivered.GetEvents()) != 3 || delivered.Events[2].GetWorkflowExecutionSignaledEventAttributes() == nil {
			return fmt.Errorf("sender replay changed destination history: %v %v", delivered, err)
		}
		fmt.Println("verified original outgoing UUID on both deliveries; no standby signal transfer or additional delivery")
		if signalWork {
			return checkWork()
		}
		return nil
	}
	if tail == "buffered" {
		var pending *pb.WorkflowMutableState
		reject := func(run *common.WorkflowExecution) error {
			before, err := snapshotStorage(ctx, ns, run)
			if err != nil {
				return err
			}
			reads := relay.stateReads.Load()
			for _, force := range []bool{false, true} {
				_, err := target.ReplicateWorkflowState(ctx, &hs.ReplicateWorkflowStateRequest{NamespaceId: ns, WorkflowState: pending, RemoteCluster: active.name, IsForceReplication: force})
				if status.Code(err) != codes.Internal || status.Convert(err).Message() != "Replicate non completed workflow state is not supported." {
					return fmt.Errorf("buffered snapshot force=%t: %v", force, err)
				}
			}
			after, err := snapshotStorage(ctx, ns, run)
			if err != nil || before != after || relay.stateReads.Load() != reads {
				return fmt.Errorf("buffered snapshot changed storage or fetched history: %v", err)
			}
			return nil
		}
		probe := func(run *common.WorkflowExecution) error {
			state, err := read(ctx, source, run)
			if err != nil || state.GetNextEventId() != 4 || len(state.GetBufferedEvents()) != 1 || !state.GetExecutionInfo().GetCancelRequested() {
				return fmt.Errorf("expected one persisted cancellation before flush, next=%d buffered=%d: %v", state.GetNextEventId(), len(state.GetBufferedEvents()), err)
			}
			buffer := state.BufferedEvents[0]
			if buffer.EventId != server.BufferedEventID || buffer.GetWorkflowExecutionCancelRequestedEventAttributes().GetCause() != run.RunId {
				return fmt.Errorf("unexpected buffered cancellation: %v", buffer)
			}
			artifact, err := source.SyncWorkflowState(ctx, &hs.SyncWorkflowStateRequest{NamespaceId: ns, Execution: run, TargetClusterId: 2})
			if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.WorkflowNotReady); !ok || artifact != nil || status.Convert(err).Message() != "workflow has buffered events" {
				return fmt.Errorf("expected WorkflowNotReady before flush: %v", err)
			}
			pending = state
			if err := reject(run); err != nil {
				return err
			}
			if rows, err := snapshotStorage(ctx, ns, run); err != nil || rows != "" {
				return fmt.Errorf("buffered run published rows %q: %v", rows, err)
			}
			return nil
		}
		chain, err := snapshotSuccessor(local, active, source, name, ns, "continue-requested-canceled", 1, probe, nil)
		if err != nil {
			return err
		}
		item := chain[0]
		closed, err := read(ctx, source, item.run)
		if err != nil || pending == nil || len(closed.GetBufferedEvents()) != 0 || !proto.Equal(pending.BufferedEvents[0].GetWorkflowExecutionCancelRequestedEventAttributes(), item.events.Events[4].GetWorkflowExecutionCancelRequestedEventAttributes()) {
			return fmt.Errorf("cancellation did not flush to event 5: %v", err)
		}
		reads := relay.stateReads.Load()
		for range 2 {
			if err := send(closed); err != nil {
				return err
			}
			if err := reject(item.run); err != nil {
				return err
			}
			if err := verify(item.run, item.events, 1); err != nil {
				return err
			}
		}
		if relay.stateReads.Load() != reads+1 {
			return fmt.Errorf("expected one history fetch after flush")
		}
		fmt.Println("buffered cancellation rejected before flush and after replay; recovered event 5 once")
		return nil
	}
	unlimited := strings.HasPrefix(tail, "cron-unlimited-")
	cancelRetry := tail == "cron-unlimited-failure" || tail == "cron-unlimited-timeout"
	cronListed := tail == "cron-listed-failure" || tail == "cron-listed-timeout"
	cronTypes := cronListed || tail == "cron-other-failure" || tail == "cron-other-timeout"
	finite := tail == "cron-finite-failure" || tail == "cron-finite-timeout"
	if finite {
		tail = strings.Replace(tail, "cron-finite-", "cron-policy-", 1)
	}
	cronThree := tail == "cron-three-failure" || tail == "cron-three-timeout"
	if cronThree {
		tail = strings.Replace(tail, "cron-three-", "cron-policy-", 1)
	}
	typeList := tail == "listed-timeout" || tail == "unlisted-timeout" || tail == "expire-listed"
	expiry := typeList || tail == "expire-retry" || tail == "expire-continue" || tail == "cutoff-retry" || tail == "cutoff-continue"
	remainingOrders := tail == "timeout-orders"
	if remainingOrders {
		tail = "timeout-exhausted"
	}
	combined := unlimited || cronTypes || tail == "cron-policy-success" || tail == "cron-policy-failure" || tail == "cron-policy-timeout"
	cronChild := tail == "cron-parent-canceled-tail" || tail == "cron-failed-parent-canceled-tail" || strings.HasPrefix(tail, "child-cron-")
	childPolicy := cronChild && (strings.HasPrefix(tail, "child-cron-policy-") || strings.HasPrefix(tail, "child-cron-unlimited-"))
	cron := cronChild || combined || tail == "cron" || tail == "cron-failure" || tail == "cron-mixed" || tail == "cron-timeout" || tail == "cron-result-timeout"
	threeRuns := tail == "timeout-retry" || tail == "cron-mixed" || tail == "cron-result-timeout" || (combined && !cronListed && tail != "cron-policy-success")
	retryChild := strings.HasSuffix(tail, "retry-parent-canceled-tail")
	parentClose := cronChild || retryChild || tail == "parent-canceled-tail" || tail == "nested-parent-canceled-tail"
	cancellation := parentClose || tail == "external-canceled-tail" || tail == "requested-canceled-tail" || tail == "canceled-tail"
	includeRoot := (cancellation && !retryChild && !cronChild) || tail == "terminated-tail" || tail == "timeout-root" || (expiry && tail != "cutoff-continue")
	signalChain := tail == "signal-tail" || tail == "signal-workflow-tail" || tail == "signal-pending-tail"
	focusedTail := timerChain || activityChain || outgoingChain || cron || expiry || includeRoot || retryChild || signalChain || tail == "delayed-terminated-tail" || tail == "failed-tail" || tail == "timeout-tail" || tail == "timeout-retry" || tail == "timeout-exhausted"
	var takeover []func() error
	rootSizes := []int{1, 2, 3, 7, 17}
	signaled := tail == "signal"
	if signaled {
		rootSizes = []int{1, 2, 3, 4}
	} else if focusedTail {
		rootSizes = nil
	}
	for _, tasks := range rootSizes {
		for _, failed := range []bool{false, true} {
			run, events, err := closedSnapshotRoot(local, active, name, ns, tasks, failed, signaled, source)
			if err != nil {
				return err
			}
			snapshot, err := read(ctx, source, run)
			if err != nil {
				return err
			}
			if _, err := read(ctx, target, run); status.Code(err) != codes.NotFound {
				return fmt.Errorf("root present before delivery: %v", err)
			}
			before := relay.stateReads.Load()
			for range 2 {
				if err := send(snapshot); err != nil {
					return err
				}
				if err := verify(run, events, 1); err != nil {
					return err
				}
				if relay.stateReads.Load() != before+1 {
					return fmt.Errorf("unexpected remote reads for %s", run.RunId)
				}
				if signaled {
					stored, err := read(ctx, target, run)
					var ids []string
					var count int64
					for _, event := range events.Events {
						if signal := event.GetWorkflowExecutionSignaledEventAttributes(); signal != nil {
							count++
							if signal.ExternalWorkflowExecution == nil {
								ids = append(ids, signal.RequestId)
							}
						}
					}
					slices.Sort(ids)
					sourceIDs := slices.Clone(snapshot.SignalRequestedIds)
					storedIDs := slices.Clone(stored.GetSignalRequestedIds())
					slices.Sort(sourceIDs)
					slices.Sort(storedIDs)
					if err != nil || stored.GetExecutionInfo().GetSignalCount() != count || len(stored.GetBufferedEvents()) != 0 ||
						!slices.Equal(sourceIDs, ids) || !slices.Equal(storedIDs, ids) {
						return fmt.Errorf("signal state count=%d source IDs=%v stored IDs=%v: %v", stored.GetExecutionInfo().GetSignalCount(), snapshot.SignalRequestedIds, stored.GetSignalRequestedIds(), err)
					}
				}
			}
			takeover = append(takeover, func() error {
				if err := verify(run, events, 1); err != nil {
					return err
				}
				before := relay.stateReads.Load()
				if err := send(snapshot); err != nil {
					return err
				}
				if relay.stateReads.Load() != before {
					return fmt.Errorf("Go refetched existing run %s", run.RunId)
				}
				return verify(run, events, 1)
			})
		}
	}
	baseReads := relay.stateReads.Load()
	if baseReads != 1+int32(len(takeover)) {
		return fmt.Errorf("expected one successful fetch per closed root, got %d", baseReads)
	}
	if signaled {
		fmt.Println("verified client signals before and during task start, completed and failed roots, duplicate replay without refetch")
		return nil
	}
	type delivery struct {
		kind  string
		order []int
	}
	scenarios := []delivery{
		{"retry", []int{0, 1}}, {"continue", []int{0, 1}},
		{"retry", []int{1, 0}}, {"continue", []int{1, 0}},
		{"retry", []int{0, 1, 2}}, {"continue", []int{0, 1, 2}},
		{"retry", []int{0, 2, 1}}, {"continue", []int{0, 2, 1}},
		{"retry", []int{1, 0, 2}}, {"continue", []int{1, 0, 2}},
		{"retry", []int{1, 2, 0}}, {"continue", []int{1, 2, 0}},
		{"retry", []int{2, 0, 1}}, {"continue", []int{2, 0, 1}},
		{"retry", []int{2, 1, 0}}, {"continue", []int{2, 1, 0}},
	}
	if activityTimeout || timerTimeout {
		scenarios = []delivery{{"continue", []int{0, 1}}, {"continue", []int{1, 0}}}
	} else if outgoingTimeout {
		scenarios = []delivery{{"continue", []int{0}}, {"continue", []int{0, 1}}, {"continue", []int{1, 0}}}
	} else if cancelRetry {
		scenarios = append(scenarios, delivery{"continue", []int{3, 1, 2, 0}})
	} else if finite {
		scenarios = nil
		for _, limit := range []int{1, 4, 6} {
			forward := make([]int, limit+1)
			for i := range forward {
				forward[i] = i
			}
			reverse := slices.Clone(forward)
			slices.Reverse(reverse)
			scenarios = append(scenarios, delivery{"continue", forward}, delivery{"continue", reverse})
			if limit > 1 {
				// Deliver the reset first, then independently leave one missing
				// retry directly before reset and deeper in its ancestry.
				for _, pos := range []int{1, 2} {
					order := slices.Clone(reverse)
					order[pos], order[pos+1] = order[pos+1], order[pos]
					scenarios = append(scenarios, delivery{"continue", order})
				}
			}
		}
	} else if remainingOrders || cronThree {
		var orders []delivery
		for _, base := range scenarios {
			if base.kind != "continue" || len(base.order) != 3 {
				continue
			}
			for pos := 0; pos <= len(base.order); pos++ {
				order := slices.Insert(slices.Clone(base.order), pos, 3)
				if remainingOrders && (slices.Equal(order, []int{0, 1, 2, 3}) || slices.Equal(order, []int{3, 2, 1, 0})) {
					continue
				}
				orders = append(orders, delivery{"continue", order})
			}
		}
		scenarios = orders
	}
	if includeRoot {
		scenarios = append(scenarios, delivery{"continue", []int{0}})
	}
	outgoingIDs := map[uuid.UUID]string{}
	activityRequests := map[string]string{}
	if activityChain || timerChain {
		if err := observeWork(); err != nil {
			return err
		}
	}
	for _, scenario := range scenarios {
		kind := scenario.kind
		if focusedTail {
			if kind != "continue" || (!cancelRetry && !finite && !cronThree && threeRuns && len(scenario.order) != 3) {
				continue
			}
			kind = "continue-" + strings.TrimSuffix(tail, "-tail")
			if timerCron {
				kind = "timer-" + tail
			} else if activityCron {
				kind = "activity-" + tail
			} else if outgoingRetry {
				kind = "retry"
			} else if outgoingTimeout {
				kind = "timeout-root"
			} else if cron || tail == "timeout-root" || expiry {
				kind = tail
			}
			if tail == "timeout-exhausted" && len(scenario.order) == 2 {
				// A retry needs at least three runs. Use these two slots for a second retry.
				if scenario.order[0] == 0 {
					scenario.order = []int{0, 1, 2, 3}
				} else {
					scenario.order = []int{3, 2, 1, 0}
				}
			}
		}
		fmt.Printf("delivering %s order=%v\n", kind, scenario.order)
		chain, err := snapshotSuccessor(local, active, source, name, ns, kind, len(scenario.order), nil, destination)
		if err != nil {
			return err
		}
		last := chain[len(chain)-1].run
		checkProgress := func(item *snapshotRun, state *pb.WorkflowMutableState) error {
			if activityRetry || tail == "timer-retry" || timerTimeout {
				info := state.GetExecutionInfo()
				start := item.events.Events[0].GetWorkflowExecutionStartedEventAttributes()
				if !info.GetHasRetryPolicy() || info.Attempt != start.Attempt || info.RetryMaximumAttempts != int32(len(chain)) ||
					!proto.Equal(info.RetryInitialInterval, start.RetryPolicy.GetInitialInterval()) || info.RetryBackoffCoefficient != start.RetryPolicy.GetBackoffCoefficient() {
					return fmt.Errorf("workflow retry mismatch for %s", item.run.RunId)
				}
			}
			if timerChain {
				event := item.events.Events[4]
				attrs := event.GetTimerStartedEventAttributes()
				row := state.GetTimerInfos()[item.run.WorkflowId]
				wantStatus := int64(1)
				if timerTimeout || (timerCron && strings.HasSuffix(tail, "-timeout")) {
					wantStatus = 0
				}
				if timerCron && combined {
					info := state.GetExecutionInfo()
					start := item.events.Events[0].GetWorkflowExecutionStartedEventAttributes()
					policy := start.GetRetryPolicy()
					if !info.GetHasRetryPolicy() || policy == nil || info.Attempt != start.Attempt || info.RetryMaximumAttempts != policy.MaximumAttempts || info.CronSchedule != start.CronSchedule ||
						!proto.Equal(info.RetryInitialInterval, policy.InitialInterval) || info.RetryBackoffCoefficient != policy.BackoffCoefficient ||
						!proto.Equal(info.RetryMaximumInterval, policy.MaximumInterval) || !slices.Equal(info.RetryNonRetryableErrorTypes, policy.NonRetryableErrorTypes) {
						return fmt.Errorf("timer cron retry mismatch for %s", item.run.RunId)
					}
				}
				if attrs.GetTimerId() != item.run.WorkflowId || attrs.WorkflowTaskCompletedEventId != 4 || state.GetExecutionInfo().GetUserTimerCount() != 1 || len(state.TimerInfos) != 1 ||
					row.GetTimerId() != item.run.WorkflowId || row.StartedEventId != 5 || row.Version != event.Version || row.TaskStatus != wantStatus ||
					!row.ExpiryTime.AsTime().Equal(event.EventTime.AsTime().Add(attrs.StartToFireTimeout.AsDuration())) || !proto.Equal(row, item.state.TimerInfos[item.run.WorkflowId]) {
					return fmt.Errorf("timer progress mismatch for %s: %v event %v", item.run.RunId, row, event)
				}
				observedRuns[item.run.RunId] = true
				return nil
			}
			if activityChain {
				row := state.GetActivityInfos()[5]
				if state.GetExecutionInfo().GetActivityCount() != 1 || len(state.ActivityInfos) != 1 || row.GetActivityId() != item.run.WorkflowId || row.ScheduledEventId != 5 || row.ScheduledEventBatchId != 4 ||
					row.StartedEventId != server.TransientEventID || row.Attempt != 1 || row.RequestId == "" || row.CancelRequested || row.RetryLastFailure != nil || row.LastHeartbeatUpdateTime == nil ||
					!proto.Equal(row.LastHeartbeatDetails, activityBeat(item.run, 1)) || !proto.Equal(row, item.state.ActivityInfos[5]) {
					return fmt.Errorf("activity progress mismatch for %s: %v", item.run.RunId, row)
				}
				if owner := activityRequests[row.RequestId]; owner != "" && owner != item.run.RunId {
					return fmt.Errorf("activity request reused by %s and %s", owner, item.run.RunId)
				}
				activityRequests[row.RequestId] = item.run.RunId
				observedRuns[item.run.RunId] = true
				return nil
			}
			if outgoingChain {
				pending := state.GetSignalInfos()[5]
				if outgoingRetry || (outgoingTimeout && len(chain) > 1) {
					info := state.GetExecutionInfo()
					start := item.events.Events[0].GetWorkflowExecutionStartedEventAttributes()
					policy := start.GetRetryPolicy()
					limit := int32(len(chain))
					if outgoingUnlimited {
						limit = 0
					}
					if !info.GetHasRetryPolicy() || info.Attempt != start.Attempt || info.RetryMaximumAttempts != limit ||
						!proto.Equal(info.RetryInitialInterval, policy.GetInitialInterval()) || info.RetryBackoffCoefficient != policy.GetBackoffCoefficient() {
						return fmt.Errorf("retry metadata mismatch for %s", item.run.RunId)
					}
				}
				if state.GetExecutionInfo().GetSignalExternalCount() != 1 || len(state.SignalInfos) != 1 || !proto.Equal(pending, item.state.SignalInfos[5]) || pending.GetInitiatedEventId() != 5 || pending.GetInitiatedEventBatchId() != 4 {
					return fmt.Errorf("incorrect pending signal for %s: %v", item.run.RunId, pending)
				}
				return nil
			}
			if !signalChain {
				return nil
			}
			count := int64(2)
			if kind == "continue-signal-workflow" || kind == "continue-signal-pending" {
				count++
			}
			ids := state.GetSignalRequestedIds()
			wantIDs := 2
			if kind == "continue-signal-pending" {
				wantIDs++
				if item.pendingSignalID == "" || !slices.Contains(ids, item.pendingSignalID) {
					return fmt.Errorf("lost transfer ID for %s: %v", item.run.RunId, ids)
				}
			}
			if state.GetExecutionInfo().GetSignalCount() != count || len(state.GetBufferedEvents()) != 0 || len(ids) != wantIDs ||
				!slices.Contains(ids, item.run.WorkflowId) || !slices.Contains(ids, item.run.RunId) {
				return fmt.Errorf("unexpected signal state for %s: %v", item.run.RunId, ids)
			}
			return nil
		}
		hasCurrent := false
		checkOwner := func() error {
			current, err := target.GetMutableState(ctx, &hs.GetMutableStateRequest{NamespaceId: ns, Execution: &common.WorkflowExecution{WorkflowId: last.WorkflowId}})
			if hasCurrent {
				if err != nil || !proto.Equal(current.GetExecution(), last) {
					return fmt.Errorf("%s expected %v current, got %v: %v", kind, last, current.GetExecution(), err)
				}
			} else if status.Code(err) != codes.NotFound {
				return fmt.Errorf("%s linked predecessor unexpectedly current: %v", kind, err)
			}
			return nil
		}
		for _, index := range scenario.order {
			item := chain[index]
			item.state, err = read(ctx, source, item.run)
			if err != nil {
				return err
			}
			if err := checkProgress(item, item.state); err != nil {
				return err
			}
			if outgoingChain {
				runID := uuid.MustParse(item.run.RunId)
				row, err := activeDB.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM signal_inserts WHERE run_id=decode('%x','hex') AND initiated_id=5`, runID[:]))
				if err != nil {
					return err
				}
				data, err := hex.DecodeString(row)
				var initial pb.SignalInfo
				if err != nil || proto.Unmarshal(data, &initial) != nil || !proto.Equal(&initial, item.state.SignalInfos[5]) {
					return fmt.Errorf("original signal mismatch for %s", item.run.RunId)
				}
				id, err := uuid.Parse(initial.RequestId)
				if err != nil || id == uuid.Nil || outgoingIDs[id] != "" {
					return fmt.Errorf("invalid or reused outgoing ID for %s", item.run.RunId)
				}
				outgoingIDs[id] = item.run.RunId
			}
			if _, err := read(ctx, target, item.run); status.Code(err) != codes.NotFound {
				return fmt.Errorf("unexpected preexisting %s run: %v", kind, err)
			}
			before := relay.stateReads.Load()
			for range 2 {
				if err := send(item.state); err != nil {
					return fmt.Errorf("%s run %d: %w", kind, index, err)
				}
				superseded[item.run.RunId] = item.run != last
				hasCurrent = hasCurrent || item.run == last
				if err := checkOwner(); err != nil {
					return err
				}
				if err := verify(item.run, item.events, 1); err != nil {
					return err
				}
				stored, err := read(ctx, target, item.run)
				if err != nil {
					return err
				}
				if err := checkProgress(item, stored); err != nil {
					return err
				}
				if item.branches == nil {
					item.branches = stored.ExecutionInfo.VersionHistories
				} else if !proto.Equal(item.branches, stored.ExecutionInfo.VersionHistories) {
					return fmt.Errorf("%s duplicate changed branch %s", kind, item.run.RunId)
				}
				if relay.stateReads.Load() != before+1 {
					return fmt.Errorf("unexpected %s backfill count", kind)
				}
			}
		}
		peers := os.Getenv("RESTORE_RUST_PEERS")
		if timerChain && (peers == "receiver" || peers == "sender-rust") {
			bad := proto.Clone(chain[0].state).(*pb.WorkflowMutableState)
			bad.TimerInfos = chain[1].state.TimerInfos
			if err := send(bad); status.Code(err) != codes.InvalidArgument {
				return fmt.Errorf("expected cross-run timer rejection: %v", err)
			}
		}
		if activityChain && (peers == "receiver" || peers == "sender-rust") {
			bad := proto.Clone(chain[0].state).(*pb.WorkflowMutableState)
			bad.ActivityInfos[5].LastHeartbeatDetails = chain[1].state.ActivityInfos[5].LastHeartbeatDetails
			if err := send(bad); status.Code(err) != codes.InvalidArgument {
				return fmt.Errorf("expected cross-run heartbeat rejection: %v", err)
			}
		}
		check := func() error {
			before := relay.stateReads.Load()
			for _, item := range chain {
				if err := send(item.state); err != nil {
					return err
				}
				if err := verify(item.run, item.events, 1); err != nil {
					return err
				}
				if err := checkOwner(); err != nil {
					return err
				}
				got, err := read(ctx, target, item.run)
				if err != nil || got.ExecutionInfo.FirstExecutionRunId != chain[0].run.RunId || got.ExecutionInfo.NewExecutionRunId != item.state.ExecutionInfo.NewExecutionRunId {
					return fmt.Errorf("%s persisted links: %v", kind, err)
				}
				if err := checkProgress(item, got); err != nil {
					return err
				}
				if !proto.Equal(item.branches, got.ExecutionInfo.VersionHistories) || got.ExecutionInfo.Attempt != item.state.ExecutionInfo.Attempt {
					return fmt.Errorf("%s branch or attempt changed for %s", kind, item.run.RunId)
				}
				if cron && got.ExecutionInfo.CronSchedule != item.state.ExecutionInfo.CronSchedule {
					return fmt.Errorf("cron schedule changed for %s", item.run.RunId)
				}
				if cancellation && got.ExecutionInfo.CancelRequested != item.state.ExecutionInfo.CancelRequested {
					return fmt.Errorf("cancel request flag changed for %s", item.run.RunId)
				}
				if parentClose {
					info := got.ExecutionInfo
					start := item.events.Events[0].GetWorkflowExecutionStartedEventAttributes()
					first := chain[0].events.Events[0].GetWorkflowExecutionStartedEventAttributes()
					parent := first.GetParentWorkflowExecution()
					root := first.GetRootWorkflowExecution()
					if !proto.Equal(start.GetParentWorkflowExecution(), parent) || !proto.Equal(start.GetRootWorkflowExecution(), root) ||
						info.ParentNamespaceId != ns || info.ParentWorkflowId != parent.GetWorkflowId() || info.ParentRunId != parent.GetRunId() ||
						info.ParentInitiatedId != 5 || info.ParentInitiatedVersion != first.GetParentInitiatedEventVersion() ||
						info.RootWorkflowId != root.GetWorkflowId() || info.RootRunId != root.GetRunId() {
						return fmt.Errorf("parent ancestry changed for %s", item.run.RunId)
					}
				}
				if (combined || retryChild || childPolicy) && (!got.ExecutionInfo.HasRetryPolicy || got.ExecutionInfo.RetryMaximumAttempts != item.state.ExecutionInfo.RetryMaximumAttempts ||
					!proto.Equal(got.ExecutionInfo.RetryInitialInterval, item.state.ExecutionInfo.RetryInitialInterval)) {
					return fmt.Errorf("%s retry policy changed for %s", kind, item.run.RunId)
				}
				if expiry || cronTypes || unlimited {
					if (typeList || cronTypes || unlimited) && !slices.Equal(got.ExecutionInfo.RetryNonRetryableErrorTypes, item.state.ExecutionInfo.RetryNonRetryableErrorTypes) {
						return fmt.Errorf("%s changed non-retryable types for %s", kind, item.run.RunId)
					}
					deadline := chain[0].state.ExecutionInfo.WorkflowExecutionExpirationTime
					if deadline == nil || !proto.Equal(got.ExecutionInfo.WorkflowExecutionExpirationTime, deadline) ||
						!proto.Equal(got.ExecutionInfo.CloseTime, item.state.ExecutionInfo.CloseTime) {
						return fmt.Errorf("%s deadline or close time changed for %s", kind, item.run.RunId)
					}
				}
			}
			if relay.stateReads.Load() != before {
				return fmt.Errorf("%s duplicate fetch", kind)
			}
			fmt.Printf("verified %s order=%v current=%s without refetch\n", kind, scenario.order, last.RunId)
			return nil
		}
		if err := check(); err != nil {
			return err
		}
		if focusedTail {
			previous := chain[max(0, len(chain)-2)]
			stale := proto.Clone(previous.state).(*pb.WorkflowMutableState)
			stale.ExecutionInfo.VersionHistories.Histories[0].Items[0].EventId--
			stale.NextEventId--
			before, err := snapshotStorage(ctx, ns, previous.run)
			if err != nil {
				return err
			}
			reads := relay.stateReads.Load()
			if err := send(stale); status.Code(err) != codes.Aborted {
				return fmt.Errorf("expected stale predecessor rejection: %v", err)
			}
			after, err := snapshotStorage(ctx, ns, previous.run)
			if err != nil || before == "" || after != before || reads != relay.stateReads.Load() {
				return fmt.Errorf("stale predecessor changed storage or refetched: %v", err)
			}
			if err := check(); err != nil {
				return err
			}
			fmt.Printf("%s tail retained current after stale predecessor order=%v\n", strings.TrimSuffix(tail, "-tail"), scenario.order)
		}
		takeover = append(takeover, check)
	}
	const chainReads = 2 * (2*2 + 6*3)
	if focusedTail {
		wantReads := int32(chainReads / 2)
		if activityTimeout || timerTimeout {
			wantReads = 4
		} else if outgoingTimeout {
			wantReads = 5
		} else if cancelRetry {
			wantReads = 2*2 + 6*3 + 4
		} else if finite {
			wantReads = 2*2 + 4*5 + 4*7
		} else if cronThree {
			wantReads = 24 * 4
		} else if remainingOrders {
			wantReads = 22 * 4
		} else if includeRoot {
			wantReads = 1 + 2*2 + 6*3
		} else if threeRuns {
			wantReads = 6 * 3
		} else if tail == "timeout-exhausted" {
			wantReads = 6*3 + 2*4
		}
		if relay.stateReads.Load() != baseReads+wantReads {
			return fmt.Errorf("unexpected %s history reads %d", tail, relay.stateReads.Load()-baseReads)
		}
		if timerChain {
			return checkWork()
		}
		if activityChain {
			if len(activityRequests) != int(wantReads) {
				return fmt.Errorf("unexpected activity request count %d", len(activityRequests))
			}
			return checkWork()
		}
		if outgoingChain {
			if holdTransfers {
				rows, err := activeDB.sql(ctx, `SELECT encode(data,'hex') FROM held_signals`)
				if err != nil {
					return err
				}
				remaining := map[string]bool{}
				for _, run := range outgoingIDs {
					remaining[run] = true
				}
				for _, row := range strings.Fields(rows) {
					data, err := hex.DecodeString(row)
					var task pb.TransferTaskInfo
					if err != nil || proto.Unmarshal(data, &task) != nil || !remaining[task.RunId] || task.TargetRunId != destination.RunId || task.TaskType != serverenums.TASK_TYPE_TRANSFER_SIGNAL_EXECUTION || task.ScheduledEventId != 5 {
						return fmt.Errorf("unexpected held transfer: %v %v", &task, err)
					}
					delete(remaining, task.RunId)
				}
				if len(remaining) != 0 {
					return fmt.Errorf("missing held transfers: %v", remaining)
				}
			}
			if err := checkTransfers(); err != nil {
				return err
			}
			got, err := fullLocalHistory(local, active.workflow, name, destination)
			if err != nil || !proto.Equal(initialDestination, got) || len(outgoingIDs) != int(wantReads) {
				return fmt.Errorf("unexpected pending IDs or destination delivery: %d %v %v", len(outgoingIDs), got, err)
			}
			fmt.Printf("verified %d run-specific outgoing UUIDs without standby transfer or destination delivery\n", len(outgoingIDs))
		}
		return nil
	}
	if relay.stateReads.Load() != baseReads+chainReads {
		return fmt.Errorf("expected %d successor-chain reads", chainReads)
	}
	var afterFailover []func() error
	for _, test := range []string{"disagreement", "competing", "stale", "new-owner", "running", "handoff", "append", "commit", "same-version"} {
		changing := test == "handoff" || test == "commit" || test == "append"
		running := test == "running" || changing || test == "same-version"
		lateOwner := test == "new-owner" || running
		var chain []*snapshotRun
		var root, owner *snapshotRun
		prepare := func() error {
			runs, err := snapshotSuccessor(local, active, source, name, ns, "continue", 3, nil, nil)
			if err != nil {
				return err
			}
			chain, root, owner = runs, runs[0], runs[2]
			root.state, err = read(ctx, source, root.run)
			return err
		}
		if test != "same-version" {
			if err := prepare(); err != nil {
				return err
			}
		}
		seed := func() error {
			if test == "competing" || lateOwner {
				req := smokeStartRequest(name)
				req.WorkflowId = root.run.WorkflowId
				started, err := active.workflow.StartWorkflowExecution(ctx, req)
				if err != nil {
					return err
				}
				owner = &snapshotRun{run: &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}}
				if !running {
					if err := closeRun(owner.run); err != nil {
						return err
					}
				}
				owner.events, err = fullLocalHistory(local, active.workflow, name, owner.run)
				if err != nil {
					return err
				}
			}
			if running {
				if err := deliverOwnerBatch(ctx, target, ns, owner.run, owner.events.Events, nil); err != nil {
					return err
				}
				return verify(owner.run, owner.events, 1)
			}
			state, err := read(ctx, source, owner.run)
			if err != nil {
				return err
			}
			if test == "disagreement" {
				relay.alterStart.Store(&snapshotStartOverride{runID: owner.run.RunId, previous: first.RunId})
				defer relay.alterStart.Store(nil)
				owner.events.Events[0].GetWorkflowExecutionStartedEventAttributes().ContinuedExecutionRunId = first.RunId
			}
			if err := send(state); err != nil {
				return fmt.Errorf("%s seed: %w", test, err)
			}
			return verify(owner.run, owner.events, 1)
		}
		if !lateOwner {
			if err := seed(); err != nil {
				return err
			}
		}
		probe := func() error {
			if test == "same-version" {
				if err := prepare(); err != nil {
					return err
				}
			}
			if lateOwner {
				if err := seed(); err != nil {
					return err
				}
			}
			superseded[root.run.RunId] = true
			before := relay.stateReads.Load()
			var previous *snapshotRun
			if changing {
				previous = owner
				var err error
				owner, err = changeSnapshotOwner(local, active, standby, target, relay, name, ns, previous, root, send, test)
				if err != nil {
					return err
				}
				superseded[previous.run.RunId] = true
			}
			original, err := read(ctx, target, owner.run)
			if err != nil {
				return err
			}
			wantVersion := int64(1)
			if lateOwner {
				wantVersion = 11
			}
			rootVersion := int64(1)
			if test == "same-version" {
				rootVersion = 11
				if root.state.ExecutionInfo.LastRunningClock >= original.ExecutionInfo.LastRunningClock {
					return fmt.Errorf("running owner clock did not advance")
				}
			}
			if root.events.Events[0].Version != rootVersion || owner.events.Events[0].Version != wantVersion || root.state.ExecutionInfo.NewExecutionRunId != chain[1].run.RunId {
				return fmt.Errorf("%s invalid versions or middle link", test)
			}
			check := func() error {
				if previous != nil {
					if err := verify(previous.run, previous.events, 1); err != nil {
						return err
					}
				}
				current, err := target.GetMutableState(ctx, &hs.GetMutableStateRequest{NamespaceId: ns, Execution: &common.WorkflowExecution{WorkflowId: root.run.WorkflowId}})
				if err != nil || !proto.Equal(current.GetExecution(), owner.run) {
					return fmt.Errorf("%s owner changed: %v %v", test, current.GetExecution(), err)
				}
				if err := verify(owner.run, owner.events, 1); err != nil {
					return err
				}
				stored, err := read(ctx, target, owner.run)
				if err != nil || !proto.Equal(stored.GetExecutionInfo().GetVersionHistories(), original.ExecutionInfo.VersionHistories) || stored.ExecutionInfo.LastRunningClock != original.ExecutionInfo.LastRunningClock {
					return fmt.Errorf("%s changed current branch or clock: %v", test, err)
				}
				parked, err := read(ctx, target, root.run)
				if err != nil || parked.ExecutionInfo.NewExecutionRunId != chain[1].run.RunId || parked.ExecutionState.State != root.state.ExecutionState.State {
					return fmt.Errorf("%s changed non-current root: %v", test, err)
				}
				if _, err := read(ctx, target, chain[1].run); status.Code(err) != codes.NotFound {
					return fmt.Errorf("%s unexpected middle: %v", test, err)
				}
				return verify(root.run, root.events, 1)
			}
			if previous == nil {
				if err := send(root.state); err != nil {
					return fmt.Errorf("%s initial delivery: %w", test, err)
				}
			}
			replay := func() error {
				if err := check(); err != nil {
					return err
				}
				reads := relay.stateReads.Load()
				if err := send(root.state); err != nil {
					return err
				}
				if relay.stateReads.Load() != reads {
					return fmt.Errorf("%s duplicate refetch", test)
				}
				fmt.Printf("safety %s root=%d owner=%d current=%s\n", test, root.events.Events[0].Version, owner.events.Events[0].Version, owner.run.RunId)
				return check()
			}
			if relay.stateReads.Load() != before+1 {
				return fmt.Errorf("%s expected one root fetch", test)
			}
			takeover = append(takeover, replay)
			return replay()
		}
		if lateOwner || test == "stale" {
			afterFailover = append(afterFailover, probe)
		} else if err := probe(); err != nil {
			return err
		}
	}
	beforeFork := relay.stateReads.Load()
	fork, err := start()
	if err != nil {
		return err
	}
	prefix, err := fullLocalHistory(local, active.workflow, name, fork)
	if err != nil || len(prefix.GetEvents()) != 2 {
		return fmt.Errorf("missing prefix: %v", err)
	}
	loser := proto.Clone(firstHistory.Events[2]).(*history.HistoryEvent)
	loser.GetWorkflowExecutionTerminatedEventAttributes().Reason = "old owner close"
	for _, batch := range [][]*history.HistoryEvent{prefix.Events, {loser}} {
		raw, err := proto.Marshal(&history.History{Events: batch})
		if err != nil {
			return err
		}
		_, err = target.ReplicateEventsV2(ctx, &hs.ReplicateEventsV2Request{NamespaceId: ns, WorkflowExecution: fork, VersionHistoryItems: []*versions.VersionHistoryItem{{EventId: batch[len(batch)-1].EventId, Version: 1}}, Events: &common.DataBlob{EncodingType: enums.ENCODING_TYPE_PROTO3, Data: raw}})
		if err != nil {
			return fmt.Errorf("seed branch: %w", err)
		}
	}
	prior = &history.History{Events: append(prefix.Events, loser)}
	if err := verify(fork, prior, 1); err != nil {
		return err
	}
	for index, owner := range []*restoreCluster{standby, active} {
		_, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &replication.NamespaceReplicationConfig{ActiveClusterName: owner.name}})
		if err != nil {
			return err
		}
		for _, cell := range []*restoreCluster{active, standby} {
			if err := awaitRestore(ctx, "owner "+owner.name, func(ctx context.Context) error {
				state, err := cell.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
				if err != nil || state.GetFailoverVersion() != []int64{2, 11}[index] {
					return fmt.Errorf("failover: %v", err)
				}
				return nil
			}); err != nil {
				return err
			}
		}
	}
	if err := closeRun(fork); err != nil {
		return err
	}
	winner, err := fullLocalHistory(local, active.workflow, name, fork)
	if err != nil || len(winner.GetEvents()) != 3 || winner.Events[2].Version != 11 {
		return fmt.Errorf("unexpected winner %v: %v", winner, err)
	}
	snapshot, err := read(ctx, source, fork)
	if err != nil {
		return err
	}
	snapshot.ExecutionInfo.TransitionHistory = []*pb.VersionedTransition{{NamespaceFailoverVersion: 11, TransitionCount: 3}}
	for range 2 {
		var delivery error
		if err := awaitRestore(ctx, "delivered after namespace refresh", func(context.Context) error {
			delivery = send(snapshot)
			if status.Code(delivery) == codes.Unavailable && status.Convert(delivery).Message() == "snapshot namespace version not yet observed" {
				return delivery
			}
			return nil
		}); err != nil {
			return err
		}
		if delivery != nil {
			return delivery
		}
		if err := verify(fork, winner, 2); err != nil {
			return err
		}
	}
	if relay.stateReads.Load() != beforeFork+1 {
		return fmt.Errorf("expected one successful read per run: %d", relay.stateReads.Load())
	}
	for _, probe := range afterFailover {
		if err := probe(); err != nil {
			return err
		}
	}
	for _, probe := range []struct {
		kind   string
		seeded bool
	}{
		{"pending", false}, {"pending", true},
		{"workflow", false}, {"workflow", true},
		{"activity", false}, {"activity", true},
	} {
		seeded := probe.seeded
		run, events, finish, err := openSnapshotTask(local, active.workflow, active.workflow, name, ns, probe.kind)
		if err != nil {
			return err
		}
		state, err := read(ctx, source, run)
		if err != nil || !openTaskMatches(state, probe.kind) {
			return fmt.Errorf("expected %s source task for %s: %v", probe.kind, run.RunId, err)
		}
		if seeded {
			if err := deliverOwnerBatch(ctx, target, ns, run, events.Events, nil); err != nil {
				return fmt.Errorf("seed open run through events: %w", err)
			}
			if err := verify(run, events, 1); err != nil {
				return err
			}
		}
		baseline, err := snapshotStorage(ctx, ns, run)
		if err != nil || (!seeded && baseline != "") || (seeded && baseline == "") {
			return fmt.Errorf("open baseline seeded=%t rows=%q: %v", seeded, baseline, err)
		}
		check := func() error {
			reads := relay.stateReads.Load()
			for _, force := range []bool{false, true} {
				_, err := target.ReplicateWorkflowState(ctx, &hs.ReplicateWorkflowStateRequest{NamespaceId: ns, WorkflowState: state, RemoteCluster: active.name, IsForceReplication: force})
				if status.Code(err) != codes.Internal || status.Convert(err).Message() != "Replicate non completed workflow state is not supported." {
					return fmt.Errorf("open snapshot seeded=%t force=%t: %v", seeded, force, err)
				}
				stored, err := read(ctx, target, run)
				current, ownerErr := target.GetMutableState(ctx, &hs.GetMutableStateRequest{NamespaceId: ns, Execution: &common.WorkflowExecution{WorkflowId: run.WorkflowId}})
				if seeded {
					if err != nil || ownerErr != nil || !proto.Equal(current.GetExecution(), run) || stored.GetExecutionInfo().GetWorkflowTaskScheduledEventId() != 2 || stored.NextEventId != 3 {
						return fmt.Errorf("lost pending standby owner: %v %v", err, ownerErr)
					}
				} else if status.Code(err) != codes.NotFound || status.Code(ownerErr) != codes.NotFound {
					return fmt.Errorf("unexpected standby run or owner: %v %v", err, ownerErr)
				}
				rows, err := snapshotStorage(ctx, ns, run)
				if err != nil || rows != baseline || relay.stateReads.Load() != reads {
					return fmt.Errorf("open snapshot changed rows or fetched history: %q -> %q: %v", baseline, rows, err)
				}
				live, err := read(ctx, source, run)
				if err != nil || !proto.Equal(live, state) {
					return fmt.Errorf("source %s state changed: %v", probe.kind, err)
				}
				fmt.Printf("open snapshot seeded=%t force=%t Internal unchanged kind=%s\n", seeded, force, probe.kind)
			}
			return nil
		}
		if err := check(); err != nil {
			return err
		}
		takeover = append(takeover, check)
		if finish != nil {
			takeover = append(takeover, finish)
		}
	}
	if err := stopRestoreServer(standby.peers[0]); err != nil {
		return err
	}
	standby.peers[0], err = standby.launch(ctx, os.Getenv("GO_SERVER"), "history-return", "history")
	if err != nil {
		return err
	}
	if err := awaitRestore(ctx, "Go takeover", func(ctx context.Context) error {
		_, err := read(ctx, target, fork)
		return err
	}); err != nil {
		return err
	}
	if err := verify(fork, winner, 2); err != nil {
		return err
	}
	for _, check := range takeover {
		if err := check(); err != nil {
			return err
		}
	}
	return verify(first, firstHistory, 1)
}

type snapshotRun struct {
	run             *common.WorkflowExecution
	events          *history.History
	state           *pb.WorkflowMutableState
	branches        *versions.VersionHistories
	pendingSignalID string
}

func requestSnapshotCancellation(ctx context.Context, active *restoreCluster, name, ns string, target *common.WorkflowExecution) (*common.WorkflowExecution, error) {
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "snapshot-requester-")
	started, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	sender := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), sender) || len(task.GetTaskToken()) == 0 {
		return nil, fmt.Errorf("requester poll %v: %v", sender, err)
	}
	cancel := &command.Command{
		CommandType: enums.COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION,
		Attributes: &command.Command_RequestCancelExternalWorkflowExecutionCommandAttributes{
			RequestCancelExternalWorkflowExecutionCommandAttributes: &command.RequestCancelExternalWorkflowExecutionCommandAttributes{
				WorkflowId: target.WorkflowId, RunId: target.RunId, Reason: target.RunId,
			},
		},
	}
	if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: name, Identity: req.Identity, TaskToken: task.TaskToken, Commands: []*command.Command{cancel},
	}); err != nil {
		return nil, err
	}
	if err := awaitRestore(ctx, "external cancel acknowledgement", func(call context.Context) error {
		events, err := fullLocalHistory(call, active.workflow, name, sender)
		if err != nil {
			return err
		}
		if len(events.Events) < 6 {
			return fmt.Errorf("waiting for acknowledgement: %v", events)
		}
		init := events.Events[4].GetRequestCancelExternalWorkflowExecutionInitiatedEventAttributes()
		ack := events.Events[5].GetExternalWorkflowExecutionCancelRequestedEventAttributes()
		if init.GetWorkflowTaskCompletedEventId() != 4 || !proto.Equal(init.GetWorkflowExecution(), target) ||
			ack.GetInitiatedEventId() != 5 || !proto.Equal(ack.GetWorkflowExecution(), target) {
			return fmt.Errorf("unexpected external cancellation: %v", events)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	_, err = active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: sender, Reason: "request acknowledged"})
	return sender, err
}

func startSnapshotChild(ctx context.Context, active *restoreCluster, ns string, child *wf.StartWorkflowExecutionRequest) (*common.WorkflowExecution, *common.WorkflowExecution, error) {
	req := smokeStartRequest(child.Namespace)
	req.WorkflowId = shardOnePrefixed(ns, "snapshot-parent-")
	started, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	parent := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	return spawnSnapshotChild(ctx, active, req, parent, child)
}

func spawnSnapshotChild(ctx context.Context, active *restoreCluster, req *wf.StartWorkflowExecutionRequest, parent *common.WorkflowExecution, child *wf.StartWorkflowExecutionRequest) (*common.WorkflowExecution, *common.WorkflowExecution, error) {
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: req.Namespace, TaskQueue: req.TaskQueue, Identity: req.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), parent) || task.GetStartedEventId() != 3 {
		return nil, nil, fmt.Errorf("parent poll %v: %v", parent, err)
	}
	attrs := &command.StartChildWorkflowExecutionCommandAttributes{
		WorkflowId: child.WorkflowId, WorkflowType: child.WorkflowType, TaskQueue: child.TaskQueue,
		Input: child.Input, RetryPolicy: child.RetryPolicy, WorkflowRunTimeout: child.WorkflowRunTimeout, CronSchedule: child.CronSchedule,
		ParentClosePolicy: enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL, WorkflowExecutionTimeout: child.WorkflowExecutionTimeout, WorkflowTaskTimeout: child.WorkflowTaskTimeout,
	}
	spawn := &command.Command{CommandType: enums.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
		Attributes: &command.Command_StartChildWorkflowExecutionCommandAttributes{StartChildWorkflowExecutionCommandAttributes: attrs}}
	if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: req.Namespace, Identity: req.Identity, TaskToken: task.TaskToken, Commands: []*command.Command{spawn},
	}); err != nil {
		return nil, nil, err
	}
	var run *common.WorkflowExecution
	err = awaitRestore(ctx, "child start", func(call context.Context) error {
		events, err := fullLocalHistory(call, active.workflow, req.Namespace, parent)
		if err != nil {
			return err
		}
		if len(events.Events) < 6 {
			return fmt.Errorf("waiting for child start")
		}
		init := events.Events[4].GetStartChildWorkflowExecutionInitiatedEventAttributes()
		started := events.Events[5].GetChildWorkflowExecutionStartedEventAttributes()
		run = started.GetWorkflowExecution()
		if init.GetParentClosePolicy() != enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL || started.GetInitiatedEventId() != 5 || run.GetWorkflowId() != child.WorkflowId || run.GetRunId() == "" {
			return fmt.Errorf("unexpected child start: %v", events)
		}
		return nil
	})
	return parent, run, err
}

func snapshotSuccessor(ctx context.Context, active *restoreCluster, source hs.HistoryServiceClient, name, ns, kind string, size int, beforeFlush func(*common.WorkflowExecution) error, destination *common.WorkflowExecution) ([]*snapshotRun, error) {
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "snapshot-"+kind+"-")
	cronChild := kind == "cron-parent-canceled-tail" || kind == "cron-failed-parent-canceled-tail" || strings.HasPrefix(kind, "child-cron-")
	if strings.HasPrefix(kind, "child-cron-") {
		kind = strings.TrimPrefix(kind, "child-")
		if kind == "cron-timeout" && size == 3 {
			kind = "cron-result-timeout"
		}
	} else if cronChild {
		if kind == "cron-parent-canceled-tail" {
			kind = "cron"
		} else if size == 2 {
			kind = "cron-failure"
		} else {
			kind = "cron-mixed"
		}
	}
	timerCron := strings.HasPrefix(kind, "timer-cron-")
	if timerCron {
		kind = strings.TrimPrefix(kind, "timer-")
	}
	activityCron := kind == "activity-cron-mixed" || kind == "activity-cron-result-timeout"
	if activityCron {
		kind = strings.TrimPrefix(kind, "activity-")
	}
	activityTimeout := kind == "continue-activity-timeout"
	timerTimeout := kind == "continue-timer-timeout"
	timerChain := kind == "continue-timer-chain" || kind == "continue-timer-retry" || timerCron || timerTimeout
	activityChain := kind == "continue-activity-chain" || kind == "continue-activity-retry" || activityCron
	if activityTimeout || timerTimeout {
		kind = "timeout-root"
	} else if kind == "continue-activity-retry" || kind == "continue-timer-retry" {
		kind = "retry"
	}
	startTimer := func(run *common.WorkflowExecution, token []byte, index int, forceTask bool) error {
		delay := time.Duration(30+index) * time.Second
		attrs := &command.StartTimerCommandAttributes{TimerId: run.WorkflowId, StartToFireTimeout: durationpb.New(delay)}
		start := &command.Command{CommandType: enums.COMMAND_TYPE_START_TIMER, Attributes: &command.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: attrs}}
		_, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: token, Commands: []*command.Command{start}, ForceCreateNewWorkflowTask: forceTask})
		return err
	}
	startActivity := func(run *common.WorkflowExecution, token []byte, forceTask bool) error {
		attrs := &command.ScheduleActivityTaskCommandAttributes{
			ActivityId: run.WorkflowId, ActivityType: &common.ActivityType{Name: "pending"}, TaskQueue: req.TaskQueue,
			StartToCloseTimeout: durationpb.New(10 * time.Second), ScheduleToCloseTimeout: durationpb.New(time.Minute),
			RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 2, MaximumAttempts: 3},
		}
		schedule := &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: attrs}}
		if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: token, Identity: req.Identity, Commands: []*command.Command{schedule}, ForceCreateNewWorkflowTask: forceTask}); err != nil {
			return err
		}
		poll, err := active.workflow.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) || poll.ActivityId != run.WorkflowId || poll.HeartbeatDetails != nil {
			return fmt.Errorf("activity chain poll: %v %v", poll, err)
		}
		if _, err := active.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: poll.TaskToken, Identity: req.Identity, Details: activityBeat(run, 1)}); err != nil {
			return err
		}
		return nil
	}
	retryChild := strings.HasSuffix(kind, "retry-parent-canceled")
	childTimeout := strings.HasSuffix(kind, "timeout-retry-parent-canceled")
	unlimitedChild := retryChild && strings.HasPrefix(kind, "continue-unlimited-")
	if retryChild {
		configureSuccessor(req, "retry")
	} else {
		configureSuccessor(req, kind)
	}
	unlimited := strings.HasPrefix(kind, "cron-unlimited-")
	cancelRetry := kind == "cron-unlimited-failure" || kind == "cron-unlimited-timeout"
	cronListed := kind == "cron-listed-failure" || kind == "cron-listed-timeout" || kind == "cron-unlimited-listed"
	cronTypes := cronListed || kind == "cron-other-failure" || kind == "cron-other-timeout"
	combined := unlimited || cronTypes || kind == "cron-policy-success" || kind == "cron-policy-failure" || kind == "cron-policy-timeout"
	cronTimeout := kind == "cron-timeout" || kind == "cron-result-timeout" || kind == "cron-policy-timeout" || kind == "cron-listed-timeout" || kind == "cron-other-timeout" || kind == "cron-unlimited-timeout"
	cron := combined || kind == "cron" || kind == "cron-failure" || kind == "cron-mixed" || cronTimeout
	if combined || kind == "cron-mixed" || cronTimeout {
		configureSuccessor(req, "cron")
	}
	if combined {
		limit := size - 1
		if kind == "cron-policy-success" || cronTypes || cronChild {
			limit = 2
		}
		req.RetryPolicy = &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 2, MaximumAttempts: int32(limit)}
		if unlimited {
			req.RetryPolicy.MaximumAttempts = 0
			req.RetryPolicy.MaximumInterval = durationpb.New(2 * time.Second)
			req.WorkflowExecutionTimeout = durationpb.New(time.Minute)
		}
		if cronTypes {
			types := []string{"cronfailure", "TemporalTimeout:Heartbeat", "TemporalTimeout:TIMEOUT_TYPE_START_TO_CLOSE"}
			if cronListed {
				types = append(types, "CronFailure", "TemporalTimeout:StartToClose")
			}
			req.RetryPolicy.NonRetryableErrorTypes = types
		}
		if strings.HasPrefix(os.Getenv("SNAPSHOT_TOKEN_CASE"), "cron-finite-") {
			req.RetryPolicy.MaximumInterval = durationpb.New(2 * time.Second)
		}
	}
	startedTask := strings.HasPrefix(os.Getenv("SNAPSHOT_TOKEN_CASE"), "started-")
	if cronTimeout {
		req.WorkflowRunTimeout = durationpb.New(2 * time.Second)
		req.WorkflowTaskTimeout = durationpb.New(time.Second)
	}
	listedExpiry := kind == "expire-listed"
	expiry := kind == "expire-retry" || kind == "expire-continue" || listedExpiry
	listed := kind == "listed-timeout" || listedExpiry
	unlisted := kind == "unlisted-timeout"
	cutoff := kind == "cutoff-retry" || kind == "cutoff-continue" || unlisted
	rootTimeout := kind == "timeout-root" || kind == "expire-retry" || kind == "cutoff-retry" || unlisted
	if rootTimeout || childTimeout {
		req.Input = successorInput()
		req.WorkflowRunTimeout = durationpb.New(4 * time.Second)
		req.WorkflowTaskTimeout = durationpb.New(2 * time.Second)
		if size > 1 {
			req.RetryPolicy = &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 2, MaximumAttempts: int32(size)}
		}
	}
	if kind == "retry" || retryChild {
		req.RetryPolicy.MaximumAttempts = int32(size)
		if unlimitedChild || os.Getenv("SNAPSHOT_TOKEN_CASE") == "signal-unlimited" {
			req.RetryPolicy.MaximumAttempts = 0
		}
	}
	if expiry {
		req.WorkflowTaskTimeout = durationpb.New(time.Second)
		if rootTimeout {
			// Expire during the final run with another attempt still available.
			req.WorkflowExecutionTimeout = durationpb.New([]time.Duration{0, 2, 7, 13}[size] * time.Second)
			req.RetryPolicy = &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 2, MaximumAttempts: int32(size + 1)}
		} else {
			req.WorkflowExecutionTimeout = durationpb.New(5 * time.Second)
		}
	}
	types := []string{"TemporalTimeout:Heartbeat", "TemporalTimeout:TIMEOUT_TYPE_START_TO_CLOSE", "Transient"}
	var listedPolicy *common.RetryPolicy
	listedRunTimeout := durationpb.New(2 * time.Second)
	if listed {
		if listedExpiry {
			listedRunTimeout = req.WorkflowExecutionTimeout
		}
		types = append(types, "TemporalTimeout:StartToClose")
		listedPolicy = &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 2, NonRetryableErrorTypes: types}
		req.WorkflowTaskTimeout = durationpb.New(time.Second)
		if size == 1 {
			// The type match takes precedence even when no attempts remain.
			listedPolicy.MaximumAttempts = 1
			req.WorkflowRunTimeout = listedRunTimeout
			req.RetryPolicy = listedPolicy
		}
	}
	var cutoffPolicy *common.RetryPolicy
	if cutoff {
		attempts := size
		if !rootTimeout {
			attempts--
		}
		cutoffPolicy = &common.RetryPolicy{InitialInterval: durationpb.New(4 * time.Second), BackoffCoefficient: 2, MaximumInterval: durationpb.New(10 * time.Second), MaximumAttempts: int32(attempts + 1)}
		if unlisted {
			cutoffPolicy.NonRetryableErrorTypes = types
		}
		req.WorkflowTaskTimeout = durationpb.New(time.Second)
		req.WorkflowExecutionTimeout = durationpb.New([]time.Duration{0, 5, 13, 24}[attempts] * time.Second)
		if rootTimeout {
			req.WorkflowRunTimeout = durationpb.New(2 * time.Second)
			req.RetryPolicy = cutoffPolicy
		}
	}
	if startedTask && (cronTimeout || rootTimeout || childTimeout || (listed && size == 1)) {
		req.WorkflowTaskTimeout = req.WorkflowRunTimeout
	} else if startedTask && expiry {
		req.WorkflowTaskTimeout = req.WorkflowExecutionTimeout
	}
	var parent, root *common.WorkflowExecution
	var err error
	old := &snapshotRun{}
	if kind == "continue-nested-parent-canceled" {
		middle := smokeStartRequest(name)
		middle.WorkflowId = shardOnePrefixed(ns, "snapshot-middle-")
		root, parent, err = startSnapshotChild(ctx, active, ns, middle)
		if err != nil {
			return nil, err
		}
		_, old.run, err = spawnSnapshotChild(ctx, active, middle, parent, req)
		if err != nil {
			return nil, err
		}
	} else if kind == "continue-parent-canceled" || retryChild || cronChild {
		parent, old.run, err = startSnapshotChild(ctx, active, ns, req)
		root = parent
		if err != nil {
			return nil, err
		}
	} else {
		resp, err := active.workflow.StartWorkflowExecution(ctx, req)
		if err != nil {
			return nil, err
		}
		old.run = &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: resp.RunId}
	}
	chain := []*snapshotRun{old}
	for len(chain) < size {
		chain = append(chain, &snapshotRun{run: &common.WorkflowExecution{WorkflowId: req.WorkflowId}})
	}
	reason := &failure.Failure{Message: "backfill retry", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Transient"}}}
	if kind == "continue-failed" {
		reason.Message = "terminal failure after continue-as-new"
		reason.GetApplicationFailureInfo().NonRetryable = true
	}
	exhaust := kind == "continue-timeout-exhausted" || (rootTimeout && size > 1)
	retryTimeout := kind == "continue-timeout-retry" || exhaust || cutoff
	for index, item := range chain {
		cronTimer := cronTimeout && index < size-1 && (index > 0 || kind != "cron-result-timeout")
		cronState := enums.RETRY_STATE_RETRY_POLICY_NOT_SET
		if combined {
			cronState = enums.RETRY_STATE_IN_PROGRESS
			if index+1 == int(req.RetryPolicy.MaximumAttempts) {
				cronState = enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED
			}
			if cronListed && (cronTimeout || index == size-2) {
				cronState = enums.RETRY_STATE_NON_RETRYABLE_FAILURE
			}
		}
		delayed := kind == "continue-delayed-terminated"
		terminate := (kind == "continue-terminated" || delayed) && index == size-1
		external := kind == "continue-external-canceled"
		requested := (parent != nil || external || kind == "continue-requested-canceled") && index == size-1
		var sender *common.WorkflowExecution
		if requested || (terminate && !delayed && !startedTask) {
			if err := awaitRestore(ctx, "source task scheduled", func(call context.Context) error {
				events, err := fullLocalHistory(call, active.workflow, name, item.run)
				if err != nil {
					return err
				}
				if len(events.Events) != 2 || events.Events[1].GetWorkflowTaskScheduledEventAttributes() == nil {
					return fmt.Errorf("waiting for schedule: %v", events)
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		if requested {
			var held *wf.PollWorkflowTaskQueueResponse
			if startedTask {
				held, err = active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
				if err != nil || !proto.Equal(held.GetWorkflowExecution(), item.run) || held.GetStartedEventId() != 3 || len(held.GetTaskToken()) == 0 {
					return nil, fmt.Errorf("%s initial poll %v: %v", kind, item.run, err)
				}
			}
			if parent != nil {
				sender = parent
				if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: parent, Reason: "trigger parent close policy"}); err != nil {
					return nil, err
				}
				if err := awaitRestore(ctx, "parent close cancellation", func(call context.Context) error {
					state, err := source.DescribeMutableState(call, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: item.run})
					if err != nil {
						return err
					}
					if !state.GetDatabaseMutableState().GetExecutionInfo().GetCancelRequested() {
						return fmt.Errorf("waiting for parent close policy")
					}
					return nil
				}); err != nil {
					return nil, err
				}
			} else if external {
				sender, err = requestSnapshotCancellation(ctx, active, name, ns, item.run)
				if err != nil {
					return nil, err
				}
			} else {
				for range 2 {
					_, err := active.workflow.RequestCancelWorkflowExecution(ctx, &wf.RequestCancelWorkflowExecutionRequest{
						Namespace: name, WorkflowExecution: item.run, Identity: req.Identity,
						FirstExecutionRunId: old.run.RunId, RequestId: item.run.RunId, Reason: item.run.RunId,
					})
					if err != nil {
						return nil, err
					}
				}
			}
			if held != nil {
				if beforeFlush != nil {
					if err := beforeFlush(item.run); err != nil {
						return nil, err
					}
				}
				if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: held.TaskToken}); err != nil {
					return nil, err
				}
			}
		}
		if terminate || cronTimer || rootTimeout || (childTimeout && !requested) || (index == size-1 && (kind == "continue-timeout" || expiry || listed)) || (retryTimeout && index > 0 && (exhaust || cutoff || index == 1)) {
			count := 3
			if startedTask || destination != nil || activityTimeout || activityCron || timerChain {
				task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
				if err != nil || !proto.Equal(task.GetWorkflowExecution(), item.run) || len(task.GetTaskToken()) == 0 {
					return nil, fmt.Errorf("%s poll %v: %v", kind, item.run, err)
				}
				count = 5
				if timerChain {
					if err := startTimer(item.run, task.TaskToken, index, false); err != nil {
						return nil, err
					}
					count = 6
				} else if activityTimeout || activityCron {
					if err := startActivity(item.run, task.TaskToken, false); err != nil {
						return nil, err
					}
					count = 6
				} else if destination != nil {
					attrs := &command.SignalExternalWorkflowExecutionCommandAttributes{Namespace: name, Execution: destination, SignalName: item.run.RunId}
					signal := &command.Command{CommandType: enums.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
						Attributes: &command.Command_SignalExternalWorkflowExecutionCommandAttributes{SignalExternalWorkflowExecutionCommandAttributes: attrs}}
					if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: task.TaskToken, Commands: []*command.Command{signal}}); err != nil {
						return nil, err
					}
					count = 6
				}
			}
			if terminate {
				if delayed {
					count = 2
				}
				_, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{
					Namespace: name, WorkflowExecution: item.run, Identity: req.Identity,
					Reason: item.run.RunId, Details: successorInput(),
				})
				if err != nil {
					return nil, err
				}
			}
			err := awaitRestore(ctx, "source run close", func(call context.Context) error {
				events, err := fullLocalHistory(call, active.workflow, name, item.run)
				if err != nil {
					return err
				}
				if len(events.Events) != count || (!delayed && events.Events[1].GetWorkflowTaskScheduledEventAttributes() == nil) {
					return fmt.Errorf("waiting for close: %v", events)
				}
				item.events = events
				return nil
			})
			if err != nil {
				return nil, err
			}
			if destination != nil {
				init := item.events.Events[4].GetSignalExternalWorkflowExecutionInitiatedEventAttributes()
				if init.GetWorkflowTaskCompletedEventId() != 4 || !proto.Equal(init.WorkflowExecution, destination) || init.SignalName != item.run.RunId || item.events.Events[5].GetWorkflowExecutionTimedOutEventAttributes() == nil {
					return nil, fmt.Errorf("invalid pending timeout history: %v", item.events)
				}
			} else if startedTask {
				started := item.events.Events[2].GetWorkflowTaskStartedEventAttributes()
				failed := item.events.Events[3].GetWorkflowTaskFailedEventAttributes()
				if started.GetScheduledEventId() != 2 || failed.GetScheduledEventId() != 2 || failed.GetStartedEventId() != 3 || failed.GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND {
					return nil, fmt.Errorf("unexpected force-close history: %v", item.events)
				}
			}
			if terminate {
				ended := item.events.Events[count-1].GetWorkflowExecutionTerminatedEventAttributes()
				if ended.GetReason() != item.run.RunId || ended.GetIdentity() != req.Identity || !proto.Equal(ended.GetDetails(), successorInput()) {
					return nil, fmt.Errorf("unexpected termination: %v", item.events)
				}
				break
			}
			timeoutEvent := item.events.Events[count-1]
			close := timeoutEvent.GetWorkflowExecutionTimedOutEventAttributes()
			if listed || unlisted {
				policy := item.events.Events[0].GetWorkflowExecutionStartedEventAttributes().GetRetryPolicy()
				if !slices.Equal(policy.GetNonRetryableErrorTypes(), types) {
					return nil, fmt.Errorf("unexpected source retry policy: %v", policy)
				}
			}
			if index < size-1 {
				next := close.GetNewExecutionRunId()
				want := enums.RETRY_STATE_IN_PROGRESS
				if cronTimer {
					want = cronState
				}
				if close.GetRetryState() != want || next == "" || next == item.run.RunId || next == old.run.RunId {
					return nil, fmt.Errorf("unexpected timeout successor link: %v", close)
				}
				chain[index+1].run.RunId = next
				continue
			}
			want := enums.RETRY_STATE_RETRY_POLICY_NOT_SET
			if listed && !expiry {
				want = enums.RETRY_STATE_NON_RETRYABLE_FAILURE
			} else if cutoff {
				want = enums.RETRY_STATE_TIMEOUT
				start := item.events.Events[0].GetWorkflowExecutionStartedEventAttributes()
				deadline := start.GetWorkflowExecutionExpirationTime().AsTime()
				closed := timeoutEvent.GetEventTime().AsTime()
				delay := min(4*time.Second<<(start.GetAttempt()-1), 10*time.Second)
				if !closed.Before(deadline) || !closed.Add(delay).After(deadline) || start.GetAttempt() >= start.GetRetryPolicy().GetMaximumAttempts() {
					return nil, fmt.Errorf("expected early retry cutoff: %v", item.events)
				}
			} else if expiry {
				want = enums.RETRY_STATE_TIMEOUT
				deadline := item.events.Events[0].GetWorkflowExecutionStartedEventAttributes().GetWorkflowExecutionExpirationTime()
				if deadline == nil || timeoutEvent.GetEventTime().AsTime().Before(deadline.AsTime()) {
					return nil, fmt.Errorf("timeout before execution deadline: %v", item.events)
				}
			} else if exhaust {
				want = enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED
			}
			if close.GetRetryState() != want || close.GetNewExecutionRunId() != "" {
				return nil, fmt.Errorf("unexpected timeout tail: %v", item.events)
			}
			break
		}
		var signals []*wf.SignalWorkflowExecutionRequest
		var pending *hs.SignalWorkflowExecutionRequest
		if kind == "continue-signal" || kind == "continue-signal-workflow" || kind == "continue-signal-pending" {
			for _, id := range []string{item.run.WorkflowId, item.run.RunId} {
				if kind == "continue-signal-pending" && len(signals) == 1 {
					var err error
					pending, err = pendingWorkflowSignal(ctx, active, source, name, ns, item.run)
					if err != nil {
						return nil, err
					}
					sender = pending.ExternalWorkflowExecution
					item.pendingSignalID = pending.SignalRequest.RequestId
				}
				if kind == "continue-signal-workflow" && len(signals) == 1 {
					var err error
					sender, err = snapshotWorkflowSignal(ctx, active, source, name, ns, item.run, 2, 1)
					if err != nil {
						return nil, err
					}
				}
				signal := &wf.SignalWorkflowExecutionRequest{
					Namespace: name, WorkflowExecution: item.run, RequestId: id, Identity: req.Identity,
					SignalName: "chain-input", Input: &common.Payloads{Payloads: []*common.Payload{{Data: []byte(item.run.RunId + ":" + id)}}},
				}
				signals = append(signals, signal)
				for range 2 {
					if _, err := active.workflow.SignalWorkflowExecution(ctx, signal); err != nil {
						return nil, err
					}
				}
			}
		}
		task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), item.run) || len(task.GetTaskToken()) == 0 {
			return nil, fmt.Errorf("%s poll %v: %v", kind, item.run, err)
		}
		if activityChain || timerChain {
			if timerChain {
				if err := startTimer(item.run, task.TaskToken, index, true); err != nil {
					return nil, err
				}
			} else if err := startActivity(item.run, task.TaskToken, true); err != nil {
				return nil, err
			}
			task, err = active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
			if err != nil || !proto.Equal(task.GetWorkflowExecution(), item.run) {
				return nil, fmt.Errorf("pending work chain close poll: %v", err)
			}
		}
		var outcome *command.Command
		switch {
		case index == size-1 && (requested || kind == "continue-canceled" || cron):
			outcome = &command.Command{CommandType: enums.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION, Attributes: &command.Command_CancelWorkflowExecutionCommandAttributes{
				CancelWorkflowExecutionCommandAttributes: &command.CancelWorkflowExecutionCommandAttributes{Details: successorInput()},
			}}
		case kind == "cron" || kind == "cron-policy-success" || (kind == "cron-unlimited-success" && index == size-2) || ((kind == "cron-mixed" || kind == "cron-result-timeout") && index == 0) || (index == size-1 && kind != "continue-failed"):
			result := successorInput()
			if cron {
				result.Payloads[0].Data = []byte(fmt.Sprintf("%q", item.run.RunId))
			}
			outcome = &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{Result: result},
			}}
		case cron || kind == "retry" || retryChild || index == size-1:
			if cron {
				details := successorInput()
				details.Payloads[0].Data = []byte(fmt.Sprintf("%q", item.run.RunId))
				reason = &failure.Failure{Message: fmt.Sprintf("cron failure %d", index), FailureInfo: &failure.Failure_ApplicationFailureInfo{
					ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "CronFailure", Details: details},
				}}
				if cronListed && index < size-2 {
					reason.GetApplicationFailureInfo().Type = "Transient"
				}
			}
			outcome = &command.Command{CommandType: enums.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION, Attributes: &command.Command_FailWorkflowExecutionCommandAttributes{
				FailWorkflowExecutionCommandAttributes: &command.FailWorkflowExecutionCommandAttributes{Failure: reason},
			}}
		default:
			outcome = &command.Command{CommandType: enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION, Attributes: &command.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
				ContinueAsNewWorkflowExecutionCommandAttributes: &command.ContinueAsNewWorkflowExecutionCommandAttributes{WorkflowType: req.WorkflowType, TaskQueue: req.TaskQueue, Input: successorInput(), WorkflowTaskTimeout: req.WorkflowTaskTimeout},
			}}
			if delayed && index == size-2 {
				outcome.GetContinueAsNewWorkflowExecutionCommandAttributes().BackoffStartInterval = durationpb.New(30 * time.Second)
			}
			if kind == "continue-timeout" && index == size-2 {
				next := outcome.GetContinueAsNewWorkflowExecutionCommandAttributes()
				next.WorkflowRunTimeout = durationpb.New(2 * time.Second)
				next.WorkflowTaskTimeout = durationpb.New(time.Second)
			}
			if listed && index == size-2 {
				next := outcome.GetContinueAsNewWorkflowExecutionCommandAttributes()
				next.WorkflowRunTimeout = listedRunTimeout
				next.RetryPolicy = listedPolicy
			} else if cutoff {
				next := outcome.GetContinueAsNewWorkflowExecutionCommandAttributes()
				next.WorkflowRunTimeout = durationpb.New(2 * time.Second)
				next.RetryPolicy = cutoffPolicy
			} else if retryTimeout {
				next := outcome.GetContinueAsNewWorkflowExecutionCommandAttributes()
				next.WorkflowRunTimeout = durationpb.New(4 * time.Second)
				next.WorkflowTaskTimeout = durationpb.New(2 * time.Second)
				next.RetryPolicy = &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 2, MaximumAttempts: int32(size - 1)}
			}
			if next := outcome.GetContinueAsNewWorkflowExecutionCommandAttributes(); startedTask && next.WorkflowRunTimeout != nil {
				next.WorkflowTaskTimeout = next.WorkflowRunTimeout
			}
		}
		commands := []*command.Command{outcome}
		if destination != nil {
			attrs := &command.SignalExternalWorkflowExecutionCommandAttributes{Namespace: name, Execution: destination, SignalName: item.run.RunId}
			commands = []*command.Command{{CommandType: enums.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
				Attributes: &command.Command_SignalExternalWorkflowExecutionCommandAttributes{SignalExternalWorkflowExecutionCommandAttributes: attrs}}, outcome}
		}
		if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: task.TaskToken, Commands: commands}); err != nil {
			return nil, err
		}
		if pending != nil {
			_, err := source.RemoveSignalMutableState(ctx, &hs.RemoveSignalMutableStateRequest{
				NamespaceId: ns, WorkflowExecution: item.run, RequestId: item.pendingSignalID,
			})
			if status.Code(err) != codes.NotFound {
				return nil, fmt.Errorf("expected closed transfer cleanup rejection: %v", err)
			}
			if _, err := source.SignalWorkflowExecution(ctx, pending); err != nil {
				return nil, fmt.Errorf("closed transfer duplicate: %w", err)
			}
			fresh := proto.Clone(pending).(*hs.SignalWorkflowExecutionRequest)
			fresh.SignalRequest.RequestId = uuid.NewString()
			if _, err := source.SignalWorkflowExecution(ctx, fresh); status.Code(err) != codes.NotFound {
				return nil, fmt.Errorf("expected new transfer rejection on closed run: %v", err)
			}
			fmt.Printf("closed transfer deduplicated run=%s\n", item.run.RunId)
		}
		item.events, err = fullLocalHistory(ctx, active.workflow, name, item.run)
		count := 5 + len(signals)
		if activityChain || timerChain {
			count = 9
		}
		if destination != nil {
			count++
			if err != nil || len(item.events.GetEvents()) != count {
				return nil, fmt.Errorf("outgoing chain history: %v %v", item.events, err)
			}
			init := item.events.Events[4].GetSignalExternalWorkflowExecutionInitiatedEventAttributes()
			if init.GetWorkflowTaskCompletedEventId() != 4 || !proto.Equal(init.WorkflowExecution, destination) || init.SignalName != item.run.RunId {
				return nil, fmt.Errorf("outgoing chain initiation: %v", init)
			}
		}
		if kind == "continue-signal-workflow" || pending != nil {
			count++
		}
		if requested {
			count = 6
			if startedTask {
				count = 9
			}
		}
		if err != nil || len(item.events.GetEvents()) != count {
			return nil, fmt.Errorf("%s history %v: %v", kind, item.events, err)
		}
		if len(signals) != 0 {
			var schedule int64
			for _, event := range item.events.Events[1 : count-3] {
				if event.GetWorkflowTaskScheduledEventAttributes() != nil && schedule == 0 {
					schedule = event.EventId
					continue
				}
				attrs := event.GetWorkflowExecutionSignaledEventAttributes()
				if sender != nil && len(signals) == 1 {
					if !matchesWorkflowSignal(attrs, sender) || (pending != nil && attrs.RequestId != item.pendingSignalID) {
						return nil, fmt.Errorf("unexpected chain sender %v: %v", sender, attrs)
					}
					sender = nil
					continue
				}
				if len(signals) == 0 || attrs == nil {
					return nil, fmt.Errorf("unexpected signal chain event: %v", event)
				}
				signal := signals[0]
				signals = signals[1:]
				if attrs.ExternalWorkflowExecution != nil || attrs.RequestId != signal.RequestId || attrs.Identity != signal.Identity || attrs.SignalName != signal.SignalName || !proto.Equal(attrs.Input, signal.Input) {
					return nil, fmt.Errorf("unexpected signal for %s: %v", item.run.RunId, attrs)
				}
			}
			started := item.events.Events[count-3].GetWorkflowTaskStartedEventAttributes()
			done := item.events.Events[count-2].GetWorkflowTaskCompletedEventAttributes()
			if schedule == 0 || started.GetScheduledEventId() != schedule || done.GetScheduledEventId() != schedule || done.GetStartedEventId() != int64(count-2) {
				return nil, fmt.Errorf("invalid signal chain task links: %v", item.events)
			}
			fmt.Printf("signal chain run=%d schedule=%d\n", index, schedule)
		}
		if requested {
			requestIndex := 2
			if startedTask {
				requestIndex = 4
				first := item.events.Events[3].GetWorkflowTaskCompletedEventAttributes()
				second := item.events.Events[7].GetWorkflowTaskCompletedEventAttributes()
				if first.GetScheduledEventId() != 2 || first.GetStartedEventId() != 3 || second.GetScheduledEventId() != 6 || second.GetStartedEventId() != 7 {
					return nil, fmt.Errorf("unexpected cancellation task links: %v", item.events)
				}
			}
			cancel := item.events.Events[requestIndex].GetWorkflowExecutionCancelRequestedEventAttributes()
			identity, initiated := req.Identity, int64(0)
			if external {
				identity, initiated = "history-service", 5
			}
			cause := item.run.RunId
			if parent != nil {
				identity, cause = "history-service", ""
				start := item.events.Events[0].GetWorkflowExecutionStartedEventAttributes()
				if !proto.Equal(start.GetParentWorkflowExecution(), parent) || !proto.Equal(start.GetRootWorkflowExecution(), root) || start.GetParentInitiatedEventId() != 5 {
					return nil, fmt.Errorf("unexpected child ancestry: %v", start)
				}
			}
			if cancel.GetCause() != cause || cancel.GetIdentity() != identity || cancel.GetExternalInitiatedEventId() != initiated || !proto.Equal(cancel.GetExternalWorkflowExecution(), sender) {
				return nil, fmt.Errorf("unexpected cancellation request: %v", item.events)
			}
		}
		closeEvent := item.events.Events[count-1]
		if index < size-1 {
			next := chain[index+1]
			next.run.RunId = closeEvent.GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
			completion := int64(4)
			if activityChain || timerChain {
				completion = 8
			}
			if cron && outcome.GetCompleteWorkflowExecutionCommandAttributes() != nil {
				ended := closeEvent.GetWorkflowExecutionCompletedEventAttributes()
				if ended.GetWorkflowTaskCompletedEventId() != completion || !proto.Equal(ended.GetResult(), outcome.GetCompleteWorkflowExecutionCommandAttributes().GetResult()) {
					return nil, fmt.Errorf("invalid cron completion %v", closeEvent)
				}
				next.run.RunId = ended.NewExecutionRunId
			}
			if retryChild || kind == "retry" || (cron && outcome.GetFailWorkflowExecutionCommandAttributes() != nil) {
				ended := closeEvent.GetWorkflowExecutionFailedEventAttributes()
				want := enums.RETRY_STATE_IN_PROGRESS
				if cron {
					want = cronState
				}
				if ended.GetWorkflowTaskCompletedEventId() != completion || ended.GetRetryState() != want || !proto.Equal(ended.GetFailure(), reason) {
					return nil, fmt.Errorf("invalid %s failure: %v", kind, ended)
				}
				next.run.RunId = ended.NewExecutionRunId
			}
			if next.run.RunId == "" || next.run.RunId == item.run.RunId || next.run.RunId == old.run.RunId {
				return nil, fmt.Errorf("invalid %s link", kind)
			}
		} else if requested || kind == "continue-canceled" || cron {
			closed := closeEvent.GetWorkflowExecutionCanceledEventAttributes()
			completion := int64(count - 1)
			if destination != nil {
				completion = 4
			}
			if closed.GetWorkflowTaskCompletedEventId() != completion || !proto.Equal(closed.GetDetails(), successorInput()) {
				return nil, fmt.Errorf("unexpected canceled terminal event %v", closeEvent)
			}
		} else if kind == "continue-failed" {
			closed := closeEvent.GetWorkflowExecutionFailedEventAttributes()
			if !proto.Equal(closed.GetFailure(), reason) || closed.GetNewExecutionRunId() != "" || closed.GetRetryState() == enums.RETRY_STATE_IN_PROGRESS {
				return nil, fmt.Errorf("unexpected failed terminal event %v", closeEvent)
			}
		} else if !proto.Equal(closeEvent.GetWorkflowExecutionCompletedEventAttributes().GetResult(), successorInput()) {
			return nil, fmt.Errorf("invalid %s result", kind)
		}
	}
	if root != nil && !proto.Equal(root, parent) {
		if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: root, Reason: "cleanup nested root"}); err != nil {
			return nil, err
		}
	}
	for index := 1; index < size; index++ {
		item := chain[index]
		start := item.events.Events[0].GetWorkflowExecutionStartedEventAttributes()
		if start.GetContinuedExecutionRunId() != chain[index-1].run.RunId || start.GetFirstExecutionRunId() != old.run.RunId || start.GetOriginalExecutionRunId() != item.run.RunId || !proto.Equal(start.GetInput(), successorInput()) {
			return nil, fmt.Errorf("invalid %s start or result: %v", kind, start)
		}
		fmt.Printf("source %s attempt=%d initiator=%s backoff=%s\n", kind, start.Attempt, start.Initiator, start.GetFirstWorkflowTaskBackoff().AsDuration())
		if retryChild && (start.GetRetryPolicy() == nil || start.RetryPolicy.MaximumAttempts != req.RetryPolicy.MaximumAttempts) {
			return nil, fmt.Errorf("unexpected child retry policy: %v", start.GetRetryPolicy())
		}
		if kind == "retry" || (retryChild && !childTimeout) {
			if start.Attempt != int32(index+1) || start.Initiator != enums.CONTINUE_AS_NEW_INITIATOR_RETRY || !proto.Equal(start.ContinuedFailure, reason) || start.GetFirstWorkflowTaskBackoff().AsDuration() != time.Second<<index {
				return nil, fmt.Errorf("unexpected retry metadata")
			}
		} else if cron {
			previous := chain[index-1].events.Events
			close := previous[len(previous)-1]
			result := close.GetWorkflowExecutionCompletedEventAttributes().GetResult()
			failed := close.GetWorkflowExecutionFailedEventAttributes().GetFailure()
			if close.GetWorkflowExecutionTimedOutEventAttributes() != nil {
				failed = serverfailure.NewTimeoutFailure("workflow timeout", enums.TIMEOUT_TYPE_START_TO_CLOSE)
			}
			if failed != nil {
				result = previous[0].GetWorkflowExecutionStartedEventAttributes().GetLastCompletionResult()
			}
			attempt, initiator := int32(1), enums.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE
			if combined {
				if cronTypes && !slices.Equal(start.GetRetryPolicy().GetNonRetryableErrorTypes(), req.RetryPolicy.NonRetryableErrorTypes) {
					return nil, fmt.Errorf("unexpected source cron non-retryable types")
				}
				if !proto.Equal(start.RetryPolicy, chain[0].events.Events[0].GetWorkflowExecutionStartedEventAttributes().RetryPolicy) {
					return nil, fmt.Errorf("cron retry policy not inherited")
				}
				if unlimited && (start.RetryPolicy == nil || start.RetryPolicy.MaximumAttempts != 0) {
					return nil, fmt.Errorf("missing unlimited cron policy")
				}
				if cancelRetry || ((index < size-1 || (cronChild && size == 2)) && kind != "cron-policy-success" && kind != "cron-listed-timeout") {
					attempt, initiator = int32(index+1), enums.CONTINUE_AS_NEW_INITIATOR_RETRY
					delay := time.Second << (index - 1)
					if cap := req.RetryPolicy.GetMaximumInterval().AsDuration(); cap > 0 {
						delay = min(delay, cap)
					}
					if start.GetFirstWorkflowTaskBackoff().AsDuration() != delay {
						return nil, fmt.Errorf("unexpected cron retry backoff")
					}
				}
			}
			if start.Attempt != attempt || start.Initiator != initiator || start.CronSchedule != req.CronSchedule ||
				start.GetFirstWorkflowTaskBackoff().AsDuration() <= 0 || !proto.Equal(start.ContinuedFailure, failed) || !proto.Equal(start.LastCompletionResult, result) {
				return nil, fmt.Errorf("invalid cron successor %v", start)
			}
		} else if rootTimeout || childTimeout || (retryTimeout && index >= 2) {
			attempt, limit := index, size-1
			if rootTimeout || childTimeout {
				attempt, limit = index+1, size
				if unlimitedChild {
					limit = 0
				}
				if expiry {
					limit++
				}
			}
			backoff := time.Second << (attempt - 2)
			if cutoff {
				backoff *= 4
				limit++
			}
			if start.Attempt != int32(attempt) || start.Initiator != enums.CONTINUE_AS_NEW_INITIATOR_RETRY ||
				start.ContinuedFailure.GetTimeoutFailureInfo().GetTimeoutType() != enums.TIMEOUT_TYPE_START_TO_CLOSE ||
				start.GetFirstWorkflowTaskBackoff().AsDuration() != backoff || start.GetRetryPolicy().GetMaximumAttempts() != int32(limit) {
				return nil, fmt.Errorf("unexpected timeout retry metadata: %v", start)
			}
		} else if start.Attempt != 1 || start.Initiator != enums.CONTINUE_AS_NEW_INITIATOR_WORKFLOW {
			return nil, fmt.Errorf("unexpected continue-as-new metadata")
		}
	}
	return chain, nil
}

func closedTimerSnapshot(ctx context.Context, active *restoreCluster, name, ns, mode string) (*common.WorkflowExecution, *history.History, error) {
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "timer-snapshot-")
	started, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) {
		return nil, nil, fmt.Errorf("timer sender poll: %v", err)
	}
	terminated := mode == "timer-terminated"
	mixed := strings.HasPrefix(mode, "timer-mixed-")
	var commands []*command.Command
	start := func(id string, delay time.Duration) {
		attrs := &command.StartTimerCommandAttributes{TimerId: id, StartToFireTimeout: durationpb.New(delay)}
		commands = append(commands, &command.Command{CommandType: enums.COMMAND_TYPE_START_TIMER, Attributes: &command.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: attrs}})
	}
	start("later", time.Minute)
	start("earlier", 30*time.Second)
	complete := &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}
	if mixed {
		delay := 15 * time.Second
		if mode == "timer-mixed-later" {
			delay = 45 * time.Second
		}
		start("canceled", delay)
		start("fired", time.Second)
	} else if !terminated {
		commands = append(commands, complete)
	}
	if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: task.TaskToken, Commands: commands}); err != nil {
		return nil, nil, err
	}
	if mixed {
		next, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(next.GetWorkflowExecution(), run) {
			return nil, nil, fmt.Errorf("timer fire poll: %v", err)
		}
		cancel := &command.Command{CommandType: enums.COMMAND_TYPE_CANCEL_TIMER, Attributes: &command.Command_CancelTimerCommandAttributes{CancelTimerCommandAttributes: &command.CancelTimerCommandAttributes{TimerId: "canceled"}}}
		if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: next.TaskToken, Commands: []*command.Command{cancel, complete}}); err != nil {
			return nil, nil, err
		}
		events, err := fullLocalHistory(ctx, active.workflow, name, run)
		if err != nil || len(events.GetEvents()) != 14 {
			return nil, nil, fmt.Errorf("mixed timer history: %v %v", events, err)
		}
		fired := events.Events[8].GetTimerFiredEventAttributes()
		canceled := events.Events[12].GetTimerCanceledEventAttributes()
		if fired.GetTimerId() != "fired" || fired.StartedEventId != 8 || canceled.GetTimerId() != "canceled" || canceled.StartedEventId != 7 || canceled.WorkflowTaskCompletedEventId != 12 || events.Events[13].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 12 {
			return nil, nil, fmt.Errorf("mixed timer links: %v", events)
		}
		return run, events, nil
	}
	if terminated {
		if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Identity: req.Identity}); err != nil {
			return nil, nil, err
		}
	}
	events, err := fullLocalHistory(ctx, active.workflow, name, run)
	if err != nil || len(events.GetEvents()) != 7 || (terminated && events.Events[6].GetWorkflowExecutionTerminatedEventAttributes() == nil) || (!terminated && events.Events[6].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 4) {
		return nil, nil, fmt.Errorf("unexpected timer history: %v %v", events, err)
	}
	return run, events, nil
}

func activityBeat(run *common.WorkflowExecution, attempt int32) *common.Payloads {
	return &common.Payloads{Payloads: []*common.Payload{{Data: []byte(fmt.Sprintf("%s:%d", run.RunId, attempt))}}}
}

func closedActivitySnapshot(ctx context.Context, active *restoreCluster, name, ns string, attempts int32, backoff bool, count int, cancelActivity, withTimers bool) (*common.WorkflowExecution, *history.History, error) {
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "activity-snapshot-")
	started, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) {
		return nil, nil, fmt.Errorf("activity sender poll: %v", err)
	}
	attrs := &command.ScheduleActivityTaskCommandAttributes{
		ActivityId: run.RunId, ActivityType: &common.ActivityType{Name: "pending"}, TaskQueue: req.TaskQueue,
		StartToCloseTimeout: durationpb.New(10 * time.Second), ScheduleToCloseTimeout: durationpb.New(time.Minute),
		RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 2, MaximumAttempts: 3},
	}
	commands := []*command.Command{
		{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: attrs}},
		{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}},
	}
	if attempts > 0 {
		commands = commands[:1]
	}
	if backoff {
		attrs.RetryPolicy.InitialInterval = durationpb.New(15 * time.Second)
	}
	if count == 3 {
		for _, suffix := range []string{"-running", "-queued"} {
			extra := proto.Clone(commands[0]).(*command.Command)
			schedule := extra.GetScheduleActivityTaskCommandAttributes()
			schedule.ActivityId += suffix
			schedule.TaskQueue.Name += suffix
			commands = append(commands, extra)
		}
	}
	closeIndex := 4 + count
	if withTimers {
		timer := func(id string, delay time.Duration) *command.Command {
			attrs := &command.StartTimerCommandAttributes{TimerId: id, StartToFireTimeout: durationpb.New(delay)}
			return &command.Command{CommandType: enums.COMMAND_TYPE_START_TIMER, Attributes: &command.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: attrs}}
		}
		commands = slices.Insert(commands, min(count, 2), timer(run.RunId, time.Minute))
		commands = slices.Insert(commands, count+1, timer("earlier", 30*time.Second))
		closeIndex += 2
	}
	if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity, Commands: commands, ForceCreateNewWorkflowTask: cancelActivity}); err != nil {
		return nil, nil, err
	}
	for attempt := int32(1); attempt <= attempts; attempt++ {
		poll, err := active.workflow.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) || poll.Attempt != attempt || (attempt > 1 && !proto.Equal(poll.HeartbeatDetails, activityBeat(run, attempt-1))) {
			return nil, nil, fmt.Errorf("activity poll %d: %v %v", attempt, poll, err)
		}
		if _, err := active.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: poll.TaskToken, Identity: req.Identity, Details: activityBeat(run, attempt)}); err != nil {
			return nil, nil, err
		}
		if attempt < attempts || backoff {
			reason := &failure.Failure{Message: run.RunId, FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Transient"}}}
			if _, err := active.workflow.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: poll.TaskToken, Identity: req.Identity, Failure: reason}); err != nil {
				return nil, nil, err
			}
		}
	}
	if count == 3 {
		queue := commands[1].GetScheduleActivityTaskCommandAttributes().TaskQueue
		poll, err := active.workflow.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: queue, Identity: req.Identity})
		if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) || poll.ActivityId != run.RunId+"-running" {
			return nil, nil, fmt.Errorf("mixed activity poll: %v %v", poll, err)
		}
		if _, err := active.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: poll.TaskToken, Identity: req.Identity, Details: activityBeat(run, 6)}); err != nil {
			return nil, nil, err
		}
	}
	if cancelActivity {
		next, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(next.GetWorkflowExecution(), run) {
			return nil, nil, fmt.Errorf("cancel activity workflow poll: %v", err)
		}
		finish := []*command.Command{
			{CommandType: enums.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK, Attributes: &command.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &command.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: 5}}},
			{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}},
		}
		if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: next.TaskToken, Identity: req.Identity, Commands: finish}); err != nil {
			return nil, nil, err
		}
		events, err := fullLocalHistory(ctx, active.workflow, name, run)
		if err != nil || len(events.GetEvents()) != 10 || events.Events[4].GetActivityTaskScheduledEventAttributes().GetActivityId() != run.RunId ||
			events.Events[8].GetActivityTaskCancelRequestedEventAttributes().GetScheduledEventId() != 5 || events.Events[8].GetActivityTaskCancelRequestedEventAttributes().GetWorkflowTaskCompletedEventId() != 8 || events.Events[9].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 8 {
			return nil, nil, fmt.Errorf("unexpected activity cancellation history: %v %v", events, err)
		}
		return run, events, nil
	} else if attempts > 0 {
		if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, Identity: req.Identity}); err != nil {
			return nil, nil, err
		}
	}
	events, err := fullLocalHistory(ctx, active.workflow, name, run)
	if err != nil || len(events.GetEvents()) != closeIndex+1 || events.Events[4].GetActivityTaskScheduledEventAttributes().GetActivityId() != run.RunId ||
		(attempts == 0 && events.Events[closeIndex].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 4) || (attempts > 0 && events.Events[closeIndex].GetWorkflowExecutionTerminatedEventAttributes() == nil) {
		return nil, nil, fmt.Errorf("unexpected closed activity history: %v %v", events, err)
	}
	return run, events, nil
}

func pendingWorkflowSignal(ctx context.Context, active *restoreCluster, source hs.HistoryServiceClient, name, ns string, target *common.WorkflowExecution) (*hs.SignalWorkflowExecutionRequest, error) {
	req := smokeStartRequest(name)
	started, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	payload := &common.Payload{Data: []byte(started.RunId)}
	transfer := &hs.SignalWorkflowExecutionRequest{
		NamespaceId:               ns,
		ExternalWorkflowExecution: &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId},
		SignalRequest: &wf.SignalWorkflowExecutionRequest{
			Namespace: name, WorkflowExecution: target, Identity: "history-service", SignalName: "workflow-input", RequestId: uuid.NewString(),
			Input:  &common.Payloads{Payloads: []*common.Payload{payload}},
			Header: &common.Header{Fields: map[string]*common.Payload{"origin": payload}},
		},
	}
	for range 2 {
		if _, err := source.SignalWorkflowExecution(ctx, transfer); err != nil {
			return nil, err
		}
	}
	return transfer, nil
}

func matchesWorkflowSignal(signal *history.WorkflowExecutionSignaledEventAttributes, sender *common.WorkflowExecution) bool {
	payload := &common.Payload{Data: []byte(sender.RunId)}
	return signal.GetIdentity() == "history-service" && signal.RequestId != "" && signal.SignalName == "workflow-input" &&
		proto.Equal(signal.ExternalWorkflowExecution, sender) && proto.Equal(signal.Input, &common.Payloads{Payloads: []*common.Payload{payload}}) &&
		proto.Equal(signal.Header, &common.Header{Fields: map[string]*common.Payload{"origin": payload}})
}

func outgoingSignalProbe(ctx context.Context, active *restoreCluster, source hs.HistoryServiceClient, name, ns string, target *common.WorkflowExecution) (*common.WorkflowExecution, *pb.WorkflowMutableState, *history.History, error) {
	db := &workerCluster{restoreCluster: active}
	if mode := os.Getenv("SNAPSHOT_TOKEN_CASE"); mode == "signal-mixed" || mode == "signal-failed" {
		return mixedOutgoingProbe(ctx, active, source, name, ns, target, db)
	}
	closed, err := issueSnapshotSignal(ctx, active, name, ns, target, true)
	if err != nil {
		return nil, nil, nil, err
	}
	acked, err := snapshotWorkflowSignal(ctx, active, source, name, ns, target, 1, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	delivered, err := fullLocalHistory(ctx, active.workflow, name, target)
	if err != nil || len(delivered.GetEvents()) != 3 {
		return nil, nil, nil, fmt.Errorf("expected one workflow signal: %v %v", delivered, err)
	}
	signal := delivered.Events[2].GetWorkflowExecutionSignaledEventAttributes()
	for _, run := range []*common.WorkflowExecution{acked, closed} {
		runID := uuid.MustParse(run.RunId)
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM signal_inserts WHERE run_id=decode('%x','hex') AND initiated_id=5`, runID[:]))
		if err != nil {
			return nil, nil, nil, err
		}
		data, err := hex.DecodeString(row)
		var initial pb.SignalInfo
		if err != nil || proto.Unmarshal(data, &initial) != nil || initial.InitiatedEventId != 5 || initial.InitiatedEventBatchId != 4 || uuid.Validate(initial.RequestId) != nil || initial.RequestId == uuid.Nil.String() {
			return nil, nil, nil, fmt.Errorf("invalid durable signal info: %v %v", &initial, err)
		}
		resp, err := source.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: run})
		state := resp.GetDatabaseMutableState()
		if err != nil || state.GetExecutionInfo().GetSignalExternalCount() != 1 {
			return nil, nil, nil, fmt.Errorf("outgoing signal count: %d %v", state.GetExecutionInfo().GetSignalExternalCount(), err)
		}
		events, err := fullLocalHistory(ctx, active.workflow, name, run)
		if err != nil || len(events.GetEvents()) < 6 {
			return nil, nil, nil, fmt.Errorf("missing sender history: %v", err)
		}
		init := events.Events[4].GetSignalExternalWorkflowExecutionInitiatedEventAttributes()
		if init.GetWorkflowTaskCompletedEventId() != 4 || !proto.Equal(init.WorkflowExecution, target) || events.Events[4].Version != initial.Version {
			return nil, nil, nil, fmt.Errorf("invalid outgoing initiation: %v", init)
		}
		if run == acked {
			if len(state.SignalInfos) != 0 || !matchesWorkflowSignal(signal, run) || signal.RequestId != initial.RequestId {
				return nil, nil, nil, fmt.Errorf("ack mismatch: %v %v", signal, state.SignalInfos)
			}
			fmt.Println("sender ack 6 removed SignalInfo 5; delivered UUID matches committed initiation")
			continue
		}
		closeID := 6
		if strings.HasPrefix(os.Getenv("SNAPSHOT_TOKEN_CASE"), "signal-work-") {
			closeID = 8
		}
		if len(events.Events) != closeID || events.Events[closeID-1].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 4 || len(state.SignalInfos) != 1 || !proto.Equal(state.SignalInfos[5], &initial) || initial.RequestId == signal.RequestId {
			return nil, nil, nil, fmt.Errorf("closed sender history or pending map: %v %v", events, state.SignalInfos)
		}
		fmt.Printf("sender close %d retained SignalInfo 5 without a second delivery\n", closeID)
		return run, state, events, nil
	}
	return nil, nil, nil, fmt.Errorf("missing closed sender")
}

func mixedOutgoingProbe(ctx context.Context, active *restoreCluster, source hs.HistoryServiceClient, name, ns string, target *common.WorkflowExecution, db *workerCluster) (*common.WorkflowExecution, *pb.WorkflowMutableState, *history.History, error) {
	sender, err := snapshotWorkflowSignal(ctx, active, source, name, ns, target, 1, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	events, err := fullLocalHistory(ctx, active.workflow, name, sender)
	if err != nil {
		return nil, nil, nil, err
	}
	queue := events.Events[0].GetWorkflowExecutionStartedEventAttributes().TaskQueue
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: queue, Identity: "mixed-outgoing"})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), sender) {
		return nil, nil, nil, fmt.Errorf("mixed sender second poll: %v", err)
	}
	batch, total := int64(9), int64(3)
	ids := []int64{5, 10, 11}
	var missing *common.WorkflowExecution
	if os.Getenv("SNAPSHOT_TOKEN_CASE") == "signal-failed" {
		missing = &common.WorkflowExecution{WorkflowId: shardOnePrefixed(ns, "missing-"), RunId: uuid.NewString()}
		attrs := &command.SignalExternalWorkflowExecutionCommandAttributes{Namespace: name, Execution: missing, SignalName: "missing-target"}
		failureCommand := &command.Command{CommandType: enums.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
			Attributes: &command.Command_SignalExternalWorkflowExecutionCommandAttributes{SignalExternalWorkflowExecutionCommandAttributes: attrs}}
		if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: name, TaskToken: task.TaskToken, Identity: "mixed-outgoing", Commands: []*command.Command{failureCommand},
		}); err != nil {
			return nil, nil, nil, err
		}
		task, err = active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: queue, Identity: "mixed-outgoing"})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), sender) || task.GetStartedEventId() != 13 {
			return nil, nil, nil, fmt.Errorf("mixed sender third poll: %v %v", task.GetHistory(), err)
		}
		batch, total = 14, 4
		ids = []int64{5, 10, 15, 16}
	}
	var commands []*command.Command
	for _, label := range []string{"pending-first", "pending-second"} {
		attrs := &command.SignalExternalWorkflowExecutionCommandAttributes{Namespace: name, Execution: target, SignalName: label}
		commands = append(commands, &command.Command{CommandType: enums.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
			Attributes: &command.Command_SignalExternalWorkflowExecutionCommandAttributes{SignalExternalWorkflowExecutionCommandAttributes: attrs}})
	}
	commands = append(commands, &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}})
	if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: name, TaskToken: task.TaskToken, Identity: "mixed-outgoing", Commands: commands,
	}); err != nil {
		return nil, nil, nil, err
	}
	events, err = fullLocalHistory(ctx, active.workflow, name, sender)
	if err != nil || int64(len(events.GetEvents())) != batch+3 || events.Events[batch+2].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != batch {
		return nil, nil, nil, fmt.Errorf("mixed sender close: %v %v", events, err)
	}
	resp, err := source.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: sender})
	state := resp.GetDatabaseMutableState()
	if err != nil || state.GetExecutionInfo().GetSignalExternalCount() != total || len(state.SignalInfos) != 2 || state.SignalInfos[5] != nil {
		return nil, nil, nil, fmt.Errorf("mixed sender state: %v %v", state.GetSignalInfos(), err)
	}
	delivered, err := fullLocalHistory(ctx, active.workflow, name, target)
	if err != nil || len(delivered.GetEvents()) != 3 {
		return nil, nil, nil, fmt.Errorf("mixed destination history: %v %v", delivered, err)
	}
	signal := delivered.Events[2].GetWorkflowExecutionSignaledEventAttributes()
	runID := uuid.MustParse(sender.RunId)
	seen := map[uuid.UUID]bool{}
	for _, id := range ids {
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(data,'hex') FROM signal_inserts WHERE run_id=decode('%x','hex') AND initiated_id=%d`, runID[:], id))
		if err != nil {
			return nil, nil, nil, err
		}
		data, err := hex.DecodeString(row)
		var initial pb.SignalInfo
		if err != nil || proto.Unmarshal(data, &initial) != nil || initial.InitiatedEventId != id {
			return nil, nil, nil, fmt.Errorf("missing original signal %d", id)
		}
		requestID, err := uuid.Parse(initial.RequestId)
		init := events.Events[id-1].GetSignalExternalWorkflowExecutionInitiatedEventAttributes()
		destination := target
		if missing != nil && id == 10 {
			destination = missing
			failed := events.Events[10].GetSignalExternalWorkflowExecutionFailedEventAttributes()
			if failed.GetInitiatedEventId() != 10 || failed.GetWorkflowTaskCompletedEventId() != 0 || initial.InitiatedEventBatchId != 9 || state.SignalInfos[id] != nil ||
				failed.GetCause() != enums.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND ||
				failed.NamespaceId != ns || failed.Namespace != name || !proto.Equal(failed.WorkflowExecution, missing) {
				return nil, nil, nil, fmt.Errorf("unexpected failed signal: %v", failed)
			}
		}
		if err != nil || requestID == uuid.Nil || seen[requestID] || !proto.Equal(init.GetWorkflowExecution(), destination) || init.GetWorkflowTaskCompletedEventId() != initial.InitiatedEventBatchId {
			return nil, nil, nil, fmt.Errorf("invalid original signal %d", id)
		}
		seen[requestID] = true
		if id == 5 {
			if !matchesWorkflowSignal(signal, sender) || signal.RequestId != initial.RequestId || initial.InitiatedEventBatchId != 4 {
				return nil, nil, nil, fmt.Errorf("acknowledged UUID mismatch")
			}
		} else if id > batch && (initial.InitiatedEventBatchId != batch || !proto.Equal(state.SignalInfos[id], &initial)) {
			return nil, nil, nil, fmt.Errorf("pending UUID mismatch at %d", id)
		}
	}
	fmt.Printf("verified %d distinct IDs, ack 6, failure=%t, pending %d and %d\n", len(seen), missing != nil, batch+1, batch+2)
	return sender, state, events, nil
}

func issueSnapshotSignal(ctx context.Context, active *restoreCluster, name, ns string, target *common.WorkflowExecution, closeSender bool) (*common.WorkflowExecution, error) {
	req := smokeStartRequest(name)
	if mode := os.Getenv("SNAPSHOT_TOKEN_CASE"); closeSender || mode == "signal-mixed" || mode == "signal-failed" || strings.HasPrefix(mode, "signal-work-") {
		req.WorkflowId = shardOnePrefixed(ns, "outgoing-")
	}
	started, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	sender := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), sender) {
		return nil, fmt.Errorf("poll signal sender: %v", err)
	}
	payload := &common.Payload{Data: []byte(sender.RunId)}
	attrs := &command.SignalExternalWorkflowExecutionCommandAttributes{
		Namespace: name, Execution: target, SignalName: "workflow-input",
		Input:  &common.Payloads{Payloads: []*common.Payload{payload}},
		Header: &common.Header{Fields: map[string]*common.Payload{"origin": payload}},
	}
	commands := []*command.Command{{CommandType: enums.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
		Attributes: &command.Command_SignalExternalWorkflowExecutionCommandAttributes{SignalExternalWorkflowExecutionCommandAttributes: attrs}}}
	if closeSender {
		if mode := os.Getenv("SNAPSHOT_TOKEN_CASE"); strings.HasPrefix(mode, "signal-work-") {
			activity := &command.ScheduleActivityTaskCommandAttributes{
				ActivityId: sender.RunId, ActivityType: &common.ActivityType{Name: "pending"}, TaskQueue: req.TaskQueue,
				StartToCloseTimeout: durationpb.New(10 * time.Second), ScheduleToCloseTimeout: durationpb.New(time.Minute),
				RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 2, MaximumAttempts: 3},
			}
			timer := &command.StartTimerCommandAttributes{TimerId: sender.RunId, StartToFireTimeout: durationpb.New(time.Minute)}
			commands = append(commands,
				&command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: activity}},
				&command.Command{CommandType: enums.COMMAND_TYPE_START_TIMER, Attributes: &command.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: timer}})
			if mode == "signal-work-timer" {
				commands[1], commands[2] = commands[2], commands[1]
			}
		}
		commands = append(commands, &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}})
	}
	_, err = active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity, Commands: commands,
	})
	return sender, err
}

func snapshotWorkflowSignal(ctx context.Context, active *restoreCluster, source hs.HistoryServiceClient, name, ns string, target *common.WorkflowExecution, count int64, clients int) (*common.WorkflowExecution, error) {
	sender, err := issueSnapshotSignal(ctx, active, name, ns, target, false)
	if err != nil {
		return nil, err
	}
	err = awaitRestoreFor(ctx, 15*time.Second, "workflow signal acknowledged and cleaned up", func(ctx context.Context) error {
		events, err := fullLocalHistory(ctx, active.workflow, name, sender)
		if err != nil || len(events.GetEvents()) != 7 {
			return fmt.Errorf("sender history: %v", err)
		}
		ack := events.Events[5].GetExternalWorkflowExecutionSignaledEventAttributes()
		if ack.GetInitiatedEventId() != 5 || !proto.Equal(ack.GetWorkflowExecution(), target) {
			return fmt.Errorf("unexpected workflow signal ack: %v", ack)
		}
		resp, err := source.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: ns, Execution: target})
		state := resp.GetDatabaseMutableState()
		if err != nil || state.GetExecutionInfo().GetSignalCount() != count || len(state.GetSignalRequestedIds()) != clients {
			return fmt.Errorf("pending signal cleanup: %v %v", state.GetSignalRequestedIds(), err)
		}
		return nil
	})
	return sender, err
}

func closedSnapshotRoot(ctx context.Context, active *restoreCluster, name, ns string, tasks int, failed, signaled bool, source hs.HistoryServiceClient) (*common.WorkflowExecution, *history.History, error) {
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(ns, "closed-snapshot-")
	started, err := active.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	result := &common.Payloads{Payloads: []*common.Payload{{Metadata: map[string][]byte{"encoding": []byte("binary/plain")}, Data: []byte(run.RunId)}}}
	outcome := &command.Command{
		CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{Result: result},
		},
	}
	reason := &failure.Failure{Message: "snapshot failure " + run.RunId, FailureInfo: &failure.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Backfill", NonRetryable: true, Details: result},
	}}
	if failed {
		outcome = &command.Command{CommandType: enums.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION, Attributes: &command.Command_FailWorkflowExecutionCommandAttributes{
			FailWorkflowExecutionCommandAttributes: &command.FailWorkflowExecutionCommandAttributes{Failure: reason},
		}}
	}
	var signals []*wf.SignalWorkflowExecutionRequest
	multiple := signaled && tasks == 3
	mixed := signaled && tasks == 4
	var senders []*common.WorkflowExecution
	workflowSignal := func() error {
		sender, err := snapshotWorkflowSignal(ctx, active, source, name, ns, run, int64(len(signals)+len(senders)+1), len(signals))
		if err == nil {
			senders = append(senders, sender)
		}
		return err
	}
	sendSignal := func() error {
		if len(signals) > 0 {
			if _, err := active.workflow.SignalWorkflowExecution(ctx, signals[0]); err != nil {
				return err
			}
		}
		signal := &wf.SignalWorkflowExecutionRequest{
			Namespace: name, WorkflowExecution: run, SignalName: "snapshot-input", Input: result,
			Identity: req.Identity, RequestId: run.RunId, Header: &common.Header{Fields: map[string]*common.Payload{"trace": result.Payloads[0]}},
		}
		if multiple || mixed {
			signal.RequestId = fmt.Sprintf("%s-%02d", run.RunId, 99-len(signals))
			signal.Input = successorInput()
			signal.Input.Payloads[0].Data = []byte(fmt.Sprintf("%q", signal.RequestId))
		}
		signals = append(signals, signal)
		for range 2 {
			if _, err := active.workflow.SignalWorkflowExecution(ctx, signal); err != nil {
				return err
			}
		}
		return nil
	}
	deliver := func() error {
		if multiple {
			if err := sendSignal(); err != nil {
				return err
			}
		}
		return sendSignal()
	}
	if mixed {
		if err := workflowSignal(); err != nil {
			return nil, nil, err
		}
	}
	for index := range tasks {
		if signaled && (tasks == 1 || multiple) {
			if err := deliver(); err != nil {
				return nil, nil, err
			}
		}
		task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || len(task.GetTaskToken()) == 0 {
			return nil, nil, fmt.Errorf("poll root %s task %d: %v", run.RunId, index, err)
		}
		reply := &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: req.Identity, TaskToken: task.TaskToken}
		if index+1 == tasks {
			reply.Commands = []*command.Command{outcome}
		} else if mixed && index == 2 {
			if err := workflowSignal(); err != nil {
				return nil, nil, err
			}
		} else if signaled {
			if err := deliver(); err != nil {
				return nil, nil, err
			}
		} else {
			reply.ForceCreateNewWorkflowTask = true
		}
		if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, reply); err != nil {
			return nil, nil, err
		}
	}
	events, err := fullLocalHistory(ctx, active.workflow, name, run)
	count := 2 + 3*tasks + len(signals) + len(senders)
	if err != nil || len(events.GetEvents()) != count {
		return nil, nil, fmt.Errorf("root history length %d: %v", len(events.GetEvents()), err)
	}
	if signaled {
		positions := []int{2 * tasks}
		if multiple {
			positions = []int{2, 3, 6, 7, 9, 10, 13, 14, 16, 17}
		} else if mixed {
			positions = []int{5, 9}
			for index, position := range []int{2, 13} {
				signal := events.Events[position].GetWorkflowExecutionSignaledEventAttributes()
				if !matchesWorkflowSignal(signal, senders[index]) {
					return nil, nil, fmt.Errorf("incorrect workflow signal %d: %v", index, signal)
				}
			}
		}
		if len(positions) != len(signals) {
			return nil, nil, fmt.Errorf("expected %d signals, sent %d", len(positions), len(signals))
		}
		for index, signal := range signals {
			attrs := events.Events[positions[index]].GetWorkflowExecutionSignaledEventAttributes()
			if attrs.GetSignalName() != signal.SignalName || attrs.RequestId != signal.RequestId || attrs.Identity != signal.Identity ||
				!proto.Equal(attrs.Input, signal.Input) || !proto.Equal(attrs.Header, signal.Header) || attrs.ExternalWorkflowExecution != nil {
				return nil, nil, fmt.Errorf("incorrect signal %d history: %v", index, events)
			}
		}
	}
	last := events.Events[len(events.Events)-1]
	if failed && !proto.Equal(last.GetWorkflowExecutionFailedEventAttributes().GetFailure(), reason) || !failed && !proto.Equal(last.GetWorkflowExecutionCompletedEventAttributes().GetResult(), result) {
		return nil, nil, fmt.Errorf("unexpected outcome %v", last)
	}
	fmt.Printf("closed root %s status=%s tasks=%d events=%d\n", run.RunId, last.EventType, tasks, len(events.Events))
	return run, events, nil
}

func snapshotQuery(ctx context.Context, ns string, run *common.WorkflowExecution) func(string) (string, error) {
	return func(sql string) (string, error) {
		cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", "global_standby", "-v", "ns="+ns, "-v", "wf="+run.WorkflowId, "-v", "run="+run.RunId)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(sql)
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
}

func snapshotStorage(ctx context.Context, ns string, run *common.WorkflowExecution) (string, error) {
	return snapshotQuery(ctx, ns, run)(`
SELECT 'execution', xmin, ctid FROM executions WHERE namespace_id=decode(replace(:'ns','-',''),'hex') AND workflow_id=:'wf'
UNION ALL SELECT 'owner', xmin, ctid FROM current_executions WHERE namespace_id=decode(replace(:'ns','-',''),'hex') AND workflow_id=:'wf'
UNION ALL SELECT 'tree', xmin, ctid FROM history_tree WHERE tree_id=decode(replace(:'run','-',''),'hex')
UNION ALL SELECT 'node', xmin, ctid FROM history_node WHERE tree_id=decode(replace(:'run','-',''),'hex') ORDER BY 1,3;`)
}

func snapshotRows(ctx context.Context, ns string, run *common.WorkflowExecution, histories *versions.VersionHistories, winner, prior *history.History, current bool) error {
	query := snapshotQuery(ctx, ns, run)
	rows, err := query(`SELECT (SELECT count(*) FROM executions WHERE namespace_id=decode(replace(:'ns','-',''),'hex') AND workflow_id=:'wf' AND run_id=decode(replace(:'run','-',''),'hex')),(SELECT count(*) FROM current_executions WHERE namespace_id=decode(replace(:'ns','-',''),'hex') AND workflow_id=:'wf' AND run_id=decode(replace(:'run','-',''),'hex')),(SELECT count(*) FROM history_tree WHERE tree_id=decode(replace(:'run','-',''),'hex'));`)
	owner := 0
	if current {
		owner = 1
	}
	if err != nil || rows != fmt.Sprintf("1|%d|%d", owner, len(histories.Histories)) {
		return fmt.Errorf("persisted owner and tree count %s: %v", rows, err)
	}
	encoded, err := query(`SELECT encode(branch_id,'hex') || ':' || encode(data,'hex') FROM history_node WHERE tree_id=decode(replace(:'run','-',''),'hex') ORDER BY branch_id,node_id,txn_id;`)
	if err != nil {
		return fmt.Errorf("read history nodes %s: %v", encoded, err)
	}
	nodes := make(map[string][]*history.HistoryEvent)
	for _, row := range strings.Fields(encoded) {
		id, data, _ := strings.Cut(row, ":")
		raw, err := hex.DecodeString(data)
		if err != nil {
			return err
		}
		var batch history.History
		if err := proto.Unmarshal(raw, &batch); err != nil {
			return err
		}
		nodes[id] = append(nodes[id], batch.Events...)
	}
	for index, version := range histories.Histories {
		var token pb.HistoryBranch
		if err := proto.Unmarshal(version.BranchToken, &token); err != nil || token.TreeId != run.RunId {
			return fmt.Errorf("branch identity: %v", err)
		}
		want := winner
		if int32(index) != histories.CurrentVersionHistoryIndex {
			want = prior
		}
		got := &history.History{}
		for _, ancestor := range token.Ancestors {
			for _, event := range nodes[strings.ReplaceAll(ancestor.BranchId, "-", "")] {
				if event.EventId >= ancestor.BeginNodeId && event.EventId < ancestor.EndNodeId {
					got.Events = append(got.Events, event)
				}
			}
		}
		got.Events = append(got.Events, nodes[strings.ReplaceAll(token.BranchId, "-", "")]...)
		if !proto.Equal(got, want) {
			return fmt.Errorf("persisted branch %s got %v want %v", token.BranchId, got, want)
		}
		fmt.Printf("verified SQL owner=%s branch=%s current=%t events=%d\n", rows, token.BranchId, int32(index) == histories.CurrentVersionHistoryIndex, len(got.Events))
	}
	return nil
}
