package scenarios

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	protocolpb "go.temporal.io/api/protocol/v1"
	queuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func heartbeatTaskTokens(ctx context.Context, env *Env, logPath string) error {
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if env.Namespace == "whn-withdraw" || env.Namespace == "whn-deadline" {
		return heartbeatTokenCase(ctx, env, hs.NewHistoryServiceClient(conn), desc.GetNamespaceInfo().GetId(), logPath, "inline", "update")
	}
	for _, kind := range []string{"inline", "speculative"} {
		for _, first := range []string{"update", "signal"} {
			if err := heartbeatTokenCase(ctx, env, hs.NewHistoryServiceClient(conn), desc.GetNamespaceInfo().GetId(), logPath, kind, first); err != nil {
				return fmt.Errorf("token=%s first=%s: %w", kind, first, err)
			}
		}
	}
	return nil
}

func heartbeatTokenCase(ctx context.Context, env *Env, history hs.HistoryServiceClient, ns, logPath, kind, first string) error {
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	id := uuid.NewString()
	control := "temporal-sys/worker-commands/" + env.Namespace + "/" + id
	api := env.Client.WorkflowService()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute}, waitWorkflow)
	if err != nil {
		return err
	}
	probe := resetWorkflow{env: env, id: id, queue: id}
	runID := run.GetRunID()
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: runID}
	poll := func(identity string) (*ws.PollWorkflowTaskQueueResponse, error) {
		return api.PollWorkflowTaskQueue(ctx, &ws.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace, Identity: identity, WorkerControlTaskQueue: control,
			TaskQueue:    &queuepb.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			Capabilities: &ws.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowHeartbeatNotification: true},
		})
	}
	wait := func(marker string) error {
		return eventually(ctx, 5*time.Second, func() error {
			log, err := os.ReadFile(logPath)
			if err != nil || !bytes.Contains(log, []byte(marker+"\n")) {
				return fmt.Errorf("missing %s: %v", marker, err)
			}
			return nil
		})
	}
	logs, err := filepath.Glob(filepath.Join(filepath.Dir(logPath), "*-history-"+os.Getenv("HISTORY_IMPL")+".log"))
	if err != nil || len(logs) != 1 {
		return fmt.Errorf("expected one History log for Update counters: %v", err)
	}
	counts := func() ([2]int, error) {
		log, err := os.ReadFile(logs[0])
		return [2]int{bytes.Count(log, []byte("WHN_UPDATE_BUFFERED\n")), bytes.Count(log, []byte("WHN_UPDATE_FIRST\n"))}, err
	}
	admit := func(updateID string, buffered, estimated int) error {
		before, err := counts()
		if err != nil {
			return err
		}
		const admitted = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED
		reply, err := history.UpdateWorkflowExecution(ctx, &hs.UpdateWorkflowExecutionRequest{
			NamespaceId: ns, Request: &ws.UpdateWorkflowExecutionRequest{
				Namespace: env.Namespace, WorkflowExecution: execution, WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: admitted},
				Request: &updatepb.Request{Meta: &updatepb.Meta{UpdateId: updateID}, Input: &updatepb.Input{Name: "wake"}},
			},
		})
		ref := reply.GetResponse().GetUpdateRef()
		if err != nil || reply.GetResponse().GetStage() != admitted || ref.GetUpdateId() != updateID || !proto.Equal(ref.GetWorkflowExecution(), execution) {
			return fmt.Errorf("admit %s stage=%s: %v", updateID, reply.GetResponse().GetStage(), err)
		}
		after, err := counts()
		if err != nil {
			return err
		}
		delta := [2]int{after[0] - before[0], after[1] - before[1]}
		if delta != [2]int{buffered, estimated} {
			return fmt.Errorf("Update %s counter delta %v, want [%d %d]", updateID, delta, buffered, estimated)
		}
		return nil
	}
	initial, err := poll(id)
	if err != nil || initial.GetStartedEventId() != 3 || !proto.Equal(initial.GetWorkflowExecution(), execution) {
		return fmt.Errorf("initial poll: %v", err)
	}
	inline := kind == "inline"
	reply, err := api.RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace, TaskToken: initial.TaskToken, Identity: id, ReturnNewWorkflowTask: inline,
		ForceCreateNewWorkflowTask: inline, WorkerControlTaskQueue: control + "-ignored",
	})
	if err != nil {
		return err
	}
	task := reply.GetWorkflowTask()
	before, err := readRepair(ctx, ns, run)
	if err != nil {
		return err
	}
	var seed []string
	if inline {
		if before.next != 7 || before.info.WorkflowTaskStartedEventId != 6 || before.info.WorkflowTaskWorkerControlQueue != control {
			return fmt.Errorf("inline start did not inherit queue")
		}
	} else {
		if task != nil || before.next != 5 || before.info.WorkflowTaskStartedEventId != 0 {
			return fmt.Errorf("expected idle run before speculative admission")
		}
		type polled struct {
			task *ws.PollWorkflowTaskQueueResponse
			err  error
		}
		ready := make(chan polled, 1)
		go func() {
			started, err := poll("spec-" + id)
			ready <- polled{started, err}
		}()
		if err := wait("WHN_TASK_POLL spec-" + id); err != nil {
			return err
		}
		if err := admit("seed", 0, 0); err != nil {
			return err
		}
		result := <-ready
		task = result.task
		if result.err != nil || len(task.GetMessages()) != 1 || task.Messages[0].ProtocolInstanceId != "seed" {
			return fmt.Errorf("speculative seed delivery: %v", result.err)
		}
		seed = []string{"seed"}
	}
	if task.GetStartedEventId() != 6 || !proto.Equal(task.GetWorkflowExecution(), execution) || len(task.GetTaskToken()) == 0 || bytes.Equal(initial.TaskToken, task.TaskToken) {
		return fmt.Errorf("missing distinct successor token, start=%d", task.GetStartedEventId())
	}
	unchanged := func() error {
		row, err := readRepair(ctx, ns, run)
		if err != nil || row.version != before.version || row.next != before.next || !proto.Equal(row.info, before.info) {
			return fmt.Errorf("unexpected task persistence next=%d version=%d: %v", row.next, row.version, err)
		}
		return nil
	}
	if err := unchanged(); err != nil {
		return err
	}
	received := make(chan error, 1)
	go func() { received <- receiveHeartbeat(ctx, api, env.Namespace, control, task) }()
	if err := wait("WHN_POLL " + control); err != nil {
		return err
	}
	prior, err := os.ReadFile(logPath)
	if err != nil || bytes.Contains(prior, []byte("WHN_SEND "+control+" ")) {
		return fmt.Errorf("cannot establish zero sends before first input: %v", err)
	}
	signal := func() error { return probe.signal(ctx, runID, "buffered") }
	if first == "update" {
		err = admit("a", 1, 1)
	} else {
		err = signal()
	}
	if err != nil {
		return err
	}
	withdraw := env.Namespace == "whn-withdraw"
	deadline := env.Namespace == "whn-deadline"
	wantSends := 1
	if withdraw {
		wantSends = 0
		if err := verifyUpdateBoundary(logs[0], true); err != nil {
			return err
		}
	} else {
		select {
		case err := <-received:
			if err != nil {
				return err
			}
		case <-time.After(5 * time.Second):
			return fmt.Errorf("no heartbeat for first input")
		}
	}
	if first == "signal" {
		if err := admit("a", 1, 0); err != nil {
			return err
		}
	}
	if err := admit("a", 0, 0); err != nil {
		return err
	}
	if err := admit("b", 1, 0); err != nil {
		return err
	}
	if !withdraw && !deadline {
		fmt.Printf("deltas=%s first=%s buffered=1,0,1 duplicate_first=0\n", kind, first)
	}
	if first == "update" {
		if err := unchanged(); err != nil {
			return err
		}
		if err := signal(); err != nil {
			return err
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2500 * time.Millisecond):
	}
	if err := finishHeartbeatUpdates(ctx, env, task, seed, false); err != nil {
		return err
	}
	next, err := probe.poll(ctx, runID)
	if err != nil {
		return err
	}
	if err := finishHeartbeatUpdates(ctx, env, next, []string{"a", "b"}, true); err != nil {
		return err
	}
	events, err := probe.history(ctx, runID)
	if err != nil || len(events) != 16+2*len(seed) {
		return fmt.Errorf("unexpected history length=%d: %v", len(events), err)
	}
	accepted := make(map[string]int64)
	completed := make(map[string]bool)
	signals := 0
	for _, event := range events {
		if signal := event.GetWorkflowExecutionSignaledEventAttributes(); signal != nil && signal.SignalName == "buffered" {
			signals++
		}
		if accept := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); accept != nil {
			if accepted[accept.ProtocolInstanceId] != 0 {
				return fmt.Errorf("duplicate acceptance %s", accept.ProtocolInstanceId)
			}
			accepted[accept.ProtocolInstanceId] = event.EventId
		}
		if done := event.GetWorkflowExecutionUpdateCompletedEventAttributes(); done != nil {
			key := done.GetMeta().GetUpdateId()
			if completed[key] || accepted[key] == 0 || done.AcceptedEventId != accepted[key] || done.GetOutcome().GetSuccess() == nil {
				return fmt.Errorf("invalid outcome %s", key)
			}
			completed[key] = true
		}
	}
	if signals != 1 || events[5].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 5 || events[6].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 6 || events[len(events)-1].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != next.StartedEventId+1 {
		return fmt.Errorf("unexpected task or signal linkage")
	}
	for _, key := range append(seed, "a", "b") {
		if !completed[key] {
			return fmt.Errorf("missing outcome %s", key)
		}
	}
	log, err := os.ReadFile(logPath)
	if err != nil || bytes.Count(log, []byte("WHN_SEND "+control+" ")) != wantSends || bytes.Contains(log, []byte("WHN_SEND "+control+"-ignored ")) {
		return fmt.Errorf("expected %d sends on original queue: %v", wantSends, err)
	}
	rows, err := chainSQL(ctx, id, `SELECT count(*) FROM eval_whn_outbound WHERE position(convert_to(:'wid','UTF8') IN data)>0;`)
	if err != nil || rows != "0" {
		return fmt.Errorf("unexpected outbound rows=%s: %v", rows, err)
	}
	if withdraw || deadline {
		if err := verifyUpdateBoundary(logs[0], withdraw); err != nil {
			return err
		}
		if deadline {
			_, rest, found := strings.Cut(string(log), "WHN_SEND "+control+" ")
			var remaining int64
			if _, err := fmt.Sscan(rest, &remaining); !found || err != nil || remaining < 2500 || remaining > 4100 {
				return fmt.Errorf("expected detached 4s deadline at Matching, got %dms", remaining)
			}
			fmt.Println("update=deadline rollout=100,100 detached=4s sends=1 duplicate=0 outcomes=2 signals=1 outbound=0")
		} else {
			fmt.Println("update=withdraw rollout=100,0 timeout_reads=0 sends=0 duplicate=0 outcomes=2 signals=1 outbound=0")
		}
		return nil
	}
	fmt.Printf("token=%s first=%s sends=1 duplicate=0 updates=2 signals=1 outbound=0\n", kind, first)
	return nil
}

func verifyUpdateBoundary(path string, withdraw bool) error {
	log, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var markers []string
	for _, line := range strings.Split(string(log), "\n") {
		if strings.HasPrefix(line, "WHN_RECHECK ") || strings.HasPrefix(line, "WHN_DEADLINE") || line == "WHN_WITHDRAW_TIMEOUT" {
			markers = append(markers, line)
		}
	}
	want := "WHN_RECHECK 100,WHN_RECHECK 0"
	if !withdraw {
		want += ",WHN_DEADLINE_ROLLOUT 100,WHN_DEADLINE_ROLLOUT 100,WHN_DEADLINE 4"
	}
	if strings.Join(markers, ",") != want {
		return fmt.Errorf("Update dispatch boundary markers %v, want %s", markers, want)
	}
	return nil
}

func finishHeartbeatUpdates(ctx context.Context, env *Env, task *ws.PollWorkflowTaskQueueResponse, ids []string, closeRun bool) error {
	req := &ws.RespondWorkflowTaskCompletedRequest{Namespace: env.Namespace, Identity: "whn", TaskToken: task.TaskToken}
	if len(task.Messages) != len(ids) {
		return fmt.Errorf("got %d update messages, expected %v", len(task.Messages), ids)
	}
	seen := make(map[string]bool)
	for _, message := range task.Messages {
		if message.GetId() == "" || message.GetBody() == nil {
			return fmt.Errorf("missing Update message ID or body")
		}
		key := message.ProtocolInstanceId
		var request updatepb.Request
		if seen[key] || message.GetBody().UnmarshalTo(&request) != nil || request.GetMeta().GetUpdateId() != key || request.GetInput().GetName() != "wake" {
			return fmt.Errorf("unexpected Update message %s", key)
		}
		seen[key] = true
		for index, body := range []proto.Message{
			&updatepb.Acceptance{AcceptedRequestMessageId: message.Id, AcceptedRequestSequencingEventId: message.GetEventId(), AcceptedRequest: &request},
			&updatepb.Response{Meta: request.Meta, Outcome: &updatepb.Outcome{Value: &updatepb.Outcome_Success{Success: &commonpb.Payloads{}}}},
		} {
			encoded, err := anypb.New(body)
			if err != nil {
				return err
			}
			messageID := fmt.Sprintf("%s-%d", key, index)
			req.Messages = append(req.Messages, &protocolpb.Message{Id: messageID, ProtocolInstanceId: key, Body: encoded})
			req.Commands = append(req.Commands, &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_PROTOCOL_MESSAGE,
				Attributes: &commandpb.Command_ProtocolMessageCommandAttributes{ProtocolMessageCommandAttributes: &commandpb.ProtocolMessageCommandAttributes{MessageId: messageID}},
			})
		}
	}
	for _, key := range ids {
		if !seen[key] {
			return fmt.Errorf("missing Update message %s", key)
		}
	}
	if closeRun {
		req.Commands = append(req.Commands, &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{}},
		})
	}
	_, err := env.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, req)
	return err
}
