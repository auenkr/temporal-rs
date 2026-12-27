package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	workerservice "go.temporal.io/api/nexusservices/workerservice/v1"
	queuepb "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
)

var HistoryHeartbeatDispatch = Scenario{Name: "history_heartbeat_dispatch", Once: true, Run: historyHeartbeatDispatch}

func historyHeartbeatDispatch(ctx context.Context, env *Env) error {
	side := os.Getenv("HISTORY_IMPL")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || (side != "go" && side != "rust") {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	logs, err := filepath.Glob(filepath.Join("../results", side, "*-matching-go.log"))
	if err != nil || len(logs) != 1 {
		return fmt.Errorf("expected one Go Matching log: %v %v", logs, err)
	}
	if _, err := chainSQL(ctx, "", `CREATE TABLE eval_whn_outbound (data bytea NOT NULL);
CREATE FUNCTION eval_whn_capture() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO eval_whn_outbound VALUES (NEW.data); RETURN NEW; END; $$;
CREATE TRIGGER eval_whn_capture AFTER INSERT ON history_immediate_tasks
FOR EACH ROW WHEN (NEW.category_id=7) EXECUTE FUNCTION eval_whn_capture();`); err != nil {
		return err
	}
	if os.Getenv("WHN_UPDATE_BOUNDARY") == "1" {
		for _, namespace := range []string{"whn-withdraw", "whn-deadline"} {
			peer, err := setupNamespace(ctx, env.Cluster, namespace, false)
			if err != nil {
				return err
			}
			defer peer.Close()
			if err := heartbeatTaskTokens(ctx, peer, logs[0]); err != nil {
				return fmt.Errorf("%s: %w", namespace, err)
			}
		}
		return nil
	}
	for _, namespace := range []string{"whn-disabled", "whn-enabled"} {
		peer, err := setupNamespace(ctx, env.Cluster, namespace, false)
		if err != nil {
			return err
		}
		defer peer.Close()
		for _, capable := range []bool{false, true} {
			if err := probeHeartbeatDelivery(ctx, peer, logs[0], capable, ""); err != nil {
				return fmt.Errorf("namespace=%s capable=%t: %w", namespace, capable, err)
			}
		}
		if namespace == "whn-enabled" {
			if err := heartbeatTaskTokens(ctx, peer, logs[0]); err != nil {
				return err
			}
			for _, input := range []string{"activity", "child", "timer"} {
				for _, capable := range []bool{true, false} {
					if err := probeBufferedHeartbeat(ctx, peer, logs[0], input, capable); err != nil {
						return fmt.Errorf("input=%s capable=%t: %w", input, capable, err)
					}
				}
			}
		}
		if namespace == "whn-enabled" && os.Getenv("WHN_FAILURE_CONTROLS") == "1" {
			for _, fault := range []string{"stall", "unavailable"} {
				if err := probeHeartbeatDelivery(ctx, peer, logs[0], true, fault); err != nil {
					return fmt.Errorf("fault=%s: %w", fault, err)
				}
			}
			if err := probeHeartbeatRecovery(ctx, peer, logs[0]); err != nil {
				return fmt.Errorf("Matching recovery: %w", err)
			}
			for _, test := range []struct{ reason, support string }{
				{"failure", "true"}, {"failure", "false"}, {"failure", "absent"}, {"timeout", "true"},
			} {
				if err := heartbeatReplacement(ctx, peer, logs[0], test.reason, test.support); err != nil {
					return fmt.Errorf("retry=%s support=%s: %w", test.reason, test.support, err)
				}
			}
		}
	}
	recheck := os.Getenv("WHN_RECHECK") == "1"
	if recheck {
		if err := verifyHeartbeatMetrics(ctx, false, false); err != nil {
			return err
		}
		peer, err := setupNamespace(ctx, env.Cluster, "whn-recheck", false)
		if err != nil {
			return err
		}
		defer peer.Close()
		if err := probeHeartbeatDelivery(ctx, peer, logs[0], true, ""); err != nil {
			return err
		}
	}
	return verifyHeartbeatMetrics(ctx, recheck, true)
}

func probeHeartbeatDelivery(ctx context.Context, env *Env, logPath string, capable bool, fault string) error {
	id := uuid.NewString()
	if fault != "" {
		id = fault + "-" + id
	}
	control := "temporal-sys/worker-commands/" + env.Namespace + "/" + id
	api := env.Client.WorkflowService()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute}, waitWorkflow)
	if err != nil {
		return err
	}
	task, err := api.PollWorkflowTaskQueue(ctx, &ws.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace, Identity: id, WorkerInstanceKey: id, WorkerControlTaskQueue: control,
		TaskQueue:    &queuepb.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Capabilities: &ws.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowHeartbeatNotification: capable},
	})
	if err != nil || task.GetWorkflowExecution().GetRunId() != run.GetRunID() || task.GetStartedEventId() != 3 || len(task.GetTaskToken()) == 0 {
		return fmt.Errorf("ordinary poll: %v", err)
	}
	pollCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	received := make(chan error, 1)
	go func() {
		received <- receiveHeartbeat(pollCtx, api, env.Namespace, control, task)
	}()
	if err := eventually(ctx, 5*time.Second, func() error {
		log, err := os.ReadFile(logPath)
		if err != nil || !bytes.Contains(log, []byte("WHN_POLL "+control+"\n")) {
			return fmt.Errorf("no control poll at Matching: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	probe := resetWorkflow{env: env, id: id, queue: id}
	eligible := env.Namespace == "whn-enabled" && capable
	started := time.Now()
	if err := probe.signal(ctx, run.GetRunID(), "first"); err != nil {
		return err
	}
	if fault != "" {
		elapsed := time.Since(started)
		if err := eventually(ctx, 5*time.Second, func() error {
			log, err := os.ReadFile(logPath)
			if err != nil {
				return err
			}
			if fault == "unavailable" && bytes.Contains(log, []byte("WHN_UNAVAILABLE "+control+"\n")) {
				return nil
			}
			for _, line := range strings.Split(string(log), "\n") {
				if rest, ok := strings.CutPrefix(line, "WHN_STALL "+control+" "); ok {
					var millis int64
					if _, err := fmt.Sscan(rest, &millis); err != nil || millis < 700 || millis > 2500 || elapsed >= time.Duration(millis)*time.Millisecond {
						return fmt.Errorf("signal=%s must finish before bounded stall: %s", elapsed, line)
					}
					return nil
				}
			}
			return fmt.Errorf("missing Matching fault %s", fault)
		}); err != nil {
			return err
		}
		fmt.Printf("fault=%s first_signal=%s\n", fault, elapsed)
	} else if eligible {
		select {
		case err := <-received:
			if err != nil {
				return err
			}
		case <-time.After(5 * time.Second):
			return fmt.Errorf("missing eligible heartbeat notification")
		}
	}
	if env.Namespace == "whn-recheck" {
		logs, err := filepath.Glob(filepath.Join(filepath.Dir(logPath), "*-history-"+os.Getenv("HISTORY_IMPL")+".log"))
		if err != nil || len(logs) != 1 {
			return fmt.Errorf("expected one History log: %v %v", logs, err)
		}
		log, err := os.ReadFile(logs[0])
		if err != nil {
			return err
		}
		var reads []string
		for _, line := range strings.Split(string(log), "\n") {
			if percent, ok := strings.CutPrefix(line, "WHN_RECHECK "); ok {
				reads = append(reads, percent)
			}
		}
		if strings.Join(reads, ",") != "100,0" {
			select {
			case err := <-received:
				fmt.Printf("recheck control poll returned: %v\n", err)
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(2500 * time.Millisecond):
			}
			matching, err := os.ReadFile(logPath)
			if err != nil {
				return err
			}
			sends := bytes.Count(matching, []byte("WHN_SEND "+control+" "))
			return fmt.Errorf("before second signal: rollout reads=%v sends=%d, want [100 0] and zero sends", reads, sends)
		}
		fmt.Println("recheck=100,0 before_second_signal=true")
	}
	if err := probe.signal(ctx, run.GetRunID(), "second"); err != nil {
		return err
	}
	select {
	case err := <-received:
		return fmt.Errorf("unexpected control poll completion: %v", err)
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2500 * time.Millisecond):
	}
	cancel()
	log, err := os.ReadFile(logPath)
	if err != nil {
		return err
	}
	sends := 0
	for _, line := range strings.Split(string(log), "\n") {
		if strings.HasPrefix(line, "WHN_SEND "+control+" ") {
			var remaining int64
			if _, err := fmt.Sscan(strings.TrimPrefix(line, "WHN_SEND "+control+" "), &remaining); err != nil || remaining < 700 || remaining > 2100 {
				return fmt.Errorf("expected 2s namespace deadline at Matching: %s", line)
			}
			fmt.Println(line)
			sends++
		}
	}
	if (eligible && sends != 1) || (!eligible && sends != 0) {
		return fmt.Errorf("eligible=%t Matching dispatches=%d", eligible, sends)
	}
	if _, err := api.RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{Namespace: env.Namespace, Identity: id, TaskToken: task.TaskToken}); err != nil {
		return err
	}
	if err := probe.completeTask(ctx, run.GetRunID(), true); err != nil {
		return err
	}
	events, err := probe.history(ctx, run.GetRunID())
	if err != nil || len(events) != 10 || events[4].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "first" || events[5].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "second" || events[9].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 9 {
		return fmt.Errorf("unexpected buffered signal history length=%d: %v", len(events), err)
	}
	rows, err := chainSQL(ctx, id, `SELECT count(*) FROM eval_whn_outbound WHERE position(convert_to(:'wid','UTF8') IN data)>0;`)
	if err != nil || rows != "0" {
		return fmt.Errorf("unexpected outbound rows=%s: %v", rows, err)
	}
	if fault != "" {
		fmt.Printf("fault=%s sends=%d signals=2 outbound=0\n", fault, sends)
	} else {
		fmt.Printf("namespace=%s capable=%t sends=%d signals=2 outbound=0\n", env.Namespace, capable, sends)
	}
	return nil
}

func probeHeartbeatRecovery(ctx context.Context, env *Env, logPath string) error {
	id := "recover-" + uuid.NewString()
	control := "temporal-sys/worker-commands/" + env.Namespace + "/" + id
	api := env.Client.WorkflowService()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute}, waitWorkflow)
	if err != nil {
		return err
	}
	probe := resetWorkflow{env: env, id: id, queue: id}
	poll := func(started int64) (*ws.PollWorkflowTaskQueueResponse, error) {
		task, err := api.PollWorkflowTaskQueue(ctx, &ws.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace, Identity: id, WorkerInstanceKey: id, WorkerControlTaskQueue: control,
			TaskQueue:    &queuepb.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			Capabilities: &ws.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowHeartbeatNotification: true},
		})
		if err != nil || task.GetWorkflowExecution().GetRunId() != run.GetRunID() || task.GetStartedEventId() != started || len(task.GetTaskToken()) == 0 {
			return nil, fmt.Errorf("expected task start %d: %v", started, err)
		}
		return task, nil
	}
	finish := func(task *ws.PollWorkflowTaskQueueResponse) error {
		_, err := api.RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{Namespace: env.Namespace, Identity: id, TaskToken: task.TaskToken})
		return err
	}
	waitMarker := func(marker string) error {
		return eventually(ctx, 5*time.Second, func() error {
			log, err := os.ReadFile(logPath)
			if err != nil || !bytes.Contains(log, []byte(marker+" "+control+"\n")) {
				return fmt.Errorf("missing %s: %v", marker, err)
			}
			return nil
		})
	}
	first, err := poll(3)
	if err != nil {
		return err
	}
	if err := probe.signal(ctx, run.GetRunID(), "dropped"); err != nil {
		return err
	}
	if err := waitMarker("WHN_DROP"); err != nil {
		return err
	}
	if err := finish(first); err != nil {
		return err
	}
	second, err := poll(7)
	if err != nil {
		return err
	}
	if bytes.Equal(first.TaskToken, second.TaskToken) {
		return fmt.Errorf("reused original task token")
	}
	pollCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	received := make(chan error, 1)
	go func() { received <- receiveHeartbeat(pollCtx, api, env.Namespace, control, second) }()
	if err := waitMarker("WHN_POLL"); err != nil {
		return err
	}
	select {
	case err := <-received:
		return fmt.Errorf("unexpected replay before new input: %v", err)
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2500 * time.Millisecond):
	}
	before, err := os.ReadFile(logPath)
	if err != nil || bytes.Contains(before, []byte("WHN_RESTORED "+control+"\n")) {
		return fmt.Errorf("unexpected forwarded dispatch before new signal: %v", err)
	}
	if err := probe.signal(ctx, run.GetRunID(), "restored"); err != nil {
		return err
	}
	select {
	case err := <-received:
		if err != nil {
			return err
		}
	case <-time.After(5 * time.Second):
		return fmt.Errorf("no notification after recovery")
	}
	if err := finish(second); err != nil {
		return err
	}
	if err := probe.completeTask(ctx, run.GetRunID(), true); err != nil {
		return err
	}
	events, err := probe.history(ctx, run.GetRunID())
	if err != nil || len(events) != 13 || events[4].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "dropped" || events[8].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "restored" || events[12].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 12 {
		return fmt.Errorf("recovery history length=%d: %v", len(events), err)
	}
	for _, started := range []int64{3, 7, 11} {
		completed := events[started].GetWorkflowTaskCompletedEventAttributes()
		if completed.GetStartedEventId() != started || completed.GetScheduledEventId() != started-1 {
			return fmt.Errorf("broken task linkage at %d", started)
		}
	}
	rows, err := chainSQL(ctx, id, `SELECT count(*) FROM eval_whn_outbound WHERE position(convert_to(:'wid','UTF8') IN data)>0;`)
	if err != nil || rows != "0" {
		return fmt.Errorf("unexpected recovery outbound rows=%s: %v", rows, err)
	}
	log, err := os.ReadFile(logPath)
	if err != nil || bytes.Count(log, []byte("WHN_DROP "+control+"\n")) != 1 || bytes.Count(log, []byte("WHN_RESTORED "+control+"\n")) != 1 || bytes.Count(log, []byte("WHN_SEND "+control+" ")) != 1 {
		return fmt.Errorf("expected one rejected dispatch and one forwarded dispatch: %v", err)
	}
	fmt.Println("recovery dropped=1 forwarded=1 accepted=1 signals=2 outbound=0")
	return nil
}

func receiveHeartbeat(ctx context.Context, api ws.WorkflowServiceClient, namespace, queue string, task *ws.PollWorkflowTaskQueueResponse) error {
	response, err := api.PollNexusTaskQueue(ctx, &ws.PollNexusTaskQueueRequest{
		Namespace: namespace, Identity: "whn", TaskQueue: &queuepb.TaskQueue{Name: queue, Kind: enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS},
	})
	if err != nil {
		return err
	}
	start := response.GetRequest().GetStartOperation()
	var request workerservice.ExecuteCommandsRequest
	if start.GetService() != "temporal.api.nexusservices.workerservice.v1.WorkerService" || start.GetOperation() != "ExecuteCommands" || proto.Unmarshal(start.GetPayload().GetData(), &request) != nil || len(request.Commands) != 1 {
		return fmt.Errorf("invalid worker command envelope")
	}
	notice := request.Commands[0].GetWorkflowHeartbeatNotification()
	if !proto.Equal(notice.GetExecution(), task.WorkflowExecution) || !bytes.Equal(notice.GetTaskToken(), task.TaskToken) {
		return fmt.Errorf("heartbeat execution or token mismatch")
	}
	data, err := proto.Marshal(&workerservice.ExecuteCommandsResponse{Results: []*workerpb.WorkerCommandResult{{
		Type: &workerpb.WorkerCommandResult_WorkflowHeartbeatNotification{WorkflowHeartbeatNotification: &workerpb.WorkflowHeartbeatNotificationResult{Outcome: workerpb.WorkflowHeartbeatNotificationResult_OUTCOME_ACCEPTED}},
	}}})
	if err != nil {
		return err
	}
	_, err = api.RespondNexusTaskCompleted(ctx, &ws.RespondNexusTaskCompletedRequest{
		Namespace: namespace, Identity: "whn", TaskToken: response.TaskToken,
		Response: &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: &nexuspb.StartOperationResponse{
			Variant: &nexuspb.StartOperationResponse_SyncSuccess{SyncSuccess: &nexuspb.StartOperationResponse_Sync{Payload: &commonpb.Payload{Data: data, Metadata: map[string][]byte{"encoding": []byte("binary/protobuf")}}}},
		}}},
	})
	return err
}
