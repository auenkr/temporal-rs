package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	protocol "go.temporal.io/api/protocol/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
)

type expiryBacklog struct {
	*reconnectBatch
	target, guard client.WorkflowRun
	stored        map[int64]string
}

func (e *Env) workflowExpiry(ctx context.Context, ns, pair string, peer *cluster.Cluster, root, child matching.MatchingServiceClient,
	route func(string, int, enums.TaskQueueType) (string, error), membership func(int32) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	p := &reconnectProbe{env: e, ns: ns}
	p.check = func() error {
		for part, addr := range []string{"127.0.0.1:7335", "127.0.0.1:7235"} {
			got, err := route(p.queue, part, enums.TASK_QUEUE_TYPE_WORKFLOW)
			if err != nil || got != addr {
				return fmt.Errorf("expiry owner %d=%s want %s: %v", part, got, addr, err)
			}
		}
		return nil
	}
	if err := eventually(ctx, 40*time.Second, func() error {
		p.queue = "expiry" + strings.ReplaceAll(uuid.NewString(), "-", "")
		return p.check()
	}); err != nil {
		return err
	}
	b := &expiryBacklog{reconnectBatch: &reconnectBatch{reconnectProbe: p, fair: &fairCleanup{}, cleanup: &cleanupProbe{}}, stored: make(map[int64]string)}
	order := strings.Split(pair, "-")
	replace := func(phase string) error {
		pid := peer.PIDs()["matching"]
		if err := peer.StopService("matching"); err != nil {
			return err
		}
		if err := b.checkAck(ctx, phase, 0, 0); err != nil {
			return err
		}
		if err := membership(1); err != nil {
			return err
		}
		if err := e.Cluster.WaitHistoryMatching(ctx, 1); err != nil {
			return err
		}
		if err := peer.ReplaceMatchingPeer(order[0], pid); err != nil {
			return err
		}
		if err := membership(2); err != nil {
			return err
		}
		if err := e.Cluster.WaitHistoryMatching(ctx, 2); err != nil {
			return err
		}
		return eventually(ctx, 40*time.Second, p.check)
	}
	// Sync match the first task so the only persisted rows are the guard,
	// speculative task and replacement. Do not set sticky attributes.
	probe := pollProbe{root, e.Namespace, ns, &tq.TaskQueue{Name: p.queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}, enums.TASK_QUEUE_TYPE_WORKFLOW}
	first := make(chan error, 1)
	go func() {
		task, _, err := b.poll(ctx, root, p.queue, "expiry-initial")
		if err == nil && (task.GetStartedEventId() != 3 || task.GetAttempt() != 1 || len(task.GetTaskToken()) == 0) {
			err = fmt.Errorf("invalid first workflow task")
		}
		if err == nil {
			_, err = e.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
				Namespace: e.Namespace, TaskToken: task.TaskToken, Identity: "expiry-initial",
			})
		}
		first <- err
	}()
	if err := probe.history(ctx, "expiry-initial", true); err != nil {
		return err
	}
	var err error
	b.target, err = b.start(ctx, "update", 1)
	if err != nil {
		return err
	}
	if err := <-first; err != nil {
		return err
	}
	b.guard, err = b.start(ctx, "guard", 4)
	if err != nil {
		return err
	}
	if err := b.snapshotExpiry(ctx, 1); err != nil {
		return err
	}
	updateID := uuid.NewString()
	result := make(chan error, 1)
	go func() {
		req := &wf.UpdateWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowExecution: &common.WorkflowExecution{WorkflowId: b.target.GetID(), RunId: b.target.GetRunID()},
			WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
			Request:    &updatepb.Request{Meta: &updatepb.Meta{UpdateId: updateID}, Input: &updatepb.Input{Name: "expiry"}},
		}
		// The History long poll can return before the deletion interval.
		for {
			resp, err := e.Client.WorkflowService().UpdateWorkflowExecution(ctx, req)
			if err != nil || resp.GetOutcome() != nil {
				if err == nil && resp.GetOutcome().GetFailure().GetMessage() != "expiry-observed" {
					err = fmt.Errorf("unexpected update outcome %v", resp)
				}
				result <- err
				return
			}
		}
	}()
	if err := b.snapshotExpiry(ctx, 2); err != nil {
		return err
	}
	if err := replace("departed"); err != nil {
		return err
	}
	if err := b.snapshotExpiry(ctx, 3); err != nil {
		return err
	}
	if err := b.checkAck(ctx, "rejoined", 0, 0); err != nil {
		return err
	}
	if err := b.forward(ctx, child, true, updateID); err != nil {
		return err
	}
	if err := waitForGCInterval(ctx); err != nil {
		return err
	}
	if err := b.forward(ctx, child, false, updateID); err != nil {
		return err
	}
	if err := <-result; err != nil {
		return err
	}
	if err := probe.history(ctx, "expiry-forward", true); err != nil {
		return err
	}
	w := resetWorkflow{env: e, namespaceID: ns, id: b.target.GetID(), queue: p.queue}
	events, err := w.history(ctx, b.target.GetRunID())
	if err != nil || len(events) != 10 {
		return fmt.Errorf("expected ten expiry events, got %d: %v", len(events), err)
	}
	timeout := events[5].GetWorkflowTaskTimedOutEventAttributes()
	delay := events[5].EventTime.AsTime().Sub(events[4].EventTime.AsTime())
	retry := events[6].EventTime.AsTime().Sub(events[5].EventTime.AsTime())
	if events[4].GetWorkflowTaskScheduledEventAttributes().GetTaskQueue().GetKind() != enums.TASK_QUEUE_KIND_NORMAL ||
		timeout.GetTimeoutType() != enums.TIMEOUT_TYPE_SCHEDULE_TO_START || timeout.GetScheduledEventId() != 5 || timeout.GetStartedEventId() != 0 ||
		delay < 4900*time.Millisecond || delay > 10*time.Second || retry < 0 || retry > time.Second ||
		events[6].GetWorkflowTaskScheduledEventAttributes().GetAttempt() != 1 || events[7].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 7 ||
		events[8].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 8 || events[9].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("wrong workflow expiry history timeout=%v delay=%v retry=%v events=%v", timeout, delay, retry, events)
	}
	fmt.Printf("workflow expiry owner=%s->%s delay_ms=%d retry_ms=%d forwarded_starts=3,8 ack_target=%v\n", order[1], order[0], delay.Milliseconds(), retry.Milliseconds(), b.fair.last)
	if err := eventually(ctx, 8*time.Second, func() error {
		rows, err := matchingTaskRows(ctx, b.queue)
		if err != nil || rows != "" {
			return fmt.Errorf("expiry cleanup remaining=%d: %v", len(strings.Fields(rows)), err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := replace("stopped"); err != nil {
		return err
	}
	// The standard restart helper expects one task per workflow. The
	// update workflow's two starts and one timeout were verified above.
	b.runs = []client.WorkflowRun{b.guard}
	return b.verifyRestart(ctx, root, pair)
}

// Event 2 belongs to the guard. Events 5 and 7 are distinct tasks of
// the same update workflow, so workflow ID alone cannot detect replay.
func (b *expiryBacklog) snapshotExpiry(ctx context.Context, want int) error {
	return eventually(ctx, 10*time.Second, func() error {
		rows, err := chainSQL(ctx, b.queue, `SELECT encode(task_queue_id,'hex'),task_id,encode(data,'hex'),pass FROM (
 SELECT task_queue_id,task_id,data,pass FROM tasks_v2 UNION ALL
 SELECT task_queue_id,task_id,data,0 FROM tasks
 ) q WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0 ORDER BY pass,task_id;`)
		if err != nil {
			return err
		}
		key := strings.ReplaceAll(b.ns, "-", "") + hex.EncodeToString([]byte(b.queue)) + "01"
		list := strings.Fields(rows)
		if len(list) != want {
			return fmt.Errorf("expiry rows %d want %d", len(list), want)
		}
		var prev cleanupLevel
		for i, row := range list {
			fields := strings.Split(row, "|")
			if len(fields) != 4 || fields[0] != key {
				return fmt.Errorf("unexpected expiry partition")
			}
			data, err := hex.DecodeString(fields[2])
			var task persistence.AllocatedTaskInfo
			if err != nil || proto.Unmarshal(data, &task) != nil || task.TaskPass <= 0 ||
				fmt.Sprint(task.TaskId) != fields[1] || fmt.Sprint(task.TaskPass) != fields[3] {
				return fmt.Errorf("invalid fair task %v", fields[:2])
			}
			level := cleanupLevel{task.TaskPass, task.TaskId}
			info := task.GetData()
			event := []int64{2, 5, 7}[i]
			run := b.target
			if i == 0 {
				run = b.guard
				b.fair.first = level
			}
			if !prev.less(level) || info.GetNamespaceId() != b.ns || info.GetWorkflowId() != run.GetID() ||
				info.GetRunId() != run.GetRunID() || info.GetScheduledEventId() != event ||
				info.CreateTime == nil || info.ExpiryTime == nil || b.stored[event] != "" && b.stored[event] != row {
				return fmt.Errorf("changed expiry row event=%d got=%d level=%v", event, info.GetScheduledEventId(), level)
			}
			ttl := info.ExpiryTime.AsTime().Sub(info.CreateTime.AsTime())
			if event == 5 && ttl != 5*time.Second || event != 5 && ttl <= 30*time.Second {
				return fmt.Errorf("event %d unexpected matching TTL %v", event, ttl)
			}
			fmt.Printf("expiry fair event=%d level=%v ttl=%v\n", event, level, ttl)
			b.stored[event], prev = row, level
		}
		b.fair.last = prev
		return nil
	})
}

func (b *expiryBacklog) start(ctx context.Context, key string, weight float32) (client.WorkflowRun, error) {
	id := uuid.NewString()
	res, err := b.env.Client.WorkflowService().StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
		Namespace: b.env.Namespace, WorkflowId: id, RequestId: uuid.NewString(),
		WorkflowType: &common.WorkflowType{Name: "completeWorkflow"}, TaskQueue: &tq.TaskQueue{Name: b.queue},
		WorkflowExecutionTimeout: durationpb.New(3 * time.Minute), WorkflowTaskTimeout: durationpb.New(15 * time.Second),
		Priority: &common.Priority{FairnessKey: key, FairnessWeight: weight},
	})
	if err != nil {
		return nil, err
	}
	return b.env.Client.GetWorkflow(ctx, id, res.RunId), nil
}

func (b *expiryBacklog) forward(ctx context.Context, child matching.MatchingServiceClient, guard bool, updateID string) error {
	run, started := b.target, int64(8)
	if guard {
		run, started = b.guard, 3
	}
	var task *matching.PollWorkflowTaskQueueResponse
	for attempt := 1; attempt <= 3; attempt++ {
		var err error
		task, _, err = b.poll(ctx, child, "/_sys/"+b.queue+"/1", "expiry-forward")
		if err != nil {
			return err
		}
		if proto.Size(task) > 0 {
			break
		}
	}
	if task.GetWorkflowExecution().GetWorkflowId() != run.GetID() || task.GetWorkflowExecution().GetRunId() != run.GetRunID() ||
		task.GetStartedEventId() != started || task.GetAttempt() != 1 || task.GetStickyExecutionEnabled() || len(task.GetTaskToken()) == 0 {
		return fmt.Errorf("wrong forwarded expiry receipt %v started=%d attempt=%d", task.GetWorkflowExecution(), task.GetStartedEventId(), task.GetAttempt())
	}
	req := &wf.RespondWorkflowTaskCompletedRequest{Namespace: b.env.Namespace, TaskToken: task.TaskToken, Identity: "expiry-forward"}
	if guard {
		if len(task.Messages) != 0 {
			return fmt.Errorf("guard received update")
		}
	} else {
		if len(task.Messages) != 1 || task.Messages[0].GetEventId() != 7 || task.Messages[0].ProtocolInstanceId != updateID {
			return fmt.Errorf("expected update sequenced at event 7: %v", task.Messages)
		}
		msg := task.Messages[0]
		var original updatepb.Request
		if err := msg.Body.UnmarshalTo(&original); err != nil || original.GetMeta().GetUpdateId() != updateID {
			return fmt.Errorf("invalid redelivered update: %v", err)
		}
		body, err := anypb.New(&updatepb.Rejection{
			RejectedRequestMessageId: msg.Id, RejectedRequestSequencingEventId: msg.GetEventId(), RejectedRequest: &original,
			Failure: &failure.Failure{Message: "expiry-observed", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{}}},
		})
		if err != nil {
			return err
		}
		req.Messages = []*protocol.Message{{Id: "reject", ProtocolInstanceId: updateID, Body: body}}
		req.Commands = []*cmd.Command{{CommandType: enums.COMMAND_TYPE_PROTOCOL_MESSAGE,
			Attributes: &cmd.Command_ProtocolMessageCommandAttributes{ProtocolMessageCommandAttributes: &cmd.ProtocolMessageCommandAttributes{MessageId: "reject"}}}}
	}
	req.Commands = append(req.Commands, &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}})
	_, err := b.env.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, req)
	return err
}
