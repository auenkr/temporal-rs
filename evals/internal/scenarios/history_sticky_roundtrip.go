package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

var HistoryStickyRoundtrip = Scenario{Name: "history_sticky_roundtrip", Once: true, Run: historyStickyRoundtrip}

func stickyRoundtripWorkflow(ctx workflow.Context) (string, error) {
	var input, mutation, suffix string
	workflow.GetSignalChannel(ctx, "mutate").Receive(ctx, &input)
	if err := workflow.SideEffect(ctx, func(workflow.Context) any { return input + "-recorded" }).Get(&mutation); err != nil {
		return "", err
	}
	workflow.GetSignalChannel(ctx, "finish").Receive(ctx, &suffix)
	return mutation + "-" + suffix, nil
}

type stickyDelivery struct {
	queue string
	kind  enumspb.TaskQueueKind
	task  *ws.PollWorkflowTaskQueueResponse
}

func historyStickyRoundtrip(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	middle := os.Getenv("HISTORY_IMPL")
	if middle != cluster.Go && middle != cluster.Rust {
		return fmt.Errorf("invalid History implementation %q", middle)
	}
	swap := func(target string) error {
		before := env.Cluster.PIDs()
		if err := env.Cluster.SwapHistory(ctx, target); err != nil {
			return err
		}
		after := env.Cluster.PIDs()
		for _, name := range cluster.Services {
			if (before[name] != after[name]) != (name == "history") {
				return fmt.Errorf("wrong service replaced: %v -> %v", before, after)
			}
		}
		return nil
	}
	if middle == cluster.Rust {
		if err := swap(cluster.Go); err != nil {
			return err
		}
	}
	description, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := description.GetNamespaceInfo().GetId()
	id := "roundtrip-" + uuid.NewString()
	var lock sync.Mutex
	var deliveries []stickyDelivery
	intercept := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoke(ctx, method, req, reply, conn, opts...)
		if request, ok := req.(*ws.PollWorkflowTaskQueueRequest); ok && err == nil {
			task := reply.(*ws.PollWorkflowTaskQueueResponse)
			if len(task.TaskToken) != 0 {
				queue := request.GetTaskQueue()
				lock.Lock()
				deliveries = append(deliveries, stickyDelivery{queue.GetName(), queue.GetKind(), proto.Clone(task).(*ws.PollWorkflowTaskQueueResponse)})
				lock.Unlock()
			}
		}
		return err
	}
	sdk, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: env.Namespace,
		ConnectionOptions: client.ConnectionOptions{DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(intercept)}},
	})
	if err != nil {
		return err
	}
	defer sdk.Close()
	pool := worker.New(sdk, id, worker.Options{StickyScheduleToStartTimeout: 30 * time.Second})
	pool.RegisterWorkflow(stickyRoundtripWorkflow)
	if err := pool.Start(); err != nil {
		return err
	}
	defer pool.Stop()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowRunTimeout: 5 * time.Minute}, stickyRoundtripWorkflow)
	if err != nil {
		return err
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	var sticky string
	var epoch int64
	reader := resetWorkflow{env: env, id: id}
	var middleHistory *historypb.History
	for index, target := range []string{middle, cluster.Go} {
		next := []int64{5, 10}[index]
		if err := eventually(ctx, 25*time.Second, func() error {
			value, err := chainSQL(ctx, id, `SELECT next_event_id FROM executions WHERE workflow_id=:'wid';`)
			if err != nil {
				return err
			}
			return equal("committed next event", value, fmt.Sprint(next))
		}); err != nil {
			return err
		}
		var original string
		for phase := range 2 {
			if phase == 1 {
				if err := swap(target); err != nil {
					return err
				}
			}
			conn, err := historyConn(ctx)
			if err != nil {
				return err
			}
			state, err := historyservice.NewHistoryServiceClient(conn).GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution})
			conn.Close()
			if err != nil || !proto.Equal(state.GetExecution(), execution) || state.GetNextEventId() != next || !state.GetIsStickyTaskQueueEnabled() || state.GetStickyTaskQueue().GetNormalName() != id || state.GetStickyTaskQueueScheduleToStartTimeout().AsDuration() != 30*time.Second {
				return fmt.Errorf("boundary %d phase %d sticky read: %v %v", next, phase, state, err)
			}
			if sticky == "" {
				sticky = state.GetStickyTaskQueue().GetName()
			}
			if sticky == "" || sticky != state.GetStickyTaskQueue().GetName() {
				return fmt.Errorf("sticky worker changed at %d", next)
			}
			row, err := inspectRun(ctx, ns, run)
			if err != nil {
				return err
			}
			data, err := chainSQL(ctx, id, `SELECT db_record_version,encode(data,'hex'),encode(state,'hex') FROM executions WHERE workflow_id=:'wid';`)
			if err != nil || data == "" || row.next != next || (phase == 1 && (data != original || row.epoch <= epoch)) || (phase == 0 && index == 1 && row.epoch != epoch) {
				return fmt.Errorf("boundary %d phase %d SQL mismatch range %d -> %d: %v", next, phase, epoch, row.epoch, err)
			}
			original, epoch = data, row.epoch
			if index == 1 && phase == 0 {
				events, err := reader.history(ctx, run.GetRunID())
				if err != nil || len(events) != 9 || events[8].GetMarkerRecordedEventAttributes().GetWorkflowTaskCompletedEventId() != 8 {
					return fmt.Errorf("%s did not commit the marker before rollback: events=%d err=%v", middle, len(events), err)
				}
				middleHistory = &historypb.History{Events: events}
				fmt.Printf("%s committed marker 9 run=%s range=%d peers=%v\n", middle, run.GetRunID(), epoch, env.Cluster.PIDs())
			}
		}
		if err := env.Client.SignalWorkflow(ctx, id, run.GetRunID(), []string{"mutate", "finish"}[index], []string{"once", "done"}[index]); err != nil {
			return err
		}
	}
	if err := wantResult(ctx, run, "once-recorded-done"); err != nil {
		return err
	}
	final, err := inspectRun(ctx, ns, run)
	if err != nil || final.next != 15 || final.epoch != epoch {
		return fmt.Errorf("final next=%d epoch=%d: %v", final.next, final.epoch, err)
	}
	rows, err := chainSQL(ctx, id, `SELECT (SELECT count(*) FROM executions WHERE workflow_id=:'wid'),encode(run_id,'hex'),status FROM current_executions WHERE workflow_id=:'wid';`)
	want := fmt.Sprintf("1|%s|%d", strings.ReplaceAll(run.GetRunID(), "-", ""), enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)
	if err != nil || rows != want {
		return fmt.Errorf("expected one completed execution %q, got %q: %v", want, rows, err)
	}
	events, err := reader.history(ctx, run.GetRunID())
	if err != nil {
		return err
	}
	lock.Lock()
	observed := append([]stickyDelivery(nil), deliveries...)
	lock.Unlock()
	if err := verifyStickyRoundtrip(events, observed, execution, sticky); err != nil {
		return err
	}
	if !proto.Equal(middleHistory, &historypb.History{Events: events[:9]}) {
		return fmt.Errorf("rollback changed the committed history prefix")
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(stickyRoundtripWorkflow)
	if err := replayer.ReplayWorkflowHistory(nil, &historypb.History{Events: events}); err != nil {
		return fmt.Errorf("cold SDK replay: %w", err)
	}
	fmt.Printf("Go -> %s -> Go run=%s tasks=3 signals=2 markers=1 completions=1 SDK replay passed\n", middle, run.GetRunID())
	return nil
}

func verifyStickyRoundtrip(events []*historypb.HistoryEvent, deliveries []stickyDelivery, execution *commonpb.WorkflowExecution, sticky string) error {
	if len(events) != 14 || len(deliveries) != 3 {
		return fmt.Errorf("expected 14 events and 3 deliveries, got %d and %d", len(events), len(deliveries))
	}
	for index, event := range events {
		if event.GetEventId() != int64(index+1) {
			return fmt.Errorf("noncontiguous event %d at %d", event.GetEventId(), index)
		}
	}
	if events[0].GetWorkflowExecutionStartedEventAttributes() == nil || events[4].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "mutate" || events[9].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "finish" || events[8].GetMarkerRecordedEventAttributes().GetWorkflowTaskCompletedEventId() != 8 || events[13].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 13 {
		return fmt.Errorf("wrong start, signal, marker or completion linkage")
	}
	var previous int64
	for index, started := range []int64{3, 7, 12} {
		delivery := deliveries[index]
		task := delivery.task
		scheduled := events[started-2].GetWorkflowTaskScheduledEventAttributes()
		completed := events[started].GetWorkflowTaskCompletedEventAttributes()
		if scheduled.GetAttempt() != 1 || events[started-1].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != started-1 || completed.GetScheduledEventId() != started-1 || completed.GetStartedEventId() != started {
			return fmt.Errorf("broken workflow task chain at %d", started)
		}
		queue := execution.WorkflowId
		if index > 0 {
			queue = sticky
		}
		if delivery.queue != queue || scheduled.GetTaskQueue().GetName() != queue || (delivery.kind == enumspb.TASK_QUEUE_KIND_STICKY) != (index > 0) || !proto.Equal(task.WorkflowExecution, execution) || task.StartedEventId != started || task.PreviousStartedEventId != previous || task.Attempt != 1 || len(task.NextPageToken) != 0 {
			return fmt.Errorf("wrong delivery %d queue=%s previous=%d started=%d", index, delivery.queue, task.PreviousStartedEventId, task.StartedEventId)
		}
		if !proto.Equal(task.History, &historypb.History{Events: events[previous:started]}) {
			return fmt.Errorf("worker replay differs from persisted events %d..%d", previous+1, started)
		}
		fmt.Printf("delivery %d queue=%s replay=%d..%d\n", index, queue, previous+1, started)
		previous = started
	}
	return nil
}
