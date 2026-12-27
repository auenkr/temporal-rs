package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	h "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var HistoryTaskValidity = Scenario{Name: "history_task_validity", Once: true, Run: historyTaskValidity}

func historyTaskValidity(ctx context.Context, env *Env) error {
	middle := os.Getenv("HISTORY_IMPL")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || (middle != cluster.Go && middle != cluster.Rust) {
		return fmt.Errorf("requires disposable Actions postgres and Go or Rust History")
	}
	swap := func(target string) error {
		before := env.Cluster.PIDs()
		if err := env.Cluster.SwapHistory(ctx, target); err != nil {
			return err
		}
		after := env.Cluster.PIDs()
		for _, service := range cluster.Services {
			if (before[service] != after[service]) != (service == "history") {
				return fmt.Errorf("unexpected service replacement: %v -> %v", before, after)
			}
		}
		fmt.Printf("History takeover target=%s peers=%v\n", target, after)
		return nil
	}
	if middle == cluster.Rust {
		if err := swap(cluster.Go); err != nil {
			return err
		}
	}
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := desc.GetNamespaceInfo().GetId()
	id := uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute, WorkflowRunTimeout: 5 * time.Minute,
	}, waitWorkflow)
	if err != nil {
		return err
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	snapshot := func() (string, error) {
		return repairRows(ctx, ns, run, `SELECT db_record_version,next_event_id,encode(data,'hex'),encode(state,'hex') FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid);`)
	}
	probe := func(phase string, next, scheduled, started int64, target string) error {
		before, err := snapshot()
		if err != nil || before == "" {
			return fmt.Errorf("%s missing execution: %v", phase, err)
		}
		owner, err := inspectRun(ctx, ns, run)
		if err != nil {
			return err
		}
		if target != "" {
			if err := swap(target); err != nil {
				return err
			}
		}
		row, err := readRepair(ctx, ns, run)
		if err != nil || row.next != next || (phase != "closed" && (row.info.WorkflowTaskScheduledEventId != scheduled || row.info.WorkflowTaskStartedEventId != started)) {
			return fmt.Errorf("%s unexpected persisted task next=%d: %v", phase, row.next, err)
		}
		conn, err := historyConn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		history := h.NewHistoryServiceClient(conn)
		stamp := row.info.WorkflowTaskStamp
		request := &h.IsWorkflowTaskValidRequest{Execution: execution, ScheduledEventId: scheduled, Stamp: stamp}
		_, err = history.IsWorkflowTaskValid(ctx, request)
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Namespace not set on request." {
			return fmt.Errorf("%s missing namespace: %v", phase, err)
		}
		request.NamespaceId = ns
		for _, test := range []struct {
			event int64
			stamp int32
			valid bool
		}{
			{scheduled, stamp, phase == "pending" || phase == "replacement"},
			{scheduled, stamp + 1, false},
			{next + 1, stamp, false},
			{2, stamp, phase == "pending"},
		} {
			request.ScheduledEventId, request.Stamp = test.event, test.stamp
			response, err := history.IsWorkflowTaskValid(ctx, request)
			fmt.Printf("validity phase=%s event=%d stamp=%d valid=%t err=%v\n", phase, test.event, test.stamp, response.GetIsValid(), err)
			if phase == "closed" {
				if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "workflow execution already completed" {
					return fmt.Errorf("closed task: %v", err)
				}
				if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.NotFound); !ok {
					return fmt.Errorf("expected typed NotFound: %v", err)
				}
			} else if err != nil || response == nil || response.IsValid != test.valid {
				return fmt.Errorf("%s event %d stamp %d expected valid=%t: %v", phase, test.event, test.stamp, test.valid, err)
			}
		}
		after, err := snapshot()
		if err != nil || before != after {
			return fmt.Errorf("%s changed persisted execution: %v", phase, err)
		}
		current, err := inspectRun(ctx, ns, run)
		if err != nil || current.shard != owner.shard || (target != "" && current.epoch <= owner.epoch) || (target == "" && current.epoch != owner.epoch) {
			return fmt.Errorf("%s unexpected shard range %d -> %d: %v", phase, owner.epoch, current.epoch, err)
		}
		fmt.Printf("%s persisted next=%d unchanged range=%d -> %d\n", phase, next, owner.epoch, current.epoch)
		return nil
	}
	for _, target := range []string{"", middle} {
		if err := probe("pending", 3, 2, 0, target); err != nil {
			return err
		}
	}
	task, err := env.pollWorkflow(ctx, id)
	if err != nil {
		return err
	}
	if err := env.isFirstDelivery(run, task.WorkflowExecution, task.Attempt); err != nil {
		return err
	}
	if err := probe("started", 4, 2, 3, ""); err != nil {
		return err
	}
	_, err = env.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: "transfer-eval",
	})
	if err != nil {
		return err
	}
	if err := env.Client.SignalWorkflow(ctx, id, run.GetRunID(), finishSignal, "replacement"); err != nil {
		return err
	}
	if err := probe("replacement", 7, 6, 0, ""); err != nil {
		return err
	}
	if err := env.Client.TerminateWorkflow(ctx, id, run.GetRunID(), "task validity"); err != nil {
		return err
	}
	for _, target := range []string{"", cluster.Go} {
		if err := probe("closed", 8, 6, 0, target); err != nil {
			return err
		}
	}
	return nil
}
