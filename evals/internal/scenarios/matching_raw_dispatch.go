package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	matching "go.temporal.io/server/api/matchingservice/v1"
	queuepb "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var MatchingRawDispatch = Scenario{Name: "matching_raw_dispatch", Run: matchingRawDispatch}

// Poll Matching directly. Frontend also translates raw history and would hide
// whether the partition that started or forwarded the task processed it.
func matchingRawDispatch(ctx context.Context, e *Env) error {
	const alias = "DispatchKeyword"
	svc := e.Client.WorkflowService()
	_, err := e.Client.OperatorService().AddSearchAttributes(ctx, &op.AddSearchAttributesRequest{
		Namespace: e.Namespace, SearchAttributes: map[string]enums.IndexedValueType{alias: enums.INDEXED_VALUE_TYPE_KEYWORD},
	})
	if err != nil {
		return err
	}
	ns, err := svc.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: e.Namespace})
	if err != nil {
		return err
	}
	var physical string
	for key, name := range ns.GetConfig().GetCustomSearchAttributeAliases() {
		if name == alias {
			physical = key
		}
	}
	if physical == "" || physical == alias {
		return errors.New("missing physical keyword mapping")
	}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	host := matching.NewMatchingServiceClient(conn)
	return dispatchRawTasks(ctx, e, ns.GetNamespaceInfo().GetId(), alias, physical, host, host, nil)
}

func dispatchRawTasks(ctx context.Context, e *Env, ns, alias, physical string, root, peer matching.MatchingServiceClient, route func(string, int, enums.TaskQueueType) (string, error)) error {
	mode := os.Getenv("MATCHING_DISPATCH_RAW")
	if mode != "legacy" && mode != "bytes" {
		return fmt.Errorf("unknown raw dispatch mode %q", mode)
	}
	svc := e.Client.WorkflowService()
	var differences []error
	for _, child := range []bool{false, true} {
		id := "dispatch-" + uuid.NewString()
		if route != nil {
			if err := eventually(ctx, 45*time.Second, func() error {
				id = "dispatch-" + uuid.NewString()
				for i, want := range []string{"127.0.0.1:7235", "127.0.0.1:7335"} {
					got, err := route(id, i, enums.TASK_QUEUE_TYPE_WORKFLOW)
					if err != nil {
						return err
					}
					if got != want {
						return fmt.Errorf("partition %d owner %s, want %s", i, got, want)
					}
				}
				return nil
			}); err != nil {
				return err
			}
		}
		payload, err := converter.GetDefaultDataConverter().ToPayload(id)
		if err != nil {
			return err
		}
		req := &wf.StartWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: id, RequestId: uuid.NewString(),
			TaskQueue: &tq.TaskQueue{Name: id}, WorkflowType: &common.WorkflowType{Name: "rawDispatch"},
			SearchAttributes: &common.SearchAttributes{IndexedFields: map[string]*common.Payload{alias: payload}},
		}
		var run *wf.StartWorkflowExecutionResponse
		if err := eventually(ctx, 30*time.Second, func() error {
			run, err = svc.StartWorkflowExecution(ctx, req)
			return err
		}); err != nil {
			return err
		}
		if err := eventually(ctx, 15*time.Second, func() error {
			return e.wantBacklog(ctx, id, 1)
		}); err != nil {
			return err
		}
		queue := id
		host := root
		if child {
			queue = "/_sys/" + id + "/1"
			host = peer
		}
		if route != nil {
			if err := checkRawOwner(ctx, ns, id, 0, root, peer, 1); err != nil {
				return err
			}
		}
		limited, cancel := context.WithTimeout(ctx, 20*time.Second)
		task, err := host.PollWorkflowTaskQueue(limited, &matching.PollWorkflowTaskQueueRequest{
			NamespaceId: ns, PollerId: uuid.NewString(),
			PollRequest: &wf.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, Identity: "dispatch", TaskQueue: &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}},
		})
		cancel()
		if err != nil {
			return err
		}
		if task.GetWorkflowExecution().GetWorkflowId() != id || task.GetWorkflowExecution().GetRunId() != run.RunId || task.Attempt != 1 || task.StartedEventId != 3 || len(task.TaskToken) == 0 {
			return fmt.Errorf("unexpected first dispatch %v", task)
		}
		if child && route != nil {
			if err := checkRawOwner(ctx, ns, id, 1, peer, root, 0); err != nil {
				return err
			}
		}
		raw := mode == "bytes" && !child
		history, field := task.History, alias
		if raw {
			history, field = task.RawHistory, physical
		}
		fmt.Printf("dispatch mode=%s child=%t history=%d raw=%d expected=%s\n", mode, child, len(task.GetHistory().GetEvents()), len(task.GetRawHistory().GetEvents()), field)
		if len(history.GetEvents()) != 3 || (task.RawHistory != nil) != raw || (task.History != nil) == raw {
			differences = append(differences, fmt.Errorf("%s child=%t unexpected history fields", mode, child))
		} else {
			fields := history.Events[0].GetWorkflowExecutionStartedEventAttributes().GetSearchAttributes().GetIndexedFields()
			value := fields[field]
			var decoded string
			if len(fields) != 1 || value == nil || (raw && !proto.Equal(value, payload)) || (!raw && string(value.Metadata["type"]) != "Keyword") || converter.GetDefaultDataConverter().FromPayload(value, &decoded) != nil || decoded != id {
				differences = append(differences, fmt.Errorf("%s child=%t wrong search attributes %v", mode, child, fields))
			}
		}
		_, err = svc.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: e.Namespace, TaskToken: task.TaskToken, Identity: "dispatch",
			Commands: []*command.Command{{
				CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes:  &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}},
			}},
		})
		if err != nil {
			return err
		}
		if err := e.Client.GetWorkflow(ctx, id, run.RunId).Get(ctx, nil); err != nil {
			return err
		}
	}
	return errors.Join(differences...)
}

func checkRawOwner(ctx context.Context, ns, name string, part int32, owner, other matching.MatchingServiceClient, want int64) error {
	req := &matching.DescribeTaskQueuePartitionRequest{
		NamespaceId: ns, OnlyIfLoaded: true, ReportStats: true,
		TaskQueuePartition: &queuepb.TaskQueuePartition{
			TaskQueue: name, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId: &queuepb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: part},
		},
		Versions: &tq.TaskQueueVersionSelection{Unversioned: true},
	}
	res, err := owner.DescribeTaskQueuePartition(ctx, req)
	if err != nil {
		return err
	}
	stats := res.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
	if stats == nil || stats.ApproximateBacklogCount != want {
		return fmt.Errorf("partition %d expected backlog %d, got %v", part, want, stats)
	}
	if _, err := other.DescribeTaskQueuePartition(ctx, req); status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("partition %d expected unloaded on non-owner, got %v", part, err)
	}
	fmt.Printf("verified split namespace=%s queue=%s partition=%d backlog=%d\n", ns, name, part, want)
	return nil
}
