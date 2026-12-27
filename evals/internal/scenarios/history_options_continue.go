package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	workflow "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

const optionsQueue = "options-continue"

type OptionsChain struct {
	namespace string
	runs      []*common.WorkflowExecution
}

func chainPriority(key int32) *common.Priority {
	return &common.Priority{PriorityKey: key, FairnessKey: "chain", FairnessWeight: 1}
}

func (chain *OptionsChain) Step(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	conn, err := historyConn(context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout)))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := history.NewHistoryServiceClient(conn)
	api := env.Client.WorkflowService()
	if len(chain.runs) == 0 {
		ns, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		chain.namespace = ns.GetNamespaceInfo().GetId()
		first, err := startOptionsRun(ctx, env, optionsQueue, optionsQueue)
		if err != nil {
			return err
		}
		chain.runs = append(chain.runs, first)
	} else if err := chain.check(ctx, env, client); err != nil || len(chain.runs) == 3 {
		return err
	}
	current := chain.runs[len(chain.runs)-1]
	keys := []int32{2, 3, 3}
	if len(chain.runs) == 2 {
		keys = []int32{3, 4, 4}
	}
	for index, key := range keys {
		path := "priority.priority_key"
		priority := &common.Priority{PriorityKey: key}
		if key == 2 {
			path, priority = "priority", chainPriority(key)
		}
		response, err := client.UpdateWorkflowExecutionOptions(ctx, &history.UpdateWorkflowExecutionOptionsRequest{
			NamespaceId: chain.namespace, UpdateRequest: &wf.UpdateWorkflowExecutionOptionsRequest{
				Namespace: env.Namespace, WorkflowExecution: current, Identity: optionsQueue,
				UpdateMask:               &fieldmaskpb.FieldMask{Paths: []string{path}},
				WorkflowExecutionOptions: &workflow.WorkflowExecutionOptions{Priority: priority},
			},
		})
		changed := index != 2 && (len(chain.runs) == 1 || index != 0)
		if err != nil || (response.GetUpdateTime() != nil) != changed || !proto.Equal(response.GetWorkflowExecutionOptions().GetPriority(), chainPriority(key)) {
			return fmt.Errorf("run %d update %d: %v %v", len(chain.runs), index, response, err)
		}
	}
	queue := &tq.TaskQueue{Name: optionsQueue}
	limited, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	task, err := api.PollWorkflowTaskQueue(limited, &wf.PollWorkflowTaskQueueRequest{Namespace: env.Namespace, TaskQueue: queue, Identity: optionsQueue})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), current) {
		return fmt.Errorf("poll %v: %v %v", current, task.GetWorkflowExecution(), err)
	}
	_, err = api.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: optionsQueue,
		Commands: []*command.Command{{
			CommandType: enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
			Attributes: &command.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
				ContinueAsNewWorkflowExecutionCommandAttributes: &command.ContinueAsNewWorkflowExecutionCommandAttributes{TaskQueue: queue, WorkflowType: task.WorkflowType},
			},
		}},
	})
	if err != nil {
		return err
	}
	desc, err := env.Client.DescribeWorkflowExecution(ctx, current.WorkflowId, "")
	next := desc.GetWorkflowExecutionInfo().GetExecution()
	if err != nil || next.GetRunId() == "" || next.GetRunId() == current.RunId || next.GetWorkflowId() != current.WorkflowId {
		return fmt.Errorf("current after continuation: %v %v", next, err)
	}
	chain.runs = append(chain.runs, next)
	return chain.check(ctx, env, client)
}

func (chain *OptionsChain) check(ctx context.Context, env *Env, client history.HistoryServiceClient) error {
	for index, run := range chain.runs {
		var inherited *common.Priority
		previous := ""
		if index > 0 {
			previous = chain.runs[index-1].RunId
			inherited = chainPriority(int32(index + 2))
		}
		want := inherited
		var updates []int32
		closed := index+1 < len(chain.runs)
		if closed {
			updates = [][]int32{{2, 3}, {4}}[index]
			want = chainPriority(updates[len(updates)-1])
		}
		state, err := client.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: chain.namespace, Execution: run})
		stored := state.GetDatabaseMutableState().GetExecutionInfo().GetPriority()
		if err != nil || !proto.Equal(stored, want) {
			return fmt.Errorf("run %d stored %v want %v: %v", index, stored, want, err)
		}
		desc, err := env.Client.DescribeWorkflowExecution(ctx, run.WorkflowId, run.RunId)
		if err != nil || !proto.Equal(desc.GetWorkflowExecutionInfo().GetPriority(), want) {
			return fmt.Errorf("run %d describe %v: %v", index, desc, err)
		}
		reader := resetWorkflow{env: env, id: run.WorkflowId}
		events, err := reader.history(ctx, run.RunId)
		if err != nil || len(events) == 0 {
			return fmt.Errorf("run %d history: %v", index, err)
		}
		start := events[0].GetWorkflowExecutionStartedEventAttributes()
		if start.GetFirstExecutionRunId() != chain.runs[0].RunId || start.GetContinuedExecutionRunId() != previous || !proto.Equal(start.GetPriority(), inherited) {
			return fmt.Errorf("run %d start %v", index, start)
		}
		count := 0
		for _, event := range events {
			if attrs := event.GetWorkflowExecutionOptionsUpdatedEventAttributes(); attrs != nil {
				if count >= len(updates) || attrs.Identity != optionsQueue || !proto.Equal(attrs.Priority, chainPriority(updates[count])) {
					return fmt.Errorf("run %d unexpected options %v", index, attrs)
				}
				count++
			}
		}
		last := events[len(events)-1].GetWorkflowExecutionContinuedAsNewEventAttributes()
		if count != len(updates) || (last != nil) != closed || (closed && last.GetNewExecutionRunId() != chain.runs[index+1].RunId) {
			return fmt.Errorf("run %d updates %d close %v", index, count, last)
		}
		fmt.Printf("CHAIN runs=%d index=%d inherited=%d updates=%v priority=%d\n", len(chain.runs), index, inherited.GetPriorityKey(), updates, want.GetPriorityKey())
	}
	return nil
}
