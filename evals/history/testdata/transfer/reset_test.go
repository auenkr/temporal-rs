package history

import (
	"context"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/workflow"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Like auto_reset_without_a_bad_binary_leaves_the_current_run_alone in Rust.
// The store expects one read and no writes even though a reset was queued.
func (s *transferQueueActiveTaskExecutorSuite) TestResetWithoutBadBinary() {
	execution := &commonpb.WorkflowExecution{WorkflowId: "wf", RunId: uuid.NewString()}
	state := workflow.TestGlobalMutableState(s.mockShard, s.mockShard.GetEventsCache(), s.logger, s.version, execution.WorkflowId, execution.RunId)
	event, err := state.AddWorkflowExecutionStartedEvent(execution, &historyservice.StartWorkflowExecutionRequest{
		Attempt:     1,
		NamespaceId: s.namespaceID.String(),
		StartRequest: &workflowservice.StartWorkflowExecutionRequest{
			WorkflowType:             &commonpb.WorkflowType{Name: "type"},
			TaskQueue:                &taskqueuepb.TaskQueue{Name: "task-queue"},
			WorkflowExecutionTimeout: durationpb.New(time.Minute),
			WorkflowTaskTimeout:      durationpb.New(time.Second),
		},
	})
	s.Require().NoError(err)
	stored := s.createPersistenceMutableState(state, event.GetEventId(), event.GetVersion())
	s.mockExecutionMgr.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(&persistence.GetWorkflowExecutionResponse{State: stored}, nil)
	task := &tasks.ResetWorkflowTask{
		WorkflowKey:         definition.NewWorkflowKey(s.namespaceID.String(), execution.WorkflowId, execution.RunId),
		TaskID:              s.mustGenerateTaskID(),
		Version:             s.version,
		VisibilityTimestamp: s.now,
	}
	s.Require().NoError(s.transferQueueActiveTaskExecutor.processResetWorkflow(context.Background(), task))
}
