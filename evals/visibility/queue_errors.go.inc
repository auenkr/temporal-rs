package queues_test

import (
	"errors"
	"fmt"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/queues/queuestest"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

func (s *executableSuite) TestVisibilityJoinedFailures() {
	bad, down := serviceerror.NewInvalidArgument("invalid"), serviceerror.NewUnavailable("down")
	for i, failure := range []error{
		errors.Join(bad, bad), errors.Join(bad, down), errors.Join(down, bad),
		errors.Join(down, serviceerror.NewNotFound("missing")), errors.Join(serviceerror.NewInternal("internal"), bad),
		errors.Join(down, serviceerror.NewDataLoss("loss")),
        errors.Join(serviceerror.NewDataLoss("loss"), down),
        errors.Join(errors.New("plain"), bad),
        errors.Join(bad, &serviceerror.ResourceExhausted{Message:"limited"}),
	} {
		st := serviceerror.ToStatus(failure)
		fmt.Printf("visibility-status %d %d %q\n", i, st.Code(), st.Message())
		for _, enabled := range []bool{false, true} {
			writer := &queuestest.FakeQueueWriter{}
			e := s.newTestExecutable(func(p *params) {
				p.task = &tasks.StartExecutionVisibilityTask{WorkflowKey: definition.NewWorkflowKey(tests.NamespaceID.String(), tests.WorkflowID, tests.RunID), VisibilityTimestamp: s.timeSource.Now(), TaskID: 1, Version: 1}
				p.dlqWriter = queues.NewDLQWriter(writer, metrics.NoopMetricsHandler, log.NewTestLogger(), s.mockNamespaceRegistry, s.chasmRegistry)
				p.dlqEnabled = func() bool { return enabled }
				p.dlqInternalErrors = func() bool { return true }
				p.maxUnexpectedErrorAttempts = func() int { return 2 }
			})
			for attempt := 1; attempt <= 3; attempt++ {
				var cause error
				if attempt < 3 {
					cause = failure
				}
				s.mockExecutor.EXPECT().Execute(gomock.Any(), e).Return(queues.ExecuteResponse{ExecutionErr: cause, ExecutedAsActive: true})
				err := e.HandleErr(e.Execute())
				action := "retry"
				if err == nil {
					action = "ack"
					e.Ack()
				} else if errors.Is(err, queues.ErrTerminalTaskFailure) {
					action = "dlq"
					s.NoError(e.Execute())
					s.Len(writer.EnqueueTaskRequests, 1)
					e.Ack()
				}
				fmt.Printf("visibility-queue %d %t %d %s\n", i, enabled, attempt, action)
				if action != "retry" {
					break
				}
			}
		}
	}
}
